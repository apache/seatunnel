/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.path.json.JsonPath;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static io.restassured.RestAssured.given;

/**
 * E2E guard for the Zeta task-to-worker mapping contract exposed by the trace task-mapping
 * endpoint.
 *
 * <p><b>The contract.</b> {@code GET /hazelcast/rest/maps/trace/task-mapping/<jobId>} reports, for
 * every task of a running job, the task id, its pipeline and task group, and the worker that owns
 * the task group's slot. The payload is built from the physical plan and from {@code
 * engine_ownedSlotProfilesIMap}, the distributed slot-ownership record the engine also relies on
 * for restore decisions ({@code PhysicalVertex#checkRestoredTaskGroupIsExecuting}) and
 * worker-shutdown handling. The trace UI resolves task ids through this endpoint, so its answer
 * must follow the job through its whole lifecycle: complete while the job runs, served by any
 * member (the master builds it locally, a non-master forwards to the master through {@link
 * org.apache.seatunnel.engine.server.operation.GetJobTaskMappingOperation}), rebuilt without
 * entries for dead members after a failover restore, and empty once the job is terminal.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The ownership record is written when
 * a pipeline is scheduled and replaced when a pipeline restores, and both writes are easy to
 * regress silently: the REST view keeps answering 200, the job keeps running, and only the mapping
 * loses tasks or keeps pointing at a worker that left the cluster. Concretely, a restore path that
 * stops replacing a pipeline's entry leaves a {@code worker} address of a member that no longer
 * exists, which the trace UI would then present as the live placement of a running task, and which
 * {@code checkRestoredTaskGroupIsExecuting} would misread on the next restore. A terminal-cleanup
 * path that stops removing the entry leaves the mapping claiming slots for a job that already
 * handed them back. Both regressions are invisible to every assertion that does not read the
 * mapping as a whole.
 *
 * <p><b>Why the existing coverage does not reach it.</b> The endpoint and {@link
 * org.apache.seatunnel.engine.server.trace.TaskMappingBuilder} have no test of any kind. The E2E
 * tests that read {@code engine_ownedSlotProfilesIMap} directly ({@code
 * FixedSlotCapacityAccountingIT}, {@code DynamicSlotLifecycleIT}, {@code
 * DynamicSlotMasterFailoverIT}) assert slot counts and slot ids through the Hazelcast client from
 * the test JVM, not the per-task mapping the endpoint serves, and none of them checks that every
 * mapped worker is a live member, that the same answer is served by a non-master member, or that
 * the view is rebuilt after a restore. {@code StainTraceFileIT} guards the trace file layout and
 * only mentions this endpoint as the trace UI's resolver.
 *
 * <p><b>The scenario.</b> The cluster starts with one member, which therefore hosts every task
 * group of the streaming {@code FakeSource -> Console} job (parallelism 2, checkpoint every second,
 * three restore attempts allowed): one split-enumerator task group plus two chained reader/writer
 * task groups, i.e. three task groups and five tasks. The second member joins while the job is
 * running - a running job is never rebalanced, so the first member keeps hosting everything. The
 * test then verifies the mapping on the active master and on the other member, shuts the master
 * down so the job must be restored by the surviving member from its checkpoint, and requires the
 * rebuilt mapping to be complete and free of the dead member, which is exactly what a restore that
 * stops replacing the ownership record would get wrong. Cancelling the job must empty the mapping,
 * and an unknown job id must answer 200 with an empty mapping instead of an error.
 */
@Slf4j
public class TraceTaskMappingIT {

    private static final String CONF_FILE = "task-mapping/stream_fake_to_console_task_mapping.conf";

    private static final String JOB_NAME = "TraceTaskMappingIT";

    /**
     * Fixed slots per member: two members can always host the five task-group slots of the job
     * after one member is gone, so the restore cannot be blocked by capacity.
     */
    private static final int MEMBER_SLOT_NUM = 8;

    /**
     * One split-enumerator task group plus two chained reader/writer task groups (parallelism 2
     * puts the source reader and the console writer of each parallel subtask into one task group).
     */
    private static final int EXPECTED_TASK_GROUPS = 3;

    /** One enumerator task plus, per parallel subtask, a reader task and a writer task. */
    private static final int EXPECTED_TASKS = 5;

    /** Single pipeline produced by {@link #CONF_FILE}. */
    private static final int PIPELINE_ID = 1;

    private static final String HOST = "http://localhost:";

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60;
    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 180;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180;
    private static final long FAILOVER_RESTORE_TIMEOUT_SECONDS = 240;
    private static final long TERMINAL_TIMEOUT_SECONDS = 120;

    private HazelcastInstanceImpl node1;
    private HazelcastInstanceImpl node2;
    private SeaTunnelClient engineClient;
    private ClientJobProxy clientJobProxy;

    @BeforeEach
    public void setUp() throws Exception {
        String testClusterName = TestUtils.getClusterName(getClass().getSimpleName());
        SeaTunnelConfig node1Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        node1Config.getHazelcastConfig().setClusterName(testClusterName);
        // The mapping endpoint answers on the Hazelcast member port; the Jetty HTTP server would
        // only contend for a fixed port without adding anything to this test.
        node1Config.getEngineConfig().getHttpConfig().setEnabled(false);
        node1Config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        node1Config.getEngineConfig().getSlotServiceConfig().setSlotNum(MEMBER_SLOT_NUM);
        node1 = SeaTunnelServerStarter.createHazelcastInstance(node1Config);

        // The job is submitted while node1 is the only member, so every task group of the job is
        // placed on node1 deterministically. The second member joins afterwards: a running job is
        // never rebalanced, so node1 keeps hosting everything until it is shut down, and the
        // failover phase then has a stale ownership record that names node1 to get rid of.
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(JOB_NAME);
        clientJobProxy =
                engineClient
                        .createExecutionContext(
                                TestUtils.getResource(CONF_FILE), jobConfig, node1Config)
                        .execute();
        awaitJobStatus(JobStatus.RUNNING);
        awaitPersistedCheckpoint();

        SeaTunnelConfig node2Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        node2Config
                .getHazelcastConfig()
                .setClusterName(node1Config.getHazelcastConfig().getClusterName());
        node2Config.getEngineConfig().getHttpConfig().setEnabled(false);
        node2Config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        node2Config.getEngineConfig().getSlotServiceConfig().setSlotNum(MEMBER_SLOT_NUM);
        node2 = SeaTunnelServerStarter.createHazelcastInstance(node2Config);

        HazelcastInstanceImpl finalNode1 = node1;
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        2, finalNode1.getCluster().getMembers().size()));
    }

    @AfterEach
    public void tearDown() {
        if (engineClient != null) {
            try {
                engineClient.close();
            } catch (Exception e) {
                log.warn("Failed to close the engine client", e);
            }
        }
        shutdownQuietly(node2);
        shutdownQuietly(node1);
    }

    @Test
    public void testTaskMappingTracksSlotOwnershipAcrossLifecycleFailoverAndCleanup()
            throws Exception {
        HazelcastInstanceImpl activeMaster = awaitActiveMaster(node1, node2);
        HazelcastInstanceImpl otherMember = activeMaster == node1 ? node2 : node1;
        log.info(
                "Active master is {}, other member is {}",
                memberAddress(activeMaster),
                memberAddress(otherMember));
        Set<String> liveMemberAddresses = new HashSet<>();
        liveMemberAddresses.add(memberAddress(activeMaster));
        liveMemberAddresses.add(memberAddress(otherMember));

        // Phase 1: the master serves the mapping locally and it describes the running job. The
        // ownership of a pipeline is written when it is scheduled, so the poll keeps asking until
        // every task of the running job is mapped.
        AtomicReference<List<Map<String, Object>>> masterItemsRef = new AtomicReference<>();
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                masterItemsRef.set(
                                        assertMappingContract(
                                                memberPort(activeMaster),
                                                clientJobProxy.getJobId(),
                                                liveMemberAddresses,
                                                "the running job on the active master")));
        List<Map<String, Object>> masterItems = masterItemsRef.get();
        Assertions.assertEquals(
                EXPECTED_TASK_GROUPS, distinctTaskGroups(masterItems), "task group count");
        Assertions.assertEquals(EXPECTED_TASKS, masterItems.size(), "task count");
        // The job was scheduled while the first member was the only member of the cluster, so
        // the whole mapping must name it. This pins the precondition the failover phase relies
        // on: the pre-failover ownership record names exactly the member that is about to die.
        Set<String> initialWorkers = workersOf(masterItems);
        log.info(
                "Task mapping of job {} while both members are up: {}",
                clientJobProxy.getJobId(),
                initialWorkers);
        Assertions.assertEquals(
                Collections.singleton(memberAddress(activeMaster)),
                initialWorkers,
                "The job was submitted to a one-member cluster, so every task must sit on that "
                        + "member, mapping: "
                        + masterItems);

        // Phase 2: a non-master member forwards the request to the master and reports the same
        // mapping, which is the path the trace UI hits when it is pointed at a worker.
        AtomicReference<List<Map<String, Object>>> forwardedItemsRef = new AtomicReference<>();
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                forwardedItemsRef.set(
                                        assertMappingContract(
                                                memberPort(otherMember),
                                                clientJobProxy.getJobId(),
                                                liveMemberAddresses,
                                                "the running job on the non-master member")));
        Assertions.assertEquals(
                itemSet(masterItems),
                itemSet(forwardedItemsRef.get()),
                "The non-master member must report exactly the mapping the master reports");

        // Phase 3: the master dies. The job must be restored by the surviving member, and the
        // rebuilt mapping must be complete and must not name the dead member as a worker. The
        // requests of the failover window can fail transiently while the surviving member elects
        // itself and the client reconnects, so each poll tolerates a failed request.
        activeMaster.shutdown();
        long jobId = clientJobProxy.getJobId();
        Set<String> survivorAddress = new HashSet<>();
        survivorAddress.add(memberAddress(otherMember));
        Awaitility.await()
                .atMost(FAILOVER_RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    jobStatusQuietly(),
                                    "The job must run again on the surviving member");
                            List<Map<String, Object>> restoredItems =
                                    fetchMappingQuietly(memberPort(otherMember), jobId);
                            Assertions.assertNotNull(restoredItems, "The mapping request failed");
                            Assertions.assertEquals(
                                    EXPECTED_TASKS,
                                    restoredItems.size(),
                                    "The restored job must map all of its tasks again, mapping: "
                                            + restoredItems);
                            Assertions.assertEquals(
                                    survivorAddress,
                                    workersOf(restoredItems),
                                    "Every task of the restored job must sit on the surviving "
                                            + "member, mapping: "
                                            + restoredItems);
                        });
        List<Map<String, Object>> restoredItems = fetchMapping(memberPort(otherMember), jobId);
        Assertions.assertEquals(
                EXPECTED_TASK_GROUPS, distinctTaskGroups(restoredItems), "task group count");
        Assertions.assertFalse(
                itemSet(restoredItems).isEmpty(), "The restored mapping must not be empty");

        // Phase 4: cancellation is terminal, so the mapping must drop the job's entries instead
        // of describing tasks that no longer own slots.
        clientJobProxy.cancelJob();
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        jobStatusQuietly(),
                                        "The job must reach the terminal CANCELED state"));
        Awaitility.await()
                .atMost(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        fetchMapping(memberPort(otherMember), jobId).isEmpty(),
                                        "A terminal job must not keep a task mapping"));

        // Phase 5: a job id the cluster has never seen must answer 200 with an empty mapping.
        long unknownJobId = System.currentTimeMillis();
        Map<String, Object> unknown = fetchMappingAsMap(memberPort(otherMember), unknownJobId);
        Assertions.assertEquals(
                String.valueOf(unknownJobId),
                unknown.get("jobId"),
                "The unknown job id must be echoed back");
        Assertions.assertTrue(
                mappingItems(unknown).isEmpty(), "An unknown job must have an empty task mapping");
    }

    /**
     * Fetches the mapping from one member and asserts the whole contract of a running job: the job
     * id is echoed, every task carries its ids and class, every pipeline id is {@link
     * #PIPELINE_ID}, task ids are unique, and every mapped worker is one of the live members.
     *
     * @return the task items of the mapping
     */
    private List<Map<String, Object>> assertMappingContract(
            int port, long jobId, Set<String> liveMemberAddresses, String description) {
        Map<String, Object> mapping = fetchMappingAsMap(port, jobId);
        Assertions.assertEquals(
                String.valueOf(jobId), mapping.get("jobId"), "jobId of " + description);
        Assertions.assertNotNull(mapping.get("generatedAt"), "generatedAt of " + description);

        List<Map<String, Object>> items = mappingItems(mapping);
        Assertions.assertFalse(items.isEmpty(), "No tasks mapped for " + description);

        Set<Object> taskIds = new HashSet<>();
        for (Map<String, Object> item : items) {
            Assertions.assertNotNull(item.get("taskId"), "taskId of " + description + ": " + item);
            Assertions.assertTrue(
                    taskIds.add(item.get("taskId")),
                    "Duplicate task id for " + description + ": " + item);
            Assertions.assertEquals(
                    PIPELINE_ID,
                    ((Number) item.get("pipelineId")).intValue(),
                    "pipelineId of " + description + ": " + item);
            Assertions.assertNotNull(
                    item.get("taskGroupId"), "taskGroupId of " + description + ": " + item);
            Assertions.assertNotNull(
                    item.get("taskClass"), "taskClass of " + description + ": " + item);
            Object worker = item.get("worker");
            Assertions.assertNotNull(
                    worker, "A task of " + description + " has no worker: " + item);
            Assertions.assertTrue(
                    liveMemberAddresses.contains(String.valueOf(worker)),
                    "The worker "
                            + worker
                            + " of "
                            + description
                            + " is not a live member: "
                            + item);
        }
        return items;
    }

    /** Fetches the mapping and returns its task items, an empty list when nothing is mapped. */
    private List<Map<String, Object>> fetchMapping(int port, long jobId) {
        return mappingItems(fetchMappingAsMap(port, jobId));
    }

    /** Even terminal and unknown jobs must return an explicit JSON array. */
    private static List<Map<String, Object>> mappingItems(Map<String, Object> mapping) {
        Object items = mapping.get("items");
        Assertions.assertTrue(items instanceof List, "Expected an items array in " + mapping);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> taskItems = (List<Map<String, Object>>) items;
        return taskItems;
    }

    /**
     * Fetches the mapping payload as a map. The Hazelcast REST layer answers with {@code
     * text/plain}, so the body is parsed as JSON explicitly instead of relying on the content type.
     */
    private Map<String, Object> fetchMappingAsMap(int port, long jobId) {
        String body =
                given().get(mappingUrl(port, jobId))
                        .then()
                        .statusCode(200)
                        .extract()
                        .body()
                        .asString();
        return JsonPath.from(body).getObject("", Map.class);
    }

    /**
     * Fetches the mapping, returning {@code null} when the request itself fails, so a poll of the
     * failover window can distinguish "request failed" from "mapping not rebuilt yet".
     */
    private List<Map<String, Object>> fetchMappingQuietly(int port, long jobId) {
        try {
            return fetchMapping(port, jobId);
        } catch (Exception e) {
            log.debug("Task mapping request failed during the failover window: {}", e.getMessage());
            return null;
        }
    }

    /** The item list as a set, so two fetches can be compared regardless of item order. */
    private Set<Map<String, Object>> itemSet(List<Map<String, Object>> items) {
        return new HashSet<>(items);
    }

    private int distinctTaskGroups(List<Map<String, Object>> items) {
        return items.stream()
                .map(item -> String.valueOf(item.get("taskGroupId")))
                .collect(Collectors.toSet())
                .size();
    }

    /** The set of workers the mapping names for its tasks. */
    private Set<String> workersOf(List<Map<String, Object>> items) {
        return items.stream()
                .map(item -> String.valueOf(item.get("worker")))
                .collect(Collectors.toSet());
    }

    private String mappingUrl(int port, long jobId) {
        return HOST
                + port
                + RestConstant.CONTEXT_PATH
                + RestConstant.REST_URL_TRACE_TASK_MAPPING
                + "/"
                + jobId;
    }

    /** The Hazelcast member port, which is the port the v1 REST endpoints answer on. */
    private int memberPort(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress().getPort();
    }

    private String memberAddress(HazelcastInstanceImpl node) {
        return node.getCluster().getLocalMember().getAddress().toString();
    }

    private HazelcastInstanceImpl awaitActiveMaster(
            HazelcastInstanceImpl first, HazelcastInstanceImpl second) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        seaTunnelServer(first)
                                                        .getCoordinatorService()
                                                        .isCoordinatorActive()
                                                || seaTunnelServer(second)
                                                        .getCoordinatorService()
                                                        .isCoordinatorActive(),
                                        "No member has an active coordinator service"));
        if (seaTunnelServer(first).getCoordinatorService().isCoordinatorActive()) {
            return first;
        }
        return second;
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Reads the job status through the client, tolerating the transient client errors of the
     * failover window, where requests may fail before the client reconnects to the new master.
     */
    private JobStatus jobStatusQuietly() {
        try {
            return clientJobProxy.getJobStatus();
        } catch (Exception e) {
            log.debug("Job status poll failed during the failover window: {}", e.getMessage());
            return JobStatus.UNKNOWABLE;
        }
    }

    private void awaitJobStatus(JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        clientJobProxy.getJobStatus(),
                                        "The job did not reach " + expected));
    }

    /**
     * Waits until the job has persisted at least one checkpoint, so the master failover of phase 3
     * restores the job from a checkpoint instead of restarting it from scratch.
     */
    private void awaitPersistedCheckpoint() {
        JobClient jobClient = engineClient.createJobClient();
        long jobId = clientJobProxy.getJobId();
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        jobClient
                                                .getCheckpointData(jobId, RestoreMode.CHECKPOINT)
                                                .isEmpty(),
                                        "The job has not persisted any checkpoint yet"));
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            try {
                node.shutdown();
            } catch (Exception e) {
                log.warn("Failed to shut down a cluster member", e);
            }
        }
    }
}
