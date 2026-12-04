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
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.RestAssured;
import io.restassured.config.HttpClientConfig;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.hamcrest.Matchers.equalTo;

/**
 * Runtime worker tag updates must drive the master's scheduling view.
 *
 * <p>A fixed-slot {@code WAIT} cluster is built from a master-only member and one lite worker with
 * two slots. The worker starts untagged, so a job carrying {@code tag_filter { group = "g2" }}
 * cannot be dispatched and stays PENDING. The worker's tags are then changed through {@code POST
 * /update-tags} on the worker's own HTTP endpoint, which is the documented way to retag a running
 * node. The master learns the new attributes from the worker heartbeat, not from a membership
 * event, so the whole admission path depends on the heartbeat profile carrying the current
 * attributes and on the pending scheduler re-evaluating the queue after it.
 *
 * <p>The contract pinned here:
 *
 * <ol>
 *   <li>with no matching tag the job stays PENDING, owns no slot and the tagged overview reports no
 *       worker;
 *   <li>after the worker is tagged {@code group=g2} the master must report exactly one matching
 *       worker and admit the queued job without any membership change;
 *   <li>retagging the worker to {@code group=g3} while that job runs must not disturb it: the job
 *       keeps RUNNING and keeps both slots, while the master stops matching {@code g2} and starts
 *       matching {@code g3} (the update replaces the whole tag set);
 *   <li>a job filtered on {@code g3} queues behind the running job and is admitted once the pool is
 *       released, proving admission uses the retagged attributes;
 *   <li>clearing the tags with an empty map makes the worker ineligible again, so a {@code g3} job
 *       stays PENDING even though the pool is completely free, and re-applying {@code g3} admits
 *       it;
 *   <li>on this cluster, which does not use worker groups, the key that carries the worker name on
 *       other clusters can be set and removed like any other tag.
 * </ol>
 */
@Slf4j
public class RuntimeWorkerTagUpdateIT {

    private static final String G2_JOB_CONF =
            "runtime-tag-update/stream_fake_to_console_tag_g2.conf";
    private static final String G3_JOB_CONF =
            "runtime-tag-update/stream_fake_to_console_tag_g3.conf";
    private static final String HOST = "http://127.0.0.1:";
    private static final String CONTEXT_PATH = "/seatunnel";
    private static final int SLOT_NUM = 2;
    private static final int HAZELCAST_PORT_COUNT = 100;
    private static final Map<String, String> NO_TAGS = Collections.emptyMap();

    /** Deadline for one HTTP call, so a stuck endpoint fails the test instead of hanging it. */
    private static final int HTTP_TIMEOUT_MILLIS = 30_000;

    /** Deadline for one job lifecycle RPC. */
    private static final long JOB_RPC_TIMEOUT_SECONDS = 120L;

    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();
    private final ExecutorService jobRpcExecutor = Executors.newCachedThreadPool();

    private HazelcastInstanceImpl master;
    private HazelcastInstanceImpl worker;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig engineConfig;
    private int hazelcastPort;
    private int masterHttpPort;
    private int workerHttpPort;

    @Test
    public void testRuntimeTagUpdateDrivesPendingAdmission() throws Exception {
        String clusterName = TestUtils.getClusterName("RuntimeWorkerTagUpdateIT");
        // Pin the Hazelcast member ports so this test never competes for the default 5801 range
        // with another in-JVM cluster on the same machine.
        hazelcastPort = TestUtils.getAvailablePort(HAZELCAST_PORT_COUNT);
        masterHttpPort = TestUtils.getAvailablePort(1);
        workerHttpPort = TestUtils.getAvailablePort(1);

        SeaTunnelConfig masterConfig = buildConfig(clusterName, hazelcastPort, masterHttpPort);
        SeaTunnelConfig workerConfig = buildConfig(clusterName, hazelcastPort, workerHttpPort);
        engineConfig = masterConfig;

        try {
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            startClient(clusterName);
            waitForCluster();

            // 1. The untagged worker cannot host a g2 job: it stays queued and owns no slot.
            ClientJobProxy g2Job = submit(G2_JOB_CONF, "runtime_tag_g2_job");
            awaitStatus(g2Job, JobStatus.PENDING, 60);
            Assertions.assertEquals(
                    0, overview(masterHttpPort, tags("group", "g2"), "workers"), "g2 workers");
            Assertions.assertEquals(
                    SLOT_NUM, overview(masterHttpPort, NO_TAGS, "unassignedSlot"), "free slots");
            Assertions.assertEquals(
                    1, overview(masterHttpPort, NO_TAGS, "workers"), "registered workers");
            Assertions.assertTrue(
                    pendingJobIds(masterHttpPort).contains(g2Job.getJobId()),
                    "the tag-blocked job must be queued");
            Assertions.assertEquals(
                    JobStatus.PENDING,
                    g2Job.getJobStatus(),
                    "a tag-blocked job must not be dispatched");

            // 2. Tagging the worker at runtime must be visible to the master and admit the job.
            updateTags(workerHttpPort, tags("group", "g2"));
            awaitCondition(
                    "the g2 job is admitted after the worker is tagged at runtime",
                    () -> g2Job.getJobStatus() == JobStatus.RUNNING);
            awaitCondition(
                    "the master matches exactly one g2 worker",
                    () -> overview(masterHttpPort, tags("group", "g2"), "workers") == 1);
            Assertions.assertEquals(
                    SLOT_NUM, overview(masterHttpPort, tags("group", "g2"), "totalSlot"));
            awaitBothSlotsOwned(g2Job.getJobId(), "the admitted g2 job must own both slots");
            awaitCondition(
                    "the pending queue drains once the job is admitted",
                    () -> pendingJobIds(masterHttpPort).isEmpty());

            // 3. Retagging the worker away from the running job's filter must not disturb it,
            //    and the master must stop matching the old tag and start matching the new one.
            updateTags(workerHttpPort, tags("group", "g3"));
            awaitCondition(
                    "the master drops the old tag after the retag",
                    () -> overview(masterHttpPort, tags("group", "g2"), "workers") == 0);
            awaitCondition(
                    "the master picks up the new tag after the retag",
                    () -> overview(masterHttpPort, tags("group", "g3"), "workers") == 1);
            assertStillRunningWithBothSlots(g2Job, "a running job must survive a retag");

            // 4. A g3 job queues behind the running job and is admitted once the pool is free,
            //    which proves admission uses the retagged attributes rather than the join-time
            // ones.
            ClientJobProxy g3Job = submit(G3_JOB_CONF, "runtime_tag_g3_job");
            awaitStatus(g3Job, JobStatus.PENDING, 60);
            Assertions.assertEquals(
                    0, overview(masterHttpPort, NO_TAGS, "unassignedSlot"), "pool still held");
            Assertions.assertTrue(
                    pendingJobIds(masterHttpPort).contains(g3Job.getJobId()),
                    "the capacity-blocked job must be queued");

            cancel(g2Job);
            awaitCondition(
                    "the queued g3 job is admitted on the retagged worker",
                    () -> g3Job.getJobStatus() == JobStatus.RUNNING);
            awaitBothSlotsOwned(g3Job.getJobId(), "the admitted g3 job must own both slots");
            assertStillRunningWithBothSlots(g3Job, "the retagged worker keeps the g3 job running");

            // 5. Clearing the tags must make the worker ineligible again even with a free pool.
            updateTags(workerHttpPort, Collections.emptyMap());
            awaitCondition(
                    "clearing the tags removes the worker from the g3 match",
                    () -> overview(masterHttpPort, tags("group", "g3"), "workers") == 0);
            Assertions.assertEquals(
                    1,
                    overview(masterHttpPort, NO_TAGS, "workers"),
                    "clearing the tags must not unregister the worker");
            assertStillRunningWithBothSlots(
                    g3Job, "clearing the tags must not disturb a running job");

            cancel(g3Job);
            awaitCondition(
                    "the pool is fully released after the g3 job is cancelled",
                    () -> overview(masterHttpPort, NO_TAGS, "unassignedSlot") == SLOT_NUM);

            ClientJobProxy untaggedPoolJob = submit(G3_JOB_CONF, "runtime_tag_cleared_job");
            awaitStatus(untaggedPoolJob, JobStatus.PENDING, 60);
            // The pending scheduler retries every few seconds; the job must stay queued across
            // several retries because no worker carries g3 anymore.
            assertStaysPending(untaggedPoolJob, 8_000);
            Assertions.assertEquals(
                    SLOT_NUM,
                    overview(masterHttpPort, NO_TAGS, "unassignedSlot"),
                    "a tag-blocked job must not take the free slots");

            // 6. Re-applying the tag admits it, so the tag update is not a one-shot event.
            updateTags(workerHttpPort, tags("group", "g3"));
            awaitCondition(
                    "the g3 job is admitted after the tag is applied again",
                    () -> untaggedPoolJob.getJobStatus() == JobStatus.RUNNING);
            awaitBothSlotsOwned(
                    untaggedPoolJob.getJobId(), "the re-admitted g3 job must own both slots");

            // 7. This cluster does not use worker groups, so the key that carries the worker
            //    name on a cluster that does is a tag like any other here: it can be set and
            //    removed over HTTP, as before worker groups existed.
            Map<String, String> withWorkerNameKey = tags("group", "g3");
            withWorkerNameKey.put(Constant.WORKER_NAME_ATTRIBUTE, "legacy-value");
            updateTags(workerHttpPort, withWorkerNameKey);
            awaitCondition(
                    "the master matches the worker by the worker name key like by any other tag",
                    () ->
                            overview(
                                            masterHttpPort,
                                            tags(Constant.WORKER_NAME_ATTRIBUTE, "legacy-value"),
                                            "workers")
                                    == 1);
            updateTags(workerHttpPort, tags("group", "g3"));
            awaitCondition(
                    "the worker name key is removed like any other tag",
                    () ->
                            overview(
                                            masterHttpPort,
                                            tags(Constant.WORKER_NAME_ATTRIBUTE, "legacy-value"),
                                            "workers")
                                    == 0);
            assertStillRunningWithBothSlots(
                    untaggedPoolJob, "setting and removing the key must not disturb a running job");
        } finally {
            cleanup();
        }
    }

    private void waitForCluster() {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(2, master.getCluster().getMembers().size());
                            Assertions.assertEquals(
                                    1,
                                    overview(masterHttpPort, NO_TAGS, "workers"),
                                    "the worker must register with the master");
                            Assertions.assertEquals(
                                    SLOT_NUM,
                                    overview(masterHttpPort, NO_TAGS, "totalSlot"),
                                    "the fixed slot pool must be visible");
                        });
    }

    private void startClient(String clusterName) {
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        clientConfig
                .getNetworkConfig()
                .setAddresses(Collections.singletonList("127.0.0.1:" + hazelcastPort));
        engineClient = new SeaTunnelClient(clientConfig);
    }

    private ClientJobProxy submit(String confFile, String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        try {
            ClientJobExecutionEnvironment env =
                    engineClient.createExecutionContext(
                            TestUtils.getResource(confFile), jobConfig, engineConfig);
            ClientJobProxy jobProxy = env.execute();
            submittedJobs.add(jobProxy);
            return jobProxy;
        } catch (Exception e) {
            throw new RuntimeException("Failed to submit job " + jobName, e);
        }
    }

    private void cancel(ClientJobProxy job) {
        try {
            callJobRpc(job::cancelJob, "cancel job " + job.getJobId());
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Cancelling job " + job.getJobId() + " did not return in time", e);
        } catch (Exception e) {
            throw new RuntimeException("Failed to cancel job " + job.getJobId(), e);
        }
        awaitStatus(job, JobStatus.CANCELED, 120);
    }

    /**
     * Runs a job lifecycle RPC with a deadline on a test-owned executor, so a hung coordinator call
     * fails the test instead of blocking the main thread and the cleanup that follows it.
     */
    private void callJobRpc(CheckedRunnable call, String description) throws Exception {
        Future<?> future =
                jobRpcExecutor.submit(
                        () -> {
                            call.run();
                            return null;
                        });
        try {
            future.get(JOB_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            TimeoutException timeout =
                    new TimeoutException(description + " did not return in time");
            timeout.initCause(e);
            throw timeout;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new RuntimeException(description + " failed", cause);
        }
    }

    private void assertStillRunningWithBothSlots(ClientJobProxy job, String description) {
        awaitBothSlotsOwned(job.getJobId(), description + " (slot ownership)");
        long deadline = System.currentTimeMillis() + 6_000;
        while (System.currentTimeMillis() < deadline) {
            Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus(), description);
            assertBothSlotsOwnedBy(job.getJobId(), description + " (slot ownership)");
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Asserts that both slots of the single worker are assigned to the expected job.
     *
     * <p>An overview count of zero unassigned slots is not enough: it also holds when the slots are
     * owned by a stale allocation or by the wrong job. The pending-jobs cluster snapshot exposes
     * the running job ids of each worker heartbeat, so this ties the two used slots to the job
     * under observation.
     */
    private void assertBothSlotsOwnedBy(long expectedJobId, String description) {
        Assertions.assertEquals(
                0,
                overview(masterHttpPort, NO_TAGS, "unassignedSlot"),
                description + ": unassigned slots");
        Map<String, Object> cluster = clusterSnapshot();
        Assertions.assertEquals(
                SLOT_NUM, asInt(cluster.get("assignedSlots")), description + ": " + cluster);
        List<Map<String, Object>> workers = asWorkerList(cluster.get("workers"));
        Assertions.assertEquals(1, workers.size(), description + ": " + cluster);
        Map<String, Object> worker = workers.get(0);
        Assertions.assertEquals(
                SLOT_NUM, asInt(worker.get("usedSlots")), description + ": " + worker);
        Assertions.assertEquals(
                Collections.singletonList(expectedJobId),
                asJobIds(worker.get("runningJobIds")),
                description + ": both slots must belong to job " + expectedJobId + ": " + worker);
    }

    /**
     * Slot ownership is projected from the worker heartbeat, so a freshly admitted job can be
     * RUNNING for a heartbeat interval before the master's worker profile lists both slots as
     * assigned. Waiting here keeps the contract strict without encoding one scheduler timing.
     */
    private void awaitBothSlotsOwned(long expectedJobId, String description) {
        awaitCondition(
                description,
                () -> {
                    assertBothSlotsOwnedBy(expectedJobId, description);
                    return true;
                });
    }

    private Map<String, Object> clusterSnapshot() {
        Response response =
                http().get(
                                HOST
                                        + masterHttpPort
                                        + CONTEXT_PATH
                                        + RestConstant.REST_URL_PENDING_JOBS)
                        .then()
                        .statusCode(200)
                        .extract()
                        .response();
        Map<String, Object> snapshot = response.jsonPath().getMap("clusterSnapshot");
        Assertions.assertNotNull(snapshot, "the endpoint must expose a cluster snapshot");
        return snapshot;
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asWorkerList(Object value) {
        Assertions.assertNotNull(value, "the snapshot must list the workers");
        return (List<Map<String, Object>>) value;
    }

    private static List<Long> asJobIds(Object value) {
        List<Long> ids = new ArrayList<>();
        if (value == null) {
            return ids;
        }
        for (Object element : (List<?>) value) {
            ids.add(asLong(element));
        }
        Collections.sort(ids);
        return ids;
    }

    private void assertStaysPending(ClientJobProxy job, long millis) throws InterruptedException {
        long deadline = System.currentTimeMillis() + millis;
        while (System.currentTimeMillis() < deadline) {
            Assertions.assertEquals(
                    JobStatus.PENDING,
                    job.getJobStatus(),
                    "a job whose tag_filter matches no worker must stay queued");
            Thread.sleep(250);
        }
    }

    private void awaitStatus(ClientJobProxy job, JobStatus expected, long seconds) {
        Awaitility.await()
                .atMost(seconds, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> job.getJobStatus() == expected);
    }

    private void awaitCondition(String description, ThrowingBooleanSupplier condition) {
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(condition.getAsBoolean(), description));
    }

    private void updateTags(int httpPort, Map<String, String> tags) {
        http().contentType("application/json")
                .body(JsonUtils.toJsonString(tags))
                .post(HOST + httpPort + CONTEXT_PATH + RestConstant.REST_URL_UPDATE_TAGS)
                .then()
                .statusCode(200)
                .body("message", equalTo("update node tags done."));
    }

    private int overview(int httpPort, Map<String, String> tags, String field) {
        String url = HOST + httpPort + CONTEXT_PATH + RestConstant.REST_URL_OVERVIEW + query(tags);
        Response response = http().get(url).then().statusCode(200).extract().response();
        return asInt(response.jsonPath().get(field));
    }

    private List<Long> pendingJobIds(int httpPort) {
        Response response =
                http().get(HOST + httpPort + CONTEXT_PATH + RestConstant.REST_URL_PENDING_JOBS)
                        .then()
                        .statusCode(200)
                        .extract()
                        .response();
        List<Map<String, Object>> pendingJobs = response.jsonPath().getList("pendingJobs");
        List<Long> jobIds = new ArrayList<>();
        if (pendingJobs != null) {
            for (Map<String, Object> pendingJob : pendingJobs) {
                jobIds.add(asLong(pendingJob.get(RestConstant.JOB_ID)));
            }
        }
        return jobIds;
    }

    /** One HTTP call with explicit connection and read deadlines. */
    private static RequestSpecification http() {
        return RestAssured.given()
                .config(
                        RestAssured.config()
                                .httpClient(
                                        HttpClientConfig.httpClientConfig()
                                                .setParam(
                                                        "http.connection.timeout",
                                                        HTTP_TIMEOUT_MILLIS)
                                                .setParam(
                                                        "http.socket.timeout",
                                                        HTTP_TIMEOUT_MILLIS)));
    }

    private static String query(Map<String, String> tags) {
        if (tags.isEmpty()) {
            return "";
        }
        StringBuilder query = new StringBuilder("?");
        tags.forEach(
                (key, value) -> {
                    if (query.length() > 1) {
                        query.append('&');
                    }
                    query.append(key).append('=').append(value);
                });
        return query.toString();
    }

    private static Map<String, String> tags(String key, String value) {
        Map<String, String> tags = new HashMap<>();
        tags.put(key, value);
        return tags;
    }

    private static int asInt(Object value) {
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return Integer.parseInt(String.valueOf(value));
    }

    private static long asLong(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }

    private void cleanup() {
        for (ClientJobProxy job : submittedJobs) {
            try {
                if (job.getJobStatus() != JobStatus.CANCELED
                        && job.getJobStatus() != JobStatus.FAILED
                        && job.getJobStatus() != JobStatus.FINISHED) {
                    callJobRpc(job::cancelJob, "cancel job " + job.getJobId());
                }
            } catch (Throwable e) {
                log.warn("Failed to cancel job {}: {}", job.getJobId(), e.getMessage());
            }
        }
        submittedJobs.clear();
        // Each teardown step is independent: a failing close must not leak the cluster members.
        try {
            if (engineClient != null) {
                engineClient.close();
            }
        } catch (Throwable e) {
            log.warn("Failed to close the engine client", e);
        }
        try {
            if (worker != null) {
                worker.shutdown();
            }
        } catch (Throwable e) {
            log.warn("Failed to shut down the worker", e);
        }
        try {
            if (master != null) {
                master.shutdown();
            }
        } catch (Throwable e) {
            log.warn("Failed to shut down the master", e);
        }
        jobRpcExecutor.shutdownNow();
    }

    private static SeaTunnelConfig buildConfig(
            String clusterName, int hazelcastPort, int httpPort) {
        Config hazelcastConfig = Config.loadFromString(hazelcastConfig(hazelcastPort));
        hazelcastConfig.setClusterName(clusterName);
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setContextPath(CONTEXT_PATH);
        return seaTunnelConfig;
    }

    private static String hazelcastConfig(int hazelcastPort) {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    join:\n"
                + "      tcp-ip:\n"
                + "        enabled: true\n"
                + "        member-list:\n"
                + "          - localhost\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: "
                + HAZELCAST_PORT_COUNT
                + "\n"
                + "      port: "
                + hazelcastPort
                + "\n"
                + "\n"
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.tcp.join.port.try.count: 30\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200";
    }

    @FunctionalInterface
    private interface ThrowingBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }

    /** A job lifecycle call that may throw a checked exception. */
    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }
}
