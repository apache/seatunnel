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
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.map.IMap;
import io.restassured.RestAssured;
import io.restassured.config.HttpClientConfig;
import io.restassured.response.Response;
import io.restassured.specification.RequestSpecification;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end guard for the all-or-nothing preflight of the batch REST submit endpoint.
 *
 * <p>{@code POST /submit-jobs} accepts an array of job submissions. Its documented contract is that
 * job IDs, restore parameters and the restore source's status are validated for every entry before
 * any job is submitted. If one entry asks to restore from a source job that is still {@code
 * RUNNING}, the whole request must fail with HTTP 400 and even an earlier, otherwise valid entry
 * must never enter the pending queue or allocate a slot.
 *
 * <p>This boundary has real regression risk. A per-entry validate-and-submit loop still returns 400
 * for the same bad entry, but silently leaves the earlier jobs running. That partial launch is
 * invisible in the response and cannot be retried safely by the client. The status lookup also has
 * to go through a real cluster: a stub can validate the predicate, but only an end-to-end run shows
 * that the REST request, queue admission, JobMaster creation and fixed-slot accounting are all
 * untouched.
 *
 * <p>Existing coverage only checks parts of the path. {@code
 * RestApiSubmitJobStartWithSavePointTest#testBatchPreflightsRestoreBeforeSubmittingAnyJob} checks
 * the server-side predicate and status lookup, but does not exercise the engine E2E module, its
 * HTTP configuration, real fixed-slot accounting, or reuse of the rejected job id. {@code
 * ClusterSeaTunnelEngineContainer#testSubmitJobs} submits only homogeneous valid batches and never
 * checks the all-or-nothing failure path. The test below uses a deliberately long-running {@code
 * FakeSource -> Console} job only as a fixture that fills the fixed pool; it asserts no connector
 * or format semantics.
 */
@Slf4j
public class BatchSubmitPreflightIT {

    private static final String HOST = "http://localhost:";
    private static final String CONTEXT_PATH = "/seatunnel";
    private static final String RUNNING_SOURCE_CONF =
            "pending-diagnostics/stream_fake_to_console_long_running.conf";
    private static final int FIXED_SLOT_NUM = 2;
    private static final int HTTP_TIMEOUT_MILLIS = 30_000;
    private static final long LIFECYCLE_TIMEOUT_SECONDS = 120L;
    private static final long PREFLIGHT_STABILITY_MILLIS = 4_000L;

    private final Set<Long> trackedJobIds = new LinkedHashSet<>();

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private CoordinatorService coordinator;
    private int httpPort;

    @BeforeEach
    public void setUp() throws Exception {
        String clusterName = TestUtils.getClusterName("BatchSubmitPreflightIT");
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        httpPort = TestUtils.getAvailablePort(2);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setContextPath(CONTEXT_PATH);

        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        coordinator = server.getCoordinatorService();

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        engineClient = new SeaTunnelClient(clientConfig);

        awaitCondition(
                "the single-member fixed-slot pool and REST endpoint are ready",
                () -> {
                    Assertions.assertEquals(
                            1,
                            coordinator.getResourceManager().workerCount(Collections.emptyMap()),
                            "one worker must register");
                    assertSlotCounts(0, FIXED_SLOT_NUM);
                    return getHttp(RestConstant.REST_URL_OVERVIEW).statusCode() == 200;
                });
    }

    @AfterEach
    public void tearDown() {
        for (Long jobId : trackedJobIds) {
            try {
                JobStatus status = coordinator == null ? null : coordinator.getJobStatus(jobId);
                if (status == null || !status.isEndState()) {
                    engineClient.cancelJob(jobId);
                }
            } catch (Throwable e) {
                log.warn("Failed to cancel job {} during cleanup: {}", jobId, e.getMessage());
            }
        }
        trackedJobIds.clear();
        try {
            if (engineClient != null) {
                engineClient.close();
            }
        } catch (Throwable e) {
            log.warn("Failed to close the engine client", e);
        }
        try {
            if (node != null) {
                node.shutdown();
            }
        } catch (Throwable e) {
            log.warn("Failed to shut down the test node", e);
        }
    }

    @Test
    public void testBatchPreflightRejectsWholeBatchBeforeAnyJobStarts() throws Exception {
        long rejectedFirstJobId = JobIdGenerator.newJobId();
        long rejectedRestoreJobId = JobIdGenerator.newJobId();
        long validSecondJobId = JobIdGenerator.newJobId();
        trackedJobIds.add(rejectedFirstJobId);
        trackedJobIds.add(rejectedRestoreJobId);
        trackedJobIds.add(validSecondJobId);

        ClientJobProxy sourceJob = submitRunningSource();
        long sourceJobId = sourceJob.getJobId();
        trackedJobIds.add(sourceJobId);
        awaitCondition(
                "the running source owns the whole fixed pool",
                () -> {
                    Assertions.assertEquals(
                            JobStatus.RUNNING, coordinator.getJobStatus(sourceJobId));
                    assertSlotsOwnedBy(sourceJobId);
                    return true;
                });

        // The first entry is a valid, long-running streaming job. The second entry is the invalid
        // restore. A per-entry loop would submit the first job and only then reject the second.
        JsonArray invalidBatch =
                new JsonArray()
                        .add(
                                jobRequest(
                                        rejectedFirstJobId,
                                        "batch_preflight_first_job",
                                        true,
                                        null,
                                        null))
                        .add(
                                jobRequest(
                                        rejectedRestoreJobId,
                                        "batch_preflight_rejected_restore",
                                        false,
                                        "CHECKPOINT",
                                        sourceJobId));
        Response refused = post(RestConstant.REST_URL_SUBMIT_JOBS, invalidBatch.toString());
        Assertions.assertEquals(
                400,
                refused.statusCode(),
                () ->
                        "A batch restoring a RUNNING source must fail preflight: "
                                + refused.asString());
        String refusedBody = refused.asString();
        Assertions.assertTrue(
                refusedBody.contains(
                        "restoreSourceJobId="
                                + sourceJobId
                                + " is still RUNNING; stop or cancel the source job"),
                () -> "The response must name the live source and its status: " + refusedBody);

        // A partially submitted first job would be immediately visible as PENDING while the
        // source holds the pool. Check continuously across more than one three-second scheduling
        // retry so a delayed first attempt cannot slip past a single observation.
        long deadline =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(PREFLIGHT_STABILITY_MILLIS);
        while (System.nanoTime() < deadline) {
            assertNotSubmitted(rejectedFirstJobId);
            assertNotSubmitted(rejectedRestoreJobId);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    coordinator.getJobStatus(sourceJobId),
                    "preflight failure must not disturb the RUNNING source");
            assertSlotsOwnedBy(sourceJobId);
            Thread.sleep(250L);
        }

        // Free the pool. The previously seen job id must not have left a state reservation behind,
        // and a batch of two valid jobs must now be admitted and run to completion.
        engineClient.cancelJob(sourceJobId);
        awaitCondition(
                "the cancelled source releases all fixed slots",
                () -> {
                    Assertions.assertEquals(
                            JobStatus.CANCELED, coordinator.getJobStatus(sourceJobId));
                    assertSlotCounts(0, FIXED_SLOT_NUM);
                    return true;
                });

        JsonArray validBatch =
                new JsonArray()
                        .add(
                                jobRequest(
                                        rejectedFirstJobId,
                                        "batch_preflight_reuses_rejected_id",
                                        false,
                                        null,
                                        null))
                        .add(
                                jobRequest(
                                        validSecondJobId,
                                        "batch_preflight_valid_second_job",
                                        false,
                                        null,
                                        null));
        Response accepted = post(RestConstant.REST_URL_SUBMIT_JOBS, validBatch.toString());
        Assertions.assertEquals(
                200,
                accepted.statusCode(),
                () -> "The valid batch must be submitted: " + accepted.asString());
        JsonArray results = Json.parse(accepted.asString()).asArray();
        Assertions.assertEquals(
                2,
                results.size(),
                () -> "One response entry per submitted job is required: " + accepted.asString());
        Assertions.assertEquals(
                Long.toString(rejectedFirstJobId),
                results.get(0).asObject().get("jobId").asString(),
                "the first response entry must match the first request entry");
        Assertions.assertEquals(
                "batch_preflight_reuses_rejected_id",
                results.get(0).asObject().get("jobName").asString());
        Assertions.assertEquals(
                Long.toString(validSecondJobId),
                results.get(1).asObject().get("jobId").asString(),
                "the second response entry must match the second request entry");
        Assertions.assertEquals(
                "batch_preflight_valid_second_job",
                results.get(1).asObject().get("jobName").asString());

        awaitCondition(
                "both accepted batch jobs reach FINISHED",
                () -> {
                    Assertions.assertEquals(
                            JobStatus.FINISHED, coordinator.getJobStatus(rejectedFirstJobId));
                    Assertions.assertEquals(
                            JobStatus.FINISHED, coordinator.getJobStatus(validSecondJobId));
                    assertSlotCounts(0, FIXED_SLOT_NUM);
                    return true;
                });
    }

    private ClientJobProxy submitRunningSource() throws Exception {
        JobConfig sourceConfig = new JobConfig();
        sourceConfig.setName("batch_preflight_running_source");
        return engineClient
                .createExecutionContext(
                        TestUtils.getResource(RUNNING_SOURCE_CONF), sourceConfig, seaTunnelConfig)
                .execute();
    }

    private void assertNotSubmitted(long jobId) {
        Assertions.assertNull(
                coordinator.getJobMaster(jobId),
                "preflight must not create a JobMaster for rejected job " + jobId);
        Assertions.assertFalse(
                coordinator.getPendingJobQueue().contains(jobId),
                "preflight must not enqueue rejected job " + jobId);
        Assertions.assertEquals(
                JobStatus.UNKNOWABLE,
                coordinator.getJobStatus(jobId),
                "a rejected job id must remain unknown");
        IMap<Long, ?> runningJobInfo = node.getMap(Constant.IMAP_RUNNING_JOB_INFO);
        IMap<Long, ?> runningJobState = node.getMap(Constant.IMAP_RUNNING_JOB_STATE);
        Assertions.assertNull(
                runningJobInfo.get(jobId),
                "preflight must not publish job info for rejected job " + jobId);
        Assertions.assertNull(
                runningJobState.get(jobId),
                "preflight must not publish job state for rejected job " + jobId);
        Assertions.assertFalse(
                coordinator.getResourceManager().getAssignedSlots(Collections.emptyMap()).stream()
                        .anyMatch(slot -> slot.getOwnerJobID() == jobId),
                "preflight must not assign a slot to rejected job " + jobId);
    }

    private void assertSlotsOwnedBy(long jobId) {
        List<SlotProfile> assigned =
                coordinator.getResourceManager().getAssignedSlots(Collections.emptyMap());
        Assertions.assertEquals(FIXED_SLOT_NUM, assigned.size(), "assigned slots: " + assigned);
        Assertions.assertTrue(
                assigned.stream().allMatch(slot -> slot.getOwnerJobID() == jobId),
                () -> "all assigned slots must belong to job " + jobId + ": " + assigned);
        assertSlotCounts(FIXED_SLOT_NUM, 0);
    }

    private void assertSlotCounts(int expectedAssigned, int expectedUnassigned) {
        Assertions.assertEquals(
                expectedAssigned,
                coordinator.getResourceManager().getAssignedSlots(Collections.emptyMap()).size(),
                "assigned slot count");
        Assertions.assertEquals(
                expectedUnassigned,
                coordinator.getResourceManager().getUnassignedSlots(Collections.emptyMap()).size(),
                "unassigned slot count");
    }

    private void awaitCondition(String description, CheckedBooleanSupplier condition) {
        Awaitility.await()
                .atMost(LIFECYCLE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(250, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> Assertions.assertTrue(condition.getAsBoolean(), description));
    }

    private Response getHttp(String path) {
        return http().get(HOST + httpPort + CONTEXT_PATH + path).then().extract().response();
    }

    private Response post(String path, String body) {
        return http().contentType("application/json")
                .body(body)
                .post(HOST + httpPort + CONTEXT_PATH + path)
                .then()
                .extract()
                .response();
    }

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

    private static JsonObject jobRequest(
            long jobId,
            String jobName,
            boolean streaming,
            String restoreMode,
            Long restoreSourceJobId) {
        JsonObject params =
                new JsonObject().add("jobId", Long.toString(jobId)).add("jobName", jobName);
        if (restoreMode != null) {
            params.add("restoreMode", restoreMode);
            params.add("restoreSourceJobId", Long.toString(restoreSourceJobId));
        }

        JsonObject source =
                new JsonObject()
                        .add("plugin_name", "FakeSource")
                        .add("plugin_output", "fake")
                        .add("row.num", streaming ? 100000000 : 1)
                        .add(
                                "schema",
                                new JsonObject()
                                        .add("fields", new JsonObject().add("name", "string")));
        if (streaming) {
            source.add("split.num", 1).add("split.read-interval", 50);
        }
        JsonObject sink =
                new JsonObject()
                        .add("plugin_name", "Console")
                        .add("plugin_input", new JsonArray().add("fake"));
        return new JsonObject()
                .add("params", params)
                .add(
                        "env",
                        new JsonObject()
                                .add("job.mode", streaming ? "STREAMING" : "BATCH")
                                .add("job.name", jobName)
                                .add("parallelism", 1))
                .add("source", new JsonArray().add(source))
                .add("transform", new JsonArray())
                .add("sink", new JsonArray().add(sink));
    }

    @FunctionalInterface
    private interface CheckedBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }
}
