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
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.failedjobrestore.FailOnceSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.common.mapper.TypeRef;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.restassured.RestAssured.given;

/**
 * E2E guard for the memory-bound half of the checkpoint monitor contract: the per-job monitor entry
 * behind {@code GET /hazelcast/rest/maps/jobs/checkpoints/<jobId>} must be released when a job
 * reaches <em>any</em> terminal status, not only the two statuses the cleanup enumerates today.
 *
 * <p><b>Contract under test.</b> {@code CheckpointMonitorService} keeps one {@code
 * engine_checkpoint_monitor} entry per job (excluded from IMap persistence by issue #13013, so it
 * is pure in-memory observability state). The entry is written by the real checkpoint pipeline
 * ({@code CheckpointCoordinator} -> monitor events) and removed by {@code
 * CheckpointManager#clearCheckpointIfNeed(JobStatus)}, which {@code JobMaster#cleanJob()} calls
 * with the plan's terminal status on every job end. The release condition, however, enumerates
 * {@code FINISHED} and {@code CANCELED} only. A job that ends {@code FAILED} - the least exercised
 * terminal transition, and one whose checkpoint <em>storage</em> is deliberately retained as the
 * operator's recovery point - and a job stopped with a savepoint ({@code SAVEPOINT_DONE}) therefore
 * keep their monitor entry forever: on a long-lived cluster the map grows without bound, and the
 * REST view keeps serving data for dead job ids. This test drives a real job through each terminal
 * status on one cluster and requires that the monitor entry (1) existed with real
 * completed-checkpoint counts while the job ran, and (2) is gone afterwards, while the terminal
 * job's checkpoint <em>storage</em> - the failed job's retained checkpoints and the savepoint a
 * restore needs - is not touched by that release.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The release is a per-status condition
 * in engine business code, so a test-only view of it cannot exist: only a job that really ends
 * {@code FAILED} or {@code SAVEPOINT_DONE} can observe the difference. The failure injection is
 * deterministic (the fixture sink throws exactly once after the test arms it, and {@code
 * job.retry.times=0} makes that write failure terminal), and the savepoint stop is the engine's own
 * stop-with-savepoint operation, so both terminal transitions are reproducible. A regression in
 * either direction is caught: dropping the release re-leaks the entry, while a "fix" that also
 * deletes the storage for {@code FAILED} or {@code SAVEPOINT_DONE} destroys the failed job's
 * recovery point and the savepoint itself.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code RestApiIT#testCheckpointOverview
 * *AndHistoryApi()} feeds the monitor service synthetic events directly and never ends a job;
 * {@code CheckpointMonitorStartupRaceIT} uses the overview only as a wait condition for a cold
 * start; the open PR #13827 guards the response shape, counters and a master switch, and cancels
 * its job at the end - the one status the current cleanup handles. No existing test ends a job
 * {@code FAILED} or {@code SAVEPOINT_DONE} and then looks at the monitor view.
 *
 * <p><b>Verification.</b> One in-JVM node with HTTP enabled runs three jobs from the shared {@code
 * failed-job-checkpoint} fixture (a STREAMING FakeSource -> fail-once sink with {@code
 * checkpoint.interval=300} and {@code job.retry.times=0}); the sink only fails when armed, so the
 * same fixture serves the cancelled and the savepoint-stopped job too. Each phase first waits for
 * real completed checkpoints (so "released" cannot pass vacuously on an entry that never existed),
 * then drives the terminal status and awaits the release. The FAILED phase additionally requires
 * the job's checkpoint files to survive, and the savepoint phase requires the savepoint to stay
 * readable, pinning that the release touches the monitor view only. The test lives in its own class
 * because {@code FailOnceSinkWriter}'s static counters must not leak into sibling tests, the same
 * isolation reason {@code FailedJobCheckpointRestoreIT} documents.
 */
@Slf4j
public class CheckpointMonitorTerminalStatusCleanupIT {

    private static final String CONF_FILE =
            "failed-job-checkpoint/stream_fake_to_fail_once_sink.conf";

    private static final String HOST = "http://localhost:";

    /** Distinct from the ports other in-JVM REST tests in this module pin. */
    private static final int HTTP_PORT = 18090;

    private static final String HTTP_CONTEXT_PATH = "/seatunnel";

    /** Upper bound for cluster formation and every job-status transition. */
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Upper bound for the monitor release after a job reaches a terminal status. */
    private static final long RELEASE_TIMEOUT_SECONDS = 30L;

    /**
     * Completed checkpoints required while a job runs, so the released-entry assertion can only
     * pass on an entry that really existed and was fed by the real checkpoint pipeline.
     */
    private static final long REQUIRED_COMPLETED_CHECKPOINTS = 3L;

    /** Rows written after arming before the single intentional failure. */
    private static final int WRITES_BEFORE_FAILURE = 50;

    /** Local-file checkpoint storage namespace configured by the shared test seatunnel.yaml. */
    private static final String CHECKPOINT_STORAGE_ROOT = "/tmp/seatunnel/checkpoint_snapshot/";

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private String restBaseUrl;
    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();
    private final List<Long> jobIdsWithStorage = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        String testClusterName =
                TestUtils.getClusterName("CheckpointMonitorTerminalStatusCleanupIT");
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(HTTP_PORT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setContextPath(HTTP_CONTEXT_PATH);
        restBaseUrl = HOST + HTTP_PORT + HTTP_CONTEXT_PATH;

        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterEach
    void tearDown() {
        // Never leave a checkpoint parked in the fixture: a job cannot settle while its
        // snapshotState call is still blocked.
        FailOnceSinkWriter.releaseSnapshotHold();
        submittedJobs.forEach(
                job -> {
                    try {
                        engineClient.cancelJob(job.getJobId());
                    } catch (Throwable t) {
                        log.warn("Failed to cancel job {}: {}", job.getJobId(), t.getMessage());
                    }
                });
        submittedJobs.clear();
        if (engineClient != null) {
            try {
                engineClient.close();
            } catch (Throwable t) {
                log.warn("Failed to close the engine client", t);
            }
        }
        if (node != null) {
            node.shutdown();
        }
        jobIdsWithStorage.forEach(jobId -> FileUtils.deleteFile(CHECKPOINT_STORAGE_ROOT + jobId));
        jobIdsWithStorage.clear();
    }

    @Test
    void testMonitorEntryIsReleasedForEveryTerminalStatus() throws Exception {
        // ---------------- phase 1: CANCELED, the control status the release already handles
        FailOnceSinkWriter.reset();
        ClientJobProxy cancelledJob = submitJob("monitor-terminal-cleanup-cancelled");
        long cancelledJobId = cancelledJob.getJobId();
        awaitJobStatus(cancelledJob, JobStatus.RUNNING);
        awaitMonitorCompletedCount(cancelledJobId, REQUIRED_COMPLETED_CHECKPOINTS);

        engineClient.cancelJob(cancelledJobId);
        awaitJobStatus(cancelledJob, JobStatus.CANCELED);
        awaitMonitorReleased(cancelledJobId, JobStatus.CANCELED);

        // ---------------- phase 2: FAILED, the recovery terminal status
        FailOnceSinkWriter.reset();
        ClientJobProxy failedJob = submitJob("monitor-terminal-cleanup-failed");
        long failedJobId = failedJob.getJobId();
        jobIdsWithStorage.add(failedJobId);
        awaitJobStatus(failedJob, JobStatus.RUNNING);
        awaitMonitorCompletedCount(failedJobId, REQUIRED_COMPLETED_CHECKPOINTS);

        // Arm only now, so the failure is strictly after the checkpoints observed above.
        FailOnceSinkWriter.armAfter(WRITES_BEFORE_FAILURE);
        JobStatus failedTerminal =
                CompletableFuture.supplyAsync(() -> failedJob.waitForJobCompleteV2().getStatus())
                        .get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Assertions.assertEquals(
                JobStatus.FAILED,
                failedTerminal,
                "With job.retry.times=0 the armed sink failure must end the job as FAILED");

        // A FAILED job's checkpoint storage is the operator's recovery point and must survive the
        // terminal cleanup; only the monitor view is released.
        awaitMonitorReleased(failedJobId, JobStatus.FAILED);
        Assertions.assertTrue(
                checkpointFileCount(failedJobId) > 0,
                "A FAILED job must keep its completed checkpoints in storage for recovery, but "
                        + CHECKPOINT_STORAGE_ROOT
                        + failedJobId
                        + " holds no checkpoint file");

        // ---------------- phase 3: SAVEPOINT_DONE, the restore terminal status
        FailOnceSinkWriter.reset();
        ClientJobProxy savedJob = submitJob("monitor-terminal-cleanup-savepoint");
        long savedJobId = savedJob.getJobId();
        jobIdsWithStorage.add(savedJobId);
        awaitJobStatus(savedJob, JobStatus.RUNNING);
        awaitMonitorCompletedCount(savedJobId, REQUIRED_COMPLETED_CHECKPOINTS);

        // Stop-with-savepoint is the engine's own operation: the job ends SAVEPOINT_DONE.
        engineClient.savePointJob(savedJobId);
        awaitJobStatus(savedJob, JobStatus.SAVEPOINT_DONE);

        // The monitor entry must be released, and the savepoint a restore needs must survive it.
        awaitMonitorReleased(savedJobId, JobStatus.SAVEPOINT_DONE);
        JobClient jobClient = engineClient.createJobClient();
        List<JobPipelineCheckpointData> savepointData =
                jobClient.getCheckpointData(savedJobId, RestoreMode.SAVEPOINT);
        Assertions.assertFalse(
                savepointData.isEmpty(),
                "Releasing the monitor entry must not delete the savepoint, but no savepoint "
                        + "checkpoint is readable for job "
                        + savedJobId);
        Assertions.assertEquals(
                CheckpointType.SAVEPOINT_TYPE,
                savepointData.get(0).getCheckpointType(),
                "The surviving stop-with-savepoint checkpoint must be a savepoint-type "
                        + "checkpoint");

        // ---------------- final sweep: no phase may leave its monitor entry behind
        Arrays.asList(cancelledJobId, failedJobId, savedJobId)
                .forEach(
                        jobId -> {
                            Assertions.assertTrue(
                                    monitorEntryReleased(jobId),
                                    "The monitor entry of terminal job "
                                            + jobId
                                            + " came back after its release");
                        });
    }

    private ClientJobProxy submitJob(String jobName) throws Exception {
        String confPath = TestUtils.getResource(CONF_FILE);
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobProxy jobProxy =
                engineClient.createExecutionContext(confPath, jobConfig, seaTunnelConfig).execute();
        submittedJobs.add(jobProxy);
        return jobProxy;
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    /**
     * Waits until the job's first pipeline reports completed checkpoints driven by the real
     * checkpoint pipeline, so a later "released" assertion can only pass on an entry that existed.
     */
    private void awaitMonitorCompletedCount(long jobId, long requiredCompleted) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Map<String, Object> overview = getCheckpointOverview(jobId);
                            List<Map<String, Object>> pipelines = pipelinesOf(overview);
                            Assertions.assertFalse(
                                    pipelines.isEmpty(),
                                    "The monitor entry of running job "
                                            + jobId
                                            + " has no pipeline yet, overview: "
                                            + overview);
                            Map<String, Object> counts = castMap(pipelines.get(0).get("counts"));
                            Object completed = counts.get("completed");
                            Assertions.assertTrue(
                                    completed instanceof Number
                                            && ((Number) completed).longValue()
                                                    >= requiredCompleted,
                                    "Waiting for "
                                            + requiredCompleted
                                            + " completed checkpoints of job "
                                            + jobId
                                            + " from the real checkpoint pipeline, counts: "
                                            + counts);
                        });
    }

    /**
     * Waits until the job's monitor entry is released from the REST view: no pipelines in the
     * overview and no retained history entries.
     */
    private void awaitMonitorReleased(long jobId, JobStatus terminalStatus) {
        Awaitility.await()
                .atMost(RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        monitorEntryReleased(jobId),
                                        "A job that ended "
                                                + terminalStatus
                                                + " must release its checkpoint monitor entry, "
                                                + "but the monitor still serves it, overview: "
                                                + getCheckpointOverview(jobId)
                                                + ", history: "
                                                + getCheckpointHistory(jobId)));
    }

    private boolean monitorEntryReleased(long jobId) {
        Map<String, Object> overview = getCheckpointOverview(jobId);
        List<Map<String, Object>> pipelines = pipelinesOf(overview);
        return pipelines.isEmpty() && getCheckpointHistory(jobId).isEmpty();
    }

    private Map<String, Object> getCheckpointOverview(long jobId) {
        return given().get(restBaseUrl + RestConstant.REST_URL_CHECKPOINT_OVERVIEW + "/" + jobId)
                .then()
                .statusCode(200)
                .extract()
                .as(new TypeRef<Map<String, Object>>() {});
    }

    private List<Map<String, Object>> getCheckpointHistory(long jobId) {
        return given().get(restBaseUrl + RestConstant.REST_URL_CHECKPOINT_HISTORY + "/" + jobId)
                .then()
                .statusCode(200)
                .extract()
                .as(new TypeRef<List<Map<String, Object>>>() {});
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> pipelinesOf(Map<String, Object> overview) {
        Object pipelines = overview.get("pipelines");
        if (pipelines == null) {
            return Collections.emptyList();
        }
        return (List<Map<String, Object>>) pipelines;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> castMap(Object value) {
        if (value == null) {
            return Collections.emptyMap();
        }
        return (Map<String, Object>) value;
    }

    private static int checkpointFileCount(long jobId) {
        File checkpointDir = new File(CHECKPOINT_STORAGE_ROOT + jobId);
        File[] files =
                checkpointDir.listFiles(
                        (dir, name) -> name.endsWith(".ser") && new File(dir, name).isFile());
        return files == null ? 0 : files.length;
    }
}
