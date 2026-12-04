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

import org.apache.seatunnel.engine.server.master.JobHistory;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.restorefailure.RestoreFailureProbe;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Guards the Zeta savepoint-restore contract: a restore whose sink cannot re-create its writer from
 * the stored state must fail the restored job, never silently start a fresh writer.
 *
 * <p><b>The contract.</b> A STREAMING job whose sink keeps the consumed-row count as checkpoint
 * state is stopped with a savepoint. The fixture is then armed to reject {@code restoreWriter}, and
 * the savepoint is restored with the normal client flow and {@code job.retry.times=0}. The engine
 * must:
 *
 * <ol>
 *   <li>end the restored job {@code FAILED} instead of reporting it {@code RUNNING} or {@code
 *       FINISHED}, and carry the restore failure on the client-visible result,
 *   <li>never fall back to {@code createWriter} when the restore is rejected, because that would
 *       replay the source from the beginning while the job still looks healthy,
 *   <li>honor the retry budget: exactly one rejected restore attempt with {@code
 *       job.retry.times=0},
 *   <li>release the job master and every fixed slot of the failed job, so a later job can use the
 *       capacity.
 * </ol>
 *
 * <p><b>Why this is not already covered.</b> The existing failure coverage stops at a different
 * phase: the deploy-phase retry guard fails {@code createWriter} before a pipeline ever runs, and
 * the terminal-close guard fails {@code close()} after the pipeline consumed its input. {@code
 * FailedJobCheckpointRestoreIT}, {@code SavepointRestoreIT}, {@code
 * SavepointClusterRestartRestoreIT}, {@code MultiPipelineSavepointRestoreIT}, {@code
 * ParallelSubtaskSavepointRestoreIT} and {@code SavepointRestoreRetryIT} all restore a sink that
 * recreates its writer successfully, so they never exercise the restore-phase error path. {@code
 * CheckpointErrorRestoreEndTest} and {@code JobRuntimeDiagnosticsTest} drive that state machine
 * with mocks instead of real tasks. No engine E2E rejects {@code restoreWriter} and then inspects
 * the terminal state, the retry count and the released capacity.
 *
 * <p><b>Regression it catches.</b> If a rejected restore is treated as "no state, so open a fresh
 * writer", the job stays RUNNING and this test fails at the status assertion and at the writer
 * creation counter. If the restore error is reported fire-and-forget and lost (the family behind
 * issue apache/seatunnel#13315), the job never reaches a terminal state and the bounded wait fails.
 * If the failed restore leaks its fixed slots, the slot assertion fails.
 */
@Slf4j
public class FailedRestoreWriterIT {

    /** One streaming pipeline: FakeSource -> state-carrying test sink, checkpoint.interval=1000. */
    private static final String CONF_FILE =
            "restore-failure/stream_fake_to_restore_failing_sink.conf";

    /** Probe key hard-coded in the job conf; the test arms the same recorder. */
    private static final String PROBE_KEY = "failed-restore-writer";

    /** Fixed-slot pool of the single in-process node. */
    private static final int SLOT_NUM = 2;

    /** Upper bound for one job to reach a terminal state or a checkpoint. */
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Upper bound for a stop-with-savepoint call, which joins its remote future synchronously. */
    private static final long SAVEPOINT_CALL_TIMEOUT_SECONDS = 180L;

    @Test
    public void testSavepointRestoreFailsWhenWriterCannotBeRestored() throws Exception {
        String testCaseName = "testSavepointRestoreFailsWhenWriterCannotBeRestored";
        String testClusterName = "FailedRestoreWriterIT_" + testCaseName;

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            RestoreFailureProbe.reset(PROBE_KEY);

            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            String confPath = TestUtils.getResource(CONF_FILE);

            // 1. Run the source job long enough to complete a periodic checkpoint, then stop it
            // with a savepoint that carries the sink's consumed-row counter.
            ClientJobProxy sourceJob =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, seaTunnelConfig)
                            .execute();
            long jobId = sourceJob.getJobId();
            awaitJobStatus(sourceJob, JobStatus.RUNNING);
            awaitCompletedCheckpoint(node, jobId);
            RestoreFailureProbe.Recorder liveRecorder = RestoreFailureProbe.recorder(PROBE_KEY);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            liveRecorder.rowsWritten() > 0,
                                            "The fixture sink must consume rows, seen: rows="
                                                    + liveRecorder.rowsWritten()
                                                    + ", writers="
                                                    + liveRecorder.writerCreations()));
            long rowsBeforeSavepoint = liveRecorder.rowsWritten();
            log.warn(
                    "Fixture sink consumed {} rows with {} writer creations",
                    rowsBeforeSavepoint,
                    liveRecorder.writerCreations());

            savepointWithinBudget(engineClient, jobId);
            awaitJobStatus(sourceJob, JobStatus.SAVEPOINT_DONE);
            long savepointId = awaitLatestSavepointId(jobClient, jobId);
            log.warn("Source job {} completed its savepoint {}", jobId, savepointId);

            // The stopped job's master must be gone: the restore below has to be a genuine new
            // submission instead of attaching to the finished job's master.
            awaitJobMasterRemoved(node, jobId);

            RestoreFailureProbe.Recorder recorder = RestoreFailureProbe.recorder(PROBE_KEY);
            int writerCreationsBeforeRestore = recorder.writerCreations();
            long rowsBeforeRestore = recorder.rowsWritten();
            recorder.armRestoreFailure();

            // 2. Restore the savepoint. The sink rejects restoreWriter, so with job.retry.times=0
            // the job must fail instead of running with a fresh writer.
            ClientJobProxy restoredJob =
                    engineClient
                            .restoreExecutionContext(confPath, jobConfig, seaTunnelConfig, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, restoredJob.getJobId(), "A savepoint restore must keep the job id");

            CompletableFuture<JobStatus> terminal =
                    CompletableFuture.supplyAsync(restoredJob::waitForJobComplete);
            JobStatus terminalStatus = terminal.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    terminalStatus,
                    "A savepoint whose sink cannot restore its writer must end the job FAILED");

            // 3. The restore error must reach the client-visible result instead of being swallowed.
            JobResult jobResult = restoredJob.getJobResultCache();
            Assertions.assertEquals(JobStatus.FAILED, jobResult.getStatus());
            Assertions.assertNotNull(
                    jobResult.getError(), "The failed restore must carry an error on the result");
            Assertions.assertTrue(
                    jobResult.getError().contains(RestoreFailureProbe.RESTORE_FAILURE_MESSAGE),
                    "The job result must surface the rejected sink restore, but was: "
                            + jobResult.getError());

            // 4. The rejected restore must not fall back to a fresh writer: that would replay the
            // source from the beginning and silently break exactly-once delivery. Exactly one
            // rejected attempt also pins the job.retry.times=0 budget.
            Assertions.assertEquals(
                    1,
                    recorder.restoreAttempts(),
                    "With job.retry.times=0 the rejected restore must be attempted exactly once");
            Assertions.assertEquals(
                    writerCreationsBeforeRestore,
                    recorder.writerCreations(),
                    "A rejected restore must not create a fresh sink writer");
            Assertions.assertEquals(
                    rowsBeforeRestore,
                    recorder.rowsWritten(),
                    "A rejected restore must not replay source rows into the sink");

            // 5. The failed restore must release its job master, fix the FAILED terminal state in
            // the finished-job history and return every fixed slot.
            awaitJobMasterRemoved(node, jobId);

            SeaTunnelServer seaTunnelServer = seaTunnelServer(node);
            CoordinatorService coordinatorService = seaTunnelServer.getCoordinatorService();
            JobHistory jobHistoryService = coordinatorService.getJobHistoryService();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobHistory.JobState historyState =
                    jobHistoryService.getJobDetailState(jobId);
                                Assertions.assertNotNull(
                                        historyState,
                                        "The finished-job history must keep the failed restore");
                                Assertions.assertEquals(
                                        JobStatus.FAILED,
                                        historyState.getJobStatus(),
                                        "The history entry must report the failed restore as"
                                                + " FAILED");
                                Assertions.assertNotNull(
                                        historyState.getErrorMessage(),
                                        "The history entry must keep the restore failure message");
                                Assertions.assertTrue(
                                        historyState
                                                .getErrorMessage()
                                                .contains(
                                                        RestoreFailureProbe
                                                                .RESTORE_FAILURE_MESSAGE),
                                        "The history error must name the rejected restore, but"
                                                + " was: "
                                                + historyState.getErrorMessage());
                            });

            Address workerAddress = node.node.address;
            ResourceManager resourceManager = coordinatorService.getResourceManager();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            resourceManager
                                                    .getRegisterWorker()
                                                    .get(workerAddress)
                                                    .getAssignedSlots()
                                                    .length,
                                            "A failed restore must release every fixed slot"));
            IMap<PipelineLocation, Object> ownedSlotProfiles =
                    node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Assertions.assertTrue(
                    ownedSlotProfiles.keySet().stream()
                            .noneMatch(location -> location.getJobId() == jobId),
                    "The failed restore must own no pipeline slots after its cleanup");
        } finally {
            // The client and the embedded member are torn down independently: an exception from
            // the client close must not skip the member shutdown.
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } catch (Throwable closeFailure) {
                log.warn("Could not close the engine client during teardown", closeFailure);
            }
            try {
                if (node != null) {
                    node.shutdown();
                }
            } catch (Throwable shutdownFailure) {
                log.warn(
                        "Could not shut down the embedded member during teardown", shutdownFailure);
            }
        }
    }

    /**
     * Requests a stop-with-savepoint on a daemon executor so a stuck request fails the test instead
     * of consuming the whole workflow timeout.
     *
     * @param engineClient client used to request the savepoint
     * @param jobId job whose savepoint is requested
     * @throws Exception when the savepoint fails, or an assertion error when it exceeds the budget
     */
    private static void savepointWithinBudget(SeaTunnelClient engineClient, long jobId)
            throws Exception {
        ExecutorService savepointExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "failed-restore-writer-savepoint");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> savepoint = savepointExecutor.submit(() -> engineClient.savePointJob(jobId));
            try {
                savepoint.get(SAVEPOINT_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                savepoint.cancel(true);
                throw new AssertionError(
                        "The stop-with-savepoint for job "
                                + jobId
                                + " did not return within "
                                + SAVEPOINT_CALL_TIMEOUT_SECONDS
                                + " s",
                        timeout);
            }
        } finally {
            savepointExecutor.shutdownNow();
        }
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobProxy.getJobStatus(),
                                        "Waiting for job status " + expected));
    }

    private static void awaitCompletedCheckpoint(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        true,
                                        latestCompletedCheckpointId(node, jobId) > 0L,
                                        "Waiting for the first completed checkpoint of job "
                                                + jobId));
    }

    private static long awaitLatestSavepointId(JobClient jobClient, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        checkpointData(jobClient, jobId, RestoreMode.SAVEPOINT)
                                                .isEmpty(),
                                        "No savepoint data was stored for job " + jobId));
        return checkpointData(jobClient, jobId, RestoreMode.SAVEPOINT).stream()
                .mapToLong(JobPipelineCheckpointData::getCheckpointId)
                .max()
                .orElseThrow(() -> new AssertionError("No savepoint data was stored"));
    }

    private static List<JobPipelineCheckpointData> checkpointData(
            JobClient jobClient, long jobId, RestoreMode restoreMode) {
        return jobClient.getCheckpointData(jobId, restoreMode);
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(node, jobId),
                                        "The terminal job's master must be cleaned up"));
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = seaTunnelServer(node);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static long latestCompletedCheckpointId(HazelcastInstanceImpl node, long jobId) {
        CheckpointOverview overview = checkpointOverview(node, jobId);
        if (overview == null) {
            return -1L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getLatestCompleted)
                .filter(info -> info != null)
                .mapToLong(CheckpointInfo::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    private static CheckpointOverview checkpointOverview(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = seaTunnelServer(node);
        if (server.getEngineContext() == null) {
            return null;
        }
        return server.getEngineContext()
                .getStateStores()
                .auxiliary()
                .checkpointOverviewStateStore()
                .get(jobId);
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }
}
