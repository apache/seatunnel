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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.failedjobrestore.FailOnceSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the terminal-state contract of the Zeta job control operations: once a job
 * has reached {@link JobStatus#FINISHED}, {@link JobStatus#FAILED} or {@link
 * JobStatus#SAVEPOINT_DONE}, a later cancel/stop/savepoint request must leave the persisted
 * terminal state alone, and it must not run the terminal checkpoint cleanup that deletes the job's
 * recovery data.
 *
 * <p><b>Contract under test.</b> A control operation reaches the engine through two layers. The
 * client request is served by {@code CoordinatorService#cancelJob}/{@code #stopJob}/{@code
 * #savePoint}, which look the job up in {@code runningJobMasterMap}; a job that already finished is
 * normally no longer there, so the coordinator must treat the request as a no-op instead of failing
 * the caller. If a {@link JobMaster} is still reachable - the test keeps the reference it captured
 * while the job was running, which is exactly the window a slow operator tool or a retried request
 * hits - the request lands in {@code PhysicalPlan#cancelJob()}, {@code PhysicalPlan#stopJob()} or
 * {@code PhysicalPlan#savepointJob()}, each of which starts with an {@code isEndState()} guard.
 *
 * <p>That guard is the only thing standing between the request and the destructive terminal path.
 * {@code updateJobState(CANCELING)} on an end-state job throws {@code "Job is trying to leave
 * terminal state"}, which {@code PhysicalPlan#updateJobState} converts into {@code makeJobFailing}
 * and a rewrite of the recorded status; and {@code
 * CheckpointManager#clearCheckpointIfNeed(JobStatus)} deletes the job's checkpoint data for {@code
 * FINISHED} and {@code CANCELED} when the savepoint/retain flags do not apply. A cancel that is
 * wrongly accepted for a {@code SAVEPOINT_DONE} job therefore deletes the savepoint the job was
 * stopped to produce, and a cancel that is wrongly accepted for a {@code FAILED} job deletes the
 * only recovery point the failure left behind - while the client-visible status of a live job stays
 * correct, so every live-job test remains green.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The guards are one early return each,
 * far away from the state machine they protect, and the code around them keeps growing (pending
 * queue cancellation, force stop, restore handling, checkpoint retention). A refactor that moves a
 * guard after the pending-queue branch, or that makes cancel "idempotent" by forcing the status to
 * {@code CANCELED}, is invisible to the existing suite: every engine E2E that drives cancel/stop
 * does it against a live or pending job, and no test issues a control operation after the job has
 * reached a terminal state or checks that its checkpoint/savepoint files survive one.
 *
 * <p><b>How the contract is pinned.</b> Each case runs on its own single-node cluster. The test
 * captures the job's {@link JobMaster} while the job is still running, drives the job to a real
 * terminal state, and then fires the client API <em>and</em> the captured master's control methods.
 * It requires that the persisted status and the timestamp of the terminal state are unchanged, that
 * no {@code CANCELED} timestamp appeared, that the history entry keeps its status and error
 * message, and that the checkpoint/savepoint files are the same set. For the {@code SAVEPOINT_DONE}
 * case the test goes one step further and restores the job from the savepoint after the cancel -
 * the only end-to-end proof that the savepoint is still usable - and then cancels the restored job
 * twice to pin that a repeated cancel is a no-op too. The {@code FAILED} case uses the existing
 * fail-once sink fixture so the failure happens strictly after an observed checkpoint, which is the
 * only way to have a real recovery point to protect.
 */
@Slf4j
public class TerminalJobControlOperationIT {

    /** Batch fixture that runs long enough for the test to capture the live job master. */
    private static final String BATCH_CONF = "batch_fake_to_console_slow.conf";

    /** Streaming fixture whose checkpoint interval makes a savepoint observable and restorable. */
    private static final String STREAM_CONF =
            "stream_fake_to_console_savepoint_cluster_restart.conf";

    /** Streaming fixture whose sink fails once, after the test arms it at a write count. */
    private static final String FAIL_CONF =
            "failed-job-checkpoint/stream_fake_to_fail_once_sink.conf";

    /** Local-file checkpoint storage namespace configured by the shared test seatunnel.yaml. */
    private static final String CHECKPOINT_STORAGE_ROOT = "/tmp/seatunnel/checkpoint_snapshot/";

    /** Upper bound to wait for the one-node cluster to form and register its slots. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;

    /** Upper bound for every job-status transition. */
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Upper bound for a control operation to return; it must never block the caller. */
    private static final long CONTROL_OPERATION_TIMEOUT_SECONDS = 60L;

    /**
     * Delay applied to the terminal state cleanup. The default is one minute; the test shortens it
     * for the savepoint case, which has to wait for the terminal state to be released before it can
     * restore the same job id.
     */
    private static final long TERMINAL_STATE_HOLD_MILLIS = 20000L;

    /** Shorter cleanup delay for the savepoint case, which waits for the terminal state to go. */
    private static final long RESTORABLE_TERMINAL_STATE_HOLD_MILLIS = 5000L;

    /** Checkpoints required before the fail-once sink is armed, so a recovery point exists. */
    private static final long CHECKPOINTS_BEFORE_FAILURE = 2L;

    /** Rows the fail-once sink writes after arming before it throws the single failure. */
    private static final int WRITES_BEFORE_FAILURE = 50;

    /** Attempts allowed for a savepoint request while the tasks are still becoming ready. */
    private static final int SAVEPOINT_ATTEMPTS = 30;

    /**
     * A cancel, a stop and a savepoint aimed at a {@link JobStatus#FINISHED} job must leave the job
     * exactly as it finished.
     *
     * <p>The test captures the job's master while it runs, waits for the batch job to finish, and
     * then drives every control door - the client API, the force/stop variant and the captured
     * master's own cancel/stop/savepoint - and requires that none of them rewrites the terminal
     * status, adds a {@code CANCELED} timestamp, changes the history entry or publishes a
     * savepoint.
     */
    @Test
    public void testControlOperationsOnFinishedJobKeepItsTerminalState() throws Exception {
        String clusterName = "TerminalJobControlOperationIT_finished_" + System.nanoTime();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        long jobId = -1L;
        try {
            SeaTunnelConfig seaTunnelConfig =
                    getSeaTunnelConfig(clusterName, TERMINAL_STATE_HOLD_MILLIS);
            node = startCluster(seaTunnelConfig);
            engineClient = createClient(clusterName);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("terminal-control-finished");
            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(BATCH_CONF), jobConfig, seaTunnelConfig)
                            .execute();
            jobId = job.getJobId();
            final long targetJobId = jobId;
            JobMaster runningMaster = awaitJobMaster(node, jobId);
            awaitJobStatus(job, JobStatus.FINISHED);

            Long finishedTimestamp = stateTimestamp(node, jobId, JobStatus.FINISHED);
            Assertions.assertNotNull(
                    finishedTimestamp,
                    "A finished job must record the timestamp of its terminal state");
            Assertions.assertNull(
                    stateTimestamp(node, jobId, JobStatus.CANCELED),
                    "A finished job must not have a canceled timestamp before the test starts");

            // Client layer: the coordinator no longer owns a running master for this job.
            Throwable cancelOutcome = attempt(() -> jobClient.cancelJob(targetJobId));
            Throwable stopOutcome = attempt(() -> jobClient.cancelJob(targetJobId, true));
            Throwable savepointOutcome = attempt(() -> jobClient.savePointJob(targetJobId));
            // Master layer: a request that still holds the (now terminal) master must be a no-op.
            Throwable masterCancelOutcome = attempt(runningMaster::cancelJob);
            Throwable masterStopOutcome = attempt(runningMaster::stopJob);
            // JobMaster.savePoint() schedules the real work asynchronously: the returned future
            // must be awaited with a deadline, otherwise the absence-of-savepoint assertion below
            // could observe the persisted state while the operation is still about to run. A
            // timeout is a test failure, not an outcome, so it must not be folded into the logged
            // result like the synchronous control calls above.
            CompletableFuture<Boolean> masterSavepoint = runningMaster.savePoint();
            Boolean masterSavepointCompleted = null;
            Throwable masterSavepointOutcome = null;
            try {
                masterSavepointCompleted =
                        masterSavepoint.get(CONTROL_OPERATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                masterSavepoint.cancel(true);
                throw new AssertionError(
                        "The savepoint request against finished job "
                                + jobId
                                + " did not complete within "
                                + CONTROL_OPERATION_TIMEOUT_SECONDS
                                + " s",
                        timeout);
            } catch (ExecutionException failure) {
                // A request that still holds the terminal master may refuse the savepoint; that is
                // a completed outcome, and the persisted-state assertions below pin the contract.
                masterSavepointOutcome = failure.getCause();
            }
            log.info(
                    "Control operations on finished job {} returned: client(cancel={}, stop={},"
                            + " savepoint={}) master(cancel={}, stop={}, savepoint={})",
                    jobId,
                    describe(cancelOutcome),
                    describe(stopOutcome),
                    describe(savepointOutcome),
                    describe(masterCancelOutcome),
                    describe(masterStopOutcome),
                    describe(masterSavepointOutcome));
            if (masterSavepointCompleted != null) {
                Assertions.assertFalse(
                        masterSavepointCompleted,
                        "A savepoint request against a finished job must not report a completed"
                                + " savepoint");
            }

            Assertions.assertNull(
                    cancelOutcome,
                    "A cancel on a finished job must be a no-op for the caller, not an error");
            Assertions.assertNull(
                    stopOutcome,
                    "A force cancel/stop on a finished job must be a no-op for the caller");
            Assertions.assertNull(
                    masterCancelOutcome,
                    "A cancel that still holds the terminal master must be a no-op");
            Assertions.assertNull(
                    masterStopOutcome,
                    "A stop that still holds the terminal master must be a no-op");
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    persistedJobState(node, jobId),
                    "A control operation must not rewrite the terminal state of a finished job");
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    job.getJobStatus(),
                    "The client must still observe the finished job as FINISHED");
            Assertions.assertEquals(
                    finishedTimestamp,
                    stateTimestamp(node, jobId, JobStatus.FINISHED),
                    "A rejected control operation must not record a new FINISHED transition");
            Assertions.assertNull(
                    stateTimestamp(node, jobId, JobStatus.CANCELED),
                    "A rejected control operation must not record a canceled transition");
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    historyState(node, jobId).getJobStatus(),
                    "The history entry of a finished job must keep its status");
            Assertions.assertTrue(
                    savepointData(jobClient, jobId).isEmpty(),
                    "A savepoint request against a finished job must not publish a savepoint");
        } finally {
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteCheckpointDir(jobId);
        }
    }

    /**
     * A cancel aimed at a {@link JobStatus#FAILED} job must keep the failure and its recovery
     * checkpoint.
     *
     * <p>A permanently failed job keeps its last completed checkpoint because that is the
     * operator's only recovery point (see {@code FailedJobCheckpointRestoreIT}). The failure path
     * is also the terminal transition that operator tooling is most likely to "clean up" with a
     * cancel, so this case fails a real job after an observed checkpoint, cancels it through both
     * layers, and requires the failed status, the error message and the retained checkpoint files
     * to be untouched.
     */
    @Test
    public void testCancelOnFailedJobKeepsItsRecoveryCheckpoint() throws Exception {
        String clusterName = "TerminalJobControlOperationIT_failed_" + System.nanoTime();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        long jobId = -1L;
        try {
            FailOnceSinkWriter.reset();
            SeaTunnelConfig seaTunnelConfig =
                    getSeaTunnelConfig(clusterName, TERMINAL_STATE_HOLD_MILLIS);
            node = startCluster(seaTunnelConfig);
            engineClient = createClient(clusterName);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("terminal-control-failed");
            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(FAIL_CONF), jobConfig, seaTunnelConfig)
                            .execute();
            jobId = job.getJobId();
            final long targetJobId = jobId;
            JobMaster runningMaster = awaitJobMaster(node, jobId);
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitCompletedCheckpoint(
                    jobClient, jobId, CHECKPOINTS_BEFORE_FAILURE, "before the permanent failure");

            // Arm the failure only after a checkpoint was observed, so the job really has a
            // recovery point to lose when the cancel arrives.
            FailOnceSinkWriter.armAfter(WRITES_BEFORE_FAILURE);
            CompletableFuture<JobStatus> terminalStatus =
                    CompletableFuture.supplyAsync(job::waitForJobComplete);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    terminalStatus.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "With job.retry.times=0 the armed sink failure must end the job as FAILED");

            File checkpointDir = checkpointDir(jobId);
            Set<String> retainedFiles = awaitStableCheckpointFiles(checkpointDir);
            Assertions.assertFalse(
                    retainedFiles.isEmpty(),
                    "The failed job must keep the checkpoint that is its recovery point");
            JobHistoryService.JobState historyBefore = historyState(node, jobId);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    historyBefore.getJobStatus(),
                    "The failed job must be recorded as FAILED before the cancel");
            String errorBefore = historyBefore.getErrorMessage();

            Throwable cancelOutcome = attempt(() -> jobClient.cancelJob(targetJobId));
            Throwable stopOutcome = attempt(() -> jobClient.cancelJob(targetJobId, true));
            Throwable masterCancelOutcome = attempt(runningMaster::cancelJob);
            Throwable masterStopOutcome = attempt(runningMaster::stopJob);
            log.info(
                    "Control operations on failed job {} returned: client(cancel={}, stop={})"
                            + " master(cancel={}, stop={})",
                    jobId,
                    describe(cancelOutcome),
                    describe(stopOutcome),
                    describe(masterCancelOutcome),
                    describe(masterStopOutcome));

            Assertions.assertNull(
                    cancelOutcome,
                    "A cancel on a failed job must be a no-op for the caller, not an error");
            Assertions.assertNull(
                    stopOutcome,
                    "A force cancel/stop on a failed job must be a no-op for the caller");
            Assertions.assertNull(
                    masterCancelOutcome,
                    "A cancel that still holds the failed job's master must be a no-op");
            Assertions.assertNull(
                    masterStopOutcome,
                    "A stop that still holds the failed job's master must be a no-op");
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    persistedJobState(node, jobId),
                    "A cancel must not rewrite the terminal state of a failed job");
            Assertions.assertNull(
                    stateTimestamp(node, jobId, JobStatus.CANCELED),
                    "A rejected cancel must not record a canceled transition for a failed job");
            JobHistoryService.JobState historyAfter = historyState(node, jobId);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    historyAfter.getJobStatus(),
                    "A cancel must not rewrite the history entry of a failed job");
            Assertions.assertEquals(
                    errorBefore,
                    historyAfter.getErrorMessage(),
                    "A cancel must not erase the failure cause of a failed job");

            // A cancel that were wrongly accepted would delete the checkpoint data through the
            // CANCELED branch of the terminal cleanup, so the retained file set is the real proof.
            Assertions.assertEquals(
                    retainedFiles,
                    checkpointFileNames(checkpointDir),
                    "A cancel must not delete the recovery checkpoint of a failed job");
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    job.getJobStatus(),
                    "The client must still observe the failed job as FAILED");
        } finally {
            FailOnceSinkWriter.reset();
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteCheckpointDir(jobId);
        }
    }

    /**
     * A cancel aimed at a {@link JobStatus#SAVEPOINT_DONE} job must keep the savepoint restorable.
     *
     * <p>This is the case where an accepted cancel is destructive rather than cosmetic: the job was
     * stopped <em>to produce</em> a savepoint, and the terminal cleanup for {@code CANCELED}
     * deletes checkpoint data. The test stops a streaming job with a savepoint, keeps the master
     * reference it captured while the job was running, cancels the finished job through both
     * layers, checks that the savepoint files survived the terminal cleanup, restores the job from
     * that savepoint, and only then cancels the restored job - twice, to pin that a repeated cancel
     * on a terminal job is a no-op as well. A fresh batch job at the end proves the cluster and its
     * slot pool are still healthy.
     */
    @Test
    public void testCancelOnSavepointDoneJobKeepsTheSavepointRestorable() throws Exception {
        String clusterName = "TerminalJobControlOperationIT_savepoint_" + System.nanoTime();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        long jobId = -1L;
        long healthCheckJobId = -1L;
        try {
            SeaTunnelConfig seaTunnelConfig =
                    getSeaTunnelConfig(clusterName, RESTORABLE_TERMINAL_STATE_HOLD_MILLIS);
            node = startCluster(seaTunnelConfig);
            engineClient = createClient(clusterName);
            JobClient jobClient = engineClient.createJobClient();

            String confPath = TestUtils.getResource(STREAM_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("terminal-control-savepoint");
            ClientJobProxy job =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, seaTunnelConfig)
                            .execute();
            jobId = job.getJobId();
            final long targetJobId = jobId;
            JobMaster runningMaster = awaitJobMaster(node, jobId);
            awaitJobStatus(job, JobStatus.RUNNING);
            awaitCompletedCheckpoint(jobClient, jobId, 1L, "before the savepoint");

            savepointWithRetry(engineClient, job, jobId);
            awaitJobStatus(job, JobStatus.SAVEPOINT_DONE);
            List<JobPipelineCheckpointData> savepointBefore = awaitSavepointData(jobClient, jobId);
            Set<Long> savepointIdsBefore = checkpointIdsOf(savepointBefore);
            File checkpointDir = checkpointDir(jobId);
            Set<String> filesBefore = checkpointFileNames(checkpointDir);
            Assertions.assertFalse(
                    filesBefore.isEmpty(),
                    "A savepoint that reported SAVEPOINT_DONE must have persisted its state");

            Throwable cancelOutcome = attempt(() -> jobClient.cancelJob(targetJobId));
            Throwable masterCancelOutcome = attempt(runningMaster::cancelJob);
            Throwable masterStopOutcome = attempt(runningMaster::stopJob);
            log.info(
                    "Cancel on savepoint-done job {} returned: client={} master(cancel={}, stop={})",
                    jobId,
                    describe(cancelOutcome),
                    describe(masterCancelOutcome),
                    describe(masterStopOutcome));

            Assertions.assertNull(
                    cancelOutcome,
                    "A cancel on a savepoint-done job must be a no-op for the caller, not an error");
            Assertions.assertNull(
                    masterCancelOutcome,
                    "A cancel that still holds the savepoint-done master must be a no-op");
            Assertions.assertNull(
                    masterStopOutcome,
                    "A stop that still holds the savepoint-done master must be a no-op");
            Assertions.assertEquals(
                    JobStatus.SAVEPOINT_DONE,
                    persistedJobState(node, jobId),
                    "A cancel must not rewrite the terminal state of a savepoint-done job");
            Assertions.assertNull(
                    stateTimestamp(node, jobId, JobStatus.CANCELED),
                    "A rejected cancel must not record a canceled transition for a savepoint-done"
                            + " job");
            Assertions.assertEquals(
                    savepointIdsBefore,
                    checkpointIdsOf(savepointData(jobClient, jobId)),
                    "A cancel must not change the savepoint that the job published");

            // Wait until the terminal cleanup released the job state, then check the storage the
            // cleanup would have pruned if it had treated the job as canceled.
            awaitJobStateRemoved(node, jobId);
            Assertions.assertEquals(
                    filesBefore,
                    checkpointFileNames(checkpointDir),
                    "The terminal cleanup of a savepoint-done job must keep its savepoint files");

            // The only end-to-end proof that the savepoint is still usable: restore it.
            ClientJobProxy restored =
                    engineClient
                            .restoreExecutionContext(confPath, jobConfig, seaTunnelConfig, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, restored.getJobId(), "A savepoint restore must keep the job id");
            awaitJobStatus(restored, JobStatus.RUNNING);

            // Cancelling the restored job is legitimate, and the second cancel must be a no-op.
            cancelJobBounded(engineClient, jobId);
            awaitJobStatus(restored, JobStatus.CANCELED);
            Long canceledTimestamp = stateTimestamp(node, jobId, JobStatus.CANCELED);
            Assertions.assertNotNull(
                    canceledTimestamp,
                    "Cancelling a running restored job must record its canceled timestamp");
            Throwable secondCancelOutcome = attempt(() -> jobClient.cancelJob(targetJobId));
            log.info(
                    "Repeated cancel on canceled job {} returned: {}",
                    jobId,
                    describe(secondCancelOutcome));
            Assertions.assertNull(
                    secondCancelOutcome,
                    "A repeated cancel on a canceled job must be a no-op for the caller");
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    restored.getJobStatus(),
                    "A repeated cancel must keep the job in its canceled terminal state");
            Assertions.assertEquals(
                    canceledTimestamp,
                    stateTimestamp(node, jobId, JobStatus.CANCELED),
                    "A repeated cancel must not record a new canceled transition");

            // The cluster must still be able to run a job: no slot or task was leaked by the
            // rejected cancels.
            JobConfig healthCheckConfig = new JobConfig();
            healthCheckConfig.setName("terminal-control-health-check");
            ClientJobProxy healthCheck =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(BATCH_CONF),
                                    healthCheckConfig,
                                    seaTunnelConfig)
                            .execute();
            healthCheckJobId = healthCheck.getJobId();
            awaitJobStatus(healthCheck, JobStatus.FINISHED);
        } finally {
            closeQuietly(engineClient);
            shutdownQuietly(node);
            deleteCheckpointDir(jobId);
            deleteCheckpointDir(healthCheckJobId);
        }
    }

    /**
     * Requests a savepoint until the engine accepts it.
     *
     * <p>A savepoint can be rejected with {@code "Task not all ready"} while the tasks are still
     * starting up; that rejection is a normal precondition failure that leaves the job running (see
     * {@code SavepointPreconditionRecoveryIT}), so the test retries instead of treating it as a
     * failure.
     */
    private static void savepointWithRetry(
            SeaTunnelClient engineClient, ClientJobProxy job, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            try {
                                engineClient.savePointJob(jobId);
                            } catch (Throwable t) {
                                log.info(
                                        "Savepoint for job {} was not accepted yet: {}",
                                        jobId,
                                        describe(t));
                            }
                            Assertions.assertEquals(
                                    JobStatus.SAVEPOINT_DONE,
                                    job.getJobStatus(),
                                    "Waiting for the savepoint of job " + jobId);
                        });
    }

    /**
     * Cancels a running job on a test-owned daemon executor and waits at most {@link
     * #CONTROL_OPERATION_TIMEOUT_SECONDS}.
     *
     * <p>The client cancel joins the coordinator response without any test-controlled timeout.
     * Running it here keeps a stuck master from blocking the terminal-state observation and the
     * teardown that follow; the daemon thread is abandoned after the bounded wait.
     */
    private static void cancelJobBounded(SeaTunnelClient engineClient, long jobId)
            throws Exception {
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "terminal-job-control-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cancelExecutor
                    .submit(
                            () -> {
                                engineClient.cancelJob(jobId);
                                return null;
                            })
                    .get(CONTROL_OPERATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    /**
     * Runs a control operation and returns what it threw, so a rejection can be logged and the
     * contract can be asserted on the persisted state instead of on the exception type.
     */
    private static Throwable attempt(ControlOperation operation) {
        CompletableFuture<Throwable> outcome =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                operation.run();
                                return null;
                            } catch (Throwable t) {
                                return t;
                            }
                        });
        try {
            return outcome.get(CONTROL_OPERATION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            outcome.cancel(true);
            throw new AssertionError(
                    "A control operation on a terminal job did not return within "
                            + CONTROL_OPERATION_TIMEOUT_SECONDS
                            + " s",
                    e);
        }
    }

    private static String describe(Throwable outcome) {
        return outcome == null ? "accepted" : outcome.getClass().getSimpleName();
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        job.getJobStatus(),
                                        "Waiting for job "
                                                + job.getJobId()
                                                + " to be "
                                                + expected));
    }

    /** Waits until the job's pipeline has completed a checkpoint at or above {@code minimumId}. */
    private static void awaitCompletedCheckpoint(
            JobClient jobClient, long jobId, long minimumId, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> checkpoints =
                                    jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
                            Assertions.assertFalse(
                                    checkpoints.isEmpty(),
                                    "No checkpoint for " + description + " of job " + jobId);
                            long newest =
                                    checkpoints.stream()
                                            .mapToLong(JobPipelineCheckpointData::getCheckpointId)
                                            .max()
                                            .orElse(-1L);
                            Assertions.assertTrue(
                                    newest >= minimumId,
                                    "Waiting for checkpoint id >= "
                                            + minimumId
                                            + " "
                                            + description
                                            + ", but the newest is "
                                            + newest);
                        });
    }

    private static List<JobPipelineCheckpointData> awaitSavepointData(
            JobClient jobClient, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        savepointData(jobClient, jobId).isEmpty(),
                                        "No savepoint data was published for job " + jobId));
        return savepointData(jobClient, jobId);
    }

    private static List<JobPipelineCheckpointData> savepointData(JobClient jobClient, long jobId) {
        return jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
    }

    private static Set<Long> checkpointIdsOf(List<JobPipelineCheckpointData> checkpoints) {
        return checkpoints.stream()
                .map(JobPipelineCheckpointData::getCheckpointId)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    /**
     * Captures the job's master while the job is live.
     *
     * <p>The engine releases the master as soon as the job reaches a terminal state, so a control
     * request that still holds this reference is exactly the "late request" this test guards.
     */
    private static JobMaster awaitJobMaster(HazelcastInstanceImpl node, long jobId) {
        AtomicReference<JobMaster> captured = new AtomicReference<>();
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster = getJobMaster(node, jobId);
                            Assertions.assertNotNull(
                                    jobMaster, "The live job must own a master before it ends");
                            captured.set(jobMaster);
                        });
        return captured.get();
    }

    private static void awaitJobStateRemoved(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(node, jobId),
                                        "The terminal cleanup must release the job state of job "
                                                + jobId));
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = seaTunnelServer(node);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static JobStatus persistedJobState(HazelcastInstanceImpl node, long jobId) {
        IMap<Object, Object> runningJobStateIMap = node.getMap(Constant.IMAP_RUNNING_JOB_STATE);
        return (JobStatus) runningJobStateIMap.get(jobId);
    }

    private static Long stateTimestamp(
            HazelcastInstanceImpl node, long jobId, JobStatus jobStatus) {
        IMap<Object, Long[]> timestampsIMap = node.getMap(Constant.IMAP_STATE_TIMESTAMPS);
        Long[] timestamps = timestampsIMap.get(jobId);
        return timestamps == null ? null : timestamps[jobStatus.ordinal()];
    }

    private static JobHistoryService.JobState historyState(HazelcastInstanceImpl node, long jobId) {
        IMap<Long, JobHistoryService.JobState> finishedJobStateIMap =
                node.getMap(Constant.IMAP_FINISHED_JOB_STATE);
        JobHistoryService.JobState state = finishedJobStateIMap.get(jobId);
        Assertions.assertNotNull(state, "The history entry of job " + jobId + " must exist");
        return state;
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static File checkpointDir(long jobId) {
        return new File(CHECKPOINT_STORAGE_ROOT + jobId);
    }

    /** Waits until the checkpoint files of a terminal job stopped changing, then returns them. */
    private static Set<String> awaitStableCheckpointFiles(File checkpointDir) {
        Set<String> last = checkpointFileNames(checkpointDir);
        long stableSince = System.currentTimeMillis();
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        while (System.currentTimeMillis() - stableSince < 2000L) {
            Assertions.assertTrue(
                    System.currentTimeMillis() < deadline,
                    "The checkpoint files of "
                            + checkpointDir
                            + " never reached a stable state; the failed job is still"
                            + " checkpointing");
            sleepQuietly(200L);
            Set<String> current = checkpointFileNames(checkpointDir);
            if (!current.equals(last)) {
                last = current;
                stableSince = System.currentTimeMillis();
            }
        }
        return last;
    }

    private static Set<String> checkpointFileNames(File checkpointDir) {
        File[] files = checkpointDir.listFiles((dir, name) -> name.endsWith(".ser"));
        if (files == null) {
            return Collections.emptySet();
        }
        return Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
    }

    private static void deleteCheckpointDir(long jobId) {
        if (jobId > 0) {
            FileUtils.deleteFile(CHECKPOINT_STORAGE_ROOT + jobId);
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for checkpoint files", e);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(
            String clusterName, long stateCleanupDelayMillis) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterName));
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(stateCleanupDelayMillis);
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    private static HazelcastInstanceImpl startCluster(SeaTunnelConfig seaTunnelConfig) {
        HazelcastInstanceImpl node =
                SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(1, node.getCluster().getMembers().size());
                            SeaTunnelServer server = seaTunnelServer(node);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    1,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the node to register its slots");
                        });
        return node;
    }

    private static SeaTunnelClient createClient(String clusterName) {
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
        return new SeaTunnelClient(clientConfig);
    }

    private static void closeQuietly(SeaTunnelClient engineClient) {
        if (engineClient != null) {
            try {
                engineClient.close();
            } catch (Throwable t) {
                log.warn("Failed to close the engine client", t);
            }
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            node.shutdown();
        }
    }

    /** A control operation that the test drives against a terminal job. */
    @FunctionalInterface
    private interface ControlOperation {
        void run() throws Exception;
    }
}
