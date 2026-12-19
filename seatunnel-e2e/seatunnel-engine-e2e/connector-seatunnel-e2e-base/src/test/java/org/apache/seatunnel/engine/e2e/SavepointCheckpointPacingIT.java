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
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the boundary between an explicit stop-with-savepoint and the periodic
 * checkpoint pacing ({@code checkpoint.interval} / the {@code min-pause} env option) of a running
 * Zeta job.
 *
 * <p><b>Contract under test.</b> {@code CheckpointCoordinator#tryTriggerPendingCheckpoint} applies
 * the interval and min-pause gates only to periodic checkpoints ({@code
 * CheckpointType#notFinalCheckpoint()}). An explicit savepoint is created by {@code
 * CheckpointCoordinator#startSavepoint} and dispatched directly, so it must not inherit the pacing
 * window. The job-level spelling of the min-pause knob is the plain {@code min-pause} env option
 * (see {@code docs/en/architecture/fault-tolerance/checkpoint-mechanism.md}); it is surfaced to the
 * coordinator as {@code checkpointMinPause}:
 *
 * <ol>
 *   <li>immediately after a periodic checkpoint completes, the fixture confirms that a job-level
 *       {@code min-pause} far longer than the test is actually in force, so the savepoint request
 *       below provably lands inside the pacing window;
 *   <li>a client-triggered savepoint requested inside that same window completes, the job reaches
 *       {@link JobStatus#SAVEPOINT_DONE}, and the savepoint record is selectable for {@code
 *       RestoreMode.SAVEPOINT} with an id newer than the last periodic checkpoint;
 *   <li>the persisted savepoint is typed {@link CheckpointType#SAVEPOINT_TYPE} and its stored
 *       completion timestamp stays far inside the min-pause window, i.e. it was not paced at all.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Both gates live in the same "is this
 * checkpoint allowed to run now" block, and the min-pause is an operator-visible storage-protection
 * knob that can legitimately be minutes long. The explicit savepoint path ({@code startSavepoint})
 * does not pass through {@code tryTriggerPendingCheckpoint}. The regression this test guards is a
 * later change that adds the pacing gates to the explicit path, or reroutes explicit savepoints
 * through periodic admission: every {@code seatunnel.sh --savepoint}/{@code stop -s} call would
 * then silently block for the remainder of the pacing window while the client waits in {@code
 * DOING_SAVEPOINT}; no task fails and the savepoint itself is still correct, so nothing but a
 * timing assertion on a savepoint taken inside a deliberately oversized min-pause window catches
 * it. Conversely, if the min-pause stops being applied to periodic checkpoints, the job turns a
 * long pause into a checkpoint storm against its storage.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * CheckpointCoordinatorTest#testCheckpointMinPause} only asserts that a fabricated coordinator
 * reschedules a periodic trigger. {@code SavepointRestoreIT}, {@code CheckpointRestoreWithStopIT}
 * and {@code MultiPipelineSavepointRestoreIT} take savepoints with default pacing, so an inherited
 * wait would be below their timeouts and invisible. {@code CheckpointEnableIT} only toggles whether
 * periodic checkpoints exist. No test combines an oversized {@code min-pause} with a savepoint
 * request.
 *
 * <p>FakeSource is unbounded in STREAMING mode and the Console sink discards the rows, so this test
 * exercises only the engine's checkpoint/savepoint scheduler; no transform, SQL, connector or
 * format behavior is involved.
 */
@Slf4j
public class SavepointCheckpointPacingIT {

    private static final String CONF_FILE =
            "savepoint-checkpoint-pacing/stream_fake_to_console_savepoint_pacing.conf";

    private static final String JOB_NAME = "SavepointCheckpointPacingIT";

    /** The fixture has exactly one FakeSource -> Console pipeline. */
    private static final int PIPELINE_ID = 1;

    /** Mirrors the {@code min-pause} env option in {@link #CONF_FILE}. */
    private static final long JOB_MIN_PAUSE_MILLIS = 120_000L;

    /**
     * How long the test confirms the pacing window after the first periodic checkpoint before
     * requesting the savepoint. It covers more than two {@code checkpoint.interval} periods, so a
     * periodic checkpoint admitted here would prove the window is not in force, while staying far
     * below the min-pause itself.
     */
    private static final long PACING_WINDOW_MILLIS = 3_000L;

    /** Bound for the savepoint request, well below {@link #JOB_MIN_PAUSE_MILLIS}. */
    private static final long SAVEPOINT_TIMEOUT_SECONDS = 20;

    /** Bound for the whole job to reach RUNNING before the first checkpoint can be observed. */
    private static final long STATE_TIMEOUT_SECONDS = 180;

    /** Fixed slice count of the single hybrid node. */
    private static final int SLOT_NUM = 6;

    private static final int HISTORY_LIMIT = 32;

    @Test
    public void testSavepointBypassesCheckpointPacing() throws Exception {
        String clusterName = "SavepointCheckpointPacingIT_" + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig
                    .getHazelcastConfig()
                    .setClusterName(TestUtils.getClusterName(clusterName));
            // The REST endpoint is irrelevant for this contract and would only contend for the
            // fixed port with other test classes.
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
            seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            SeaTunnelServer server = node.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            CheckpointMonitorService checkpointMonitor = server.getCheckpointMonitorService();
            Common.setDeployMode(DeployMode.CLIENT);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            final long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING);

            // ---- Phase 1: the job completes exactly one periodic checkpoint. Its completion
            // starts the job-level min-pause window, so the next periodic checkpoint is far away.
            CheckpointInfo firstPeriodic =
                    awaitCompletedPeriodicCheckpoint(checkpointMonitor, jobId);
            long firstPeriodicCompletedAt = firstPeriodic.getCompletedTimestamp();
            Assertions.assertTrue(
                    firstPeriodicCompletedAt > 0L,
                    "the first periodic checkpoint must carry a completion timestamp: "
                            + firstPeriodic);

            // ---- Phase 2: confirm the min-pause window is really in force before requesting the
            // savepoint. This is a precondition, not the contract under test: if the window were
            // not active, a fast savepoint would prove nothing about the bypass. The periodic side
            // of the pacing itself is covered by CheckpointMinPauseIT.
            confirmRequestLandsInsideMinPauseWindow(job, checkpointMonitor, jobId);

            // ---- Phase 3: an explicit savepoint requested inside the pacing window must not wait
            // for it. The request is run on a worker so a blocking request surfaces as a bounded
            // assertion failure instead of hanging the suite.
            long savepointRequestedAt = System.currentTimeMillis();
            awaitSavepoint(engineClient, jobId);
            long savepointCompletedAt = System.currentTimeMillis();
            awaitJobStatus(job, JobStatus.SAVEPOINT_DONE);

            Assertions.assertTrue(
                    savepointCompletedAt - savepointRequestedAt
                            < TimeUnit.SECONDS.toMillis(SAVEPOINT_TIMEOUT_SECONDS),
                    "the savepoint request must not wait for the min-pause window");
            Assertions.assertTrue(
                    savepointCompletedAt - firstPeriodicCompletedAt < JOB_MIN_PAUSE_MILLIS,
                    String.format(
                            "the savepoint must complete inside the %sms min-pause window started"
                                    + " by periodic checkpoint %s, but it completed %sms later",
                            JOB_MIN_PAUSE_MILLIS,
                            firstPeriodic.getCheckpointId(),
                            savepointCompletedAt - firstPeriodicCompletedAt));

            // The savepoint has to be persisted as a distinct, newer recovery point of the same
            // pipeline, not replace or reuse the periodic checkpoint.
            List<JobPipelineCheckpointData> savepointData =
                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
            Assertions.assertNotNull(
                    savepointData,
                    "the client must be able to read the savepoint of the stopped job");
            List<JobPipelineCheckpointData> pipelineSavepoints =
                    savepointData.stream()
                            .filter(data -> data.getPipelineId() == PIPELINE_ID)
                            .collect(Collectors.toList());
            Assertions.assertEquals(
                    1,
                    pipelineSavepoints.size(),
                    "the stopped job must expose exactly one savepoint for its pipeline: "
                            + savepointData);
            Assertions.assertEquals(
                    CheckpointType.SAVEPOINT_TYPE,
                    pipelineSavepoints.get(0).getCheckpointType(),
                    "the persisted savepoint must be typed as a savepoint: " + savepointData);
            Assertions.assertTrue(
                    pipelineSavepoints.get(0).getCheckpointId() > firstPeriodic.getCheckpointId(),
                    "the savepoint id must be newer than the periodic checkpoint id: "
                            + savepointData);

            // The checkpoint monitor entry is released as soon as the job reaches a terminal
            // status (issue #13992), so the post-terminal evidence comes from the persisted
            // savepoint itself: its readability for RestoreMode.SAVEPOINT is the completed
            // record, and its stored completion timestamp and checkpoint id carry the timing and
            // admission facts the monitor history used to provide.
            JobPipelineCheckpointData savepointCheckpoint = pipelineSavepoints.get(0);
            Assertions.assertTrue(
                    savepointCheckpoint.getCompletedTimestamp() > 0L,
                    "the persisted savepoint must carry a completion timestamp: "
                            + savepointCheckpoint);
            Assertions.assertTrue(
                    savepointCheckpoint.getCompletedTimestamp() - firstPeriodicCompletedAt
                            < JOB_MIN_PAUSE_MILLIS,
                    "the persisted savepoint completion must stay inside the pacing window: "
                            + savepointCheckpoint);

            // The pacing was never lifted: checkpoint ids are allocated one per admission, so the
            // savepoint being the immediate successor of the first periodic checkpoint proves no
            // periodic checkpoint was admitted between them and it did not piggyback on an extra
            // periodic trigger.
            Assertions.assertEquals(
                    firstPeriodic.getCheckpointId() + 1,
                    savepointCheckpoint.getCheckpointId(),
                    "no periodic checkpoint may be admitted inside the min-pause window: "
                            + savepointCheckpoint);
        } finally {
            cancelQuietly(job);
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /**
     * Watches the job for {@link #PACING_WINDOW_MILLIS} and asserts that it stays RUNNING while
     * exactly the first periodic checkpoint exists, i.e. the savepoint request below lands inside a
     * min-pause window that is actually enforced.
     */
    private static void confirmRequestLandsInsideMinPauseWindow(
            ClientJobProxy job, CheckpointMonitorService checkpointMonitor, long jobId)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + PACING_WINDOW_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "the job must stay RUNNING while its next periodic checkpoint is paced");
            Assertions.assertEquals(
                    1,
                    completedCheckpointsOfType(
                                    checkpointMonitor, jobId, CheckpointType.CHECKPOINT_TYPE)
                            .size(),
                    "the fixture must still be inside the min-pause window before the savepoint is"
                            + " requested: "
                            + describeHistory(checkpointMonitor, jobId));
            Thread.sleep(500L);
        }
        Assertions.assertEquals(
                JobStatus.RUNNING,
                job.getJobStatus(),
                "the job must still be RUNNING when the savepoint is requested");
    }

    private static CheckpointInfo awaitCompletedPeriodicCheckpoint(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        return awaitCompletedCheckpointOfType(
                checkpointMonitor, jobId, CheckpointType.CHECKPOINT_TYPE);
    }

    /**
     * Waits until the pipeline's checkpoint history holds a COMPLETED checkpoint of {@code type}
     * and returns the newest such entry.
     */
    private static CheckpointInfo awaitCompletedCheckpointOfType(
            CheckpointMonitorService checkpointMonitor, long jobId, CheckpointType type) {
        CheckpointInfo[] latest = new CheckpointInfo[1];
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<CheckpointInfo> completed =
                                    completedCheckpointsOfType(checkpointMonitor, jobId, type);
                            Assertions.assertFalse(
                                    completed.isEmpty(),
                                    "no COMPLETED "
                                            + type
                                            + " checkpoint for job "
                                            + jobId
                                            + " yet: "
                                            + describeHistory(checkpointMonitor, jobId));
                            latest[0] = completed.get(0);
                        });
        return latest[0];
    }

    /**
     * Returns the COMPLETED history entries of {@code type} for the fixture pipeline, newest first.
     */
    private static List<CheckpointInfo> completedCheckpointsOfType(
            CheckpointMonitorService checkpointMonitor, long jobId, CheckpointType type) {
        return checkpointMonitor
                .getHistory(jobId, PIPELINE_ID, HISTORY_LIMIT, CheckpointStatus.COMPLETED).stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .filter(info -> info.getCheckpointType() == type)
                .collect(Collectors.toList());
    }

    private static String describeHistory(CheckpointMonitorService checkpointMonitor, long jobId) {
        return checkpointMonitor.getHistory(jobId, PIPELINE_ID, HISTORY_LIMIT, null).stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .map(
                        info ->
                                String.format(
                                        "{id=%s,type=%s,status=%s,triggered=%s,completed=%s}",
                                        info.getCheckpointId(),
                                        info.getCheckpointType(),
                                        info.getStatus(),
                                        info.getTriggerTimestamp(),
                                        info.getCompletedTimestamp()))
                .collect(Collectors.joining(", ", "[", "]"));
    }

    /**
     * Requests a stop-with-savepoint from the client and bounds the wait.
     *
     * <p>{@link SeaTunnelClient#savePointJob(long)} joins the job status transition without a
     * test-controlled timeout. Running it on a daemon worker keeps a pacing regression from turning
     * the assertion into an unbounded wait and lets teardown proceed.
     */
    private static void awaitSavepoint(SeaTunnelClient engineClient, long jobId) {
        CompletableFuture<Void> savepoint =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepoint.get(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job "
                            + jobId
                            + " did not complete within "
                            + SAVEPOINT_TIMEOUT_SECONDS
                            + "s; an explicit savepoint must not wait for the min-pause window",
                    e);
        } catch (ExecutionException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job " + jobId + " failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(
                    "Interrupted while waiting for the savepoint of job " + jobId, e);
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected job status for job " + job.getJobId()));
    }

    /**
     * Best-effort cancellation for the failure paths only; a successful run leaves the job in
     * {@link JobStatus#SAVEPOINT_DONE} and returns immediately.
     */
    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        try {
            JobStatus status = job.getJobStatus();
            if (status.isEndState()) {
                return;
            }
            CompletableFuture.runAsync(
                            () -> {
                                try {
                                    job.cancelJob();
                                } catch (Throwable failure) {
                                    log.warn(
                                            "Could not cancel job {} during teardown",
                                            job.getJobId(),
                                            failure);
                                }
                            })
                    .get(30, TimeUnit.SECONDS);
        } catch (Throwable failure) {
            log.warn(
                    "Could not resolve the status of job {} during teardown",
                    job.getJobId(),
                    failure);
        }
    }
}
