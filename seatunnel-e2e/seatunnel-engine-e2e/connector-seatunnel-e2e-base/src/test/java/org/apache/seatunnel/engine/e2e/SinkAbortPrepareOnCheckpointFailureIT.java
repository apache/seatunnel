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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.abortprepare.AbortPrepareProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * End-to-end guard for the Zeta checkpoint failure protocol towards a sink writer: when a barrier's
 * sink preparation fails, the engine must call {@code SinkWriter#abortPrepare()} so a
 * two-phase-commit writer can roll back a payload it already staged, must never publish the failed
 * checkpoint, and must restore the pipeline from the last completed checkpoint without leaving a
 * stale preparation behind.
 *
 * <p><b>Contract under test.</b> {@code SinkFlowLifeCycle#processCheckpointBarrier} prepares the
 * commit information and then snapshots the writer inside one try block. Every exception of that
 * block goes through {@code abortPreparedWriter}, which calls {@code writer.abortPrepare()},
 * attaches a failing abort as a suppressed exception, and clears the prepared commit information
 * when a preparation had succeeded. Two separate guarantees live there, and both are invisible to
 * the job's status:
 *
 * <ol>
 *   <li>a writer that staged side effects before throwing gets exactly one {@code abortPrepare()}
 *       call for that checkpoint, so it can roll the staged payload back;
 *   <li>the aborted preparation is forgotten: the next checkpoint's preparation must not see the
 *       staged payload again (for a real 2pc sink that would mean committing a failed checkpoint's
 *       transaction under the next successful checkpoint id).
 * </ol>
 *
 * <p>The test runs one STREAMING {@code FakeSource -> abort-prepare probe} pipeline with {@code
 * job.retry.times = 3}. The probe writer is a hand-written {@link
 * org.apache.seatunnel.api.sink.SinkWriter}: it stages a payload and then fails its {@code
 * prepareCommit(long)} exactly once, after a completed checkpoint whose row counter is non-zero. It
 * also records, for every preparation, whether a previously staged payload was still outstanding.
 * The test then requires that:
 *
 * <ol>
 *   <li>the writer receives exactly one {@code abortPrepare()} and it carries the id of the
 *       checkpoint whose preparation failed, with the staged payload still present - so the engine
 *       aborted the right preparation instead of skipping the call;
 *   <li>no later preparation observes a stale staged payload (no stale-staging violation), i.e. the
 *       abort really cleared the writer's staging slot before the pipeline continued;
 *   <li>the failed checkpoint id is never completed and never published: the completed checkpoint
 *       history skips that id, and the checkpoints around it are below and above it;
 *   <li>the pipeline is restored in place from the last completed checkpoint ({@code restoreWriter}
 *       called once with a non-negative row counter) and the job stays {@link JobStatus#RUNNING};
 *   <li>a new checkpoint completes above the failed id, and no abort is issued for a successful
 *       checkpoint;
 *   <li>the job still cancels cleanly.
 * </ol>
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The abort call is the only way a
 * writer can roll back the side effects of a failed preparation, because the failed preparation
 * produced no commit info and the committer therefore has nothing to roll back. If the call is
 * dropped, the writer keeps its staged payload and the next checkpoint's preparation can commit it
 * under a different checkpoint id - a duplicate commit that no job status, no checkpoint history
 * and no restore assertion would show, because the job keeps running and its checkpoints keep
 * completing. The prepared-commit bookkeeping has the same property: a stale preparation would be
 * handed to the committer of the next checkpoint.
 *
 * <p><b>Why the existing coverage does not reach it.</b> Every test-tree sink implements {@code
 * abortPrepare()} as an empty method, so no E2E observes whether it is called at all. {@code
 * PeriodicCheckpointSnapshotFailureIT} fails {@code snapshotState()} and asserts the restore point
 * and the published checkpoints of the failure, but not the writer-side abort protocol. {@code
 * SinkCommitFailureRestoreIT} fails the sink commit at the coordinator, which is a different party
 * and produces a commit failure instead of a preparation failure. {@code EmptyCommitInfoSinkIT}
 * covers empty commit info, not a failed preparation. The unit tests around {@code
 * SinkFlowLifeCycle} drive the flow with mocks, where an implementer can keep the abort call green
 * without exercising a real task, a real barrier and a real restore.
 *
 * <p>The FakeSource is unbounded in STREAMING mode and the probe sink drops every row, so this test
 * exercises only the engine's checkpoint failure protocol; no transform, SQL, connector or format
 * behaviour is involved.
 */
@Slf4j
public class SinkAbortPrepareOnCheckpointFailureIT {

    private static final String CONF_FILE =
            "abort-prepare/stream_fake_to_abort_prepare_probe_template.conf";

    private static final String JOB_NAME = "SinkAbortPrepareOnCheckpointFailureIT";

    /** The fixture has a single pipeline, so its id is the first one assigned by the generator. */
    private static final int PIPELINE_ID = 1;

    /** Completed checkpoints required before the failure is injected, so a restore point exists. */
    private static final int CHECKPOINTS_BEFORE_FAILURE = 2;

    /** Completed checkpoints retained by the monitor history with the default window. */
    private static final int HISTORY_QUERY_LIMIT = 100;

    /** Fixed slots of the single hybrid node; one parallelism-1 pipeline fits easily. */
    private static final int SLOT_NUM = 8;

    private static final long STATE_TIMEOUT_SECONDS = 120L;
    private static final long OBSERVE_TIMEOUT_SECONDS = 180L;

    /** Deadline for the synchronous cancel request in cleanup, so teardown cannot hang on it. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testFailedSinkPreparationIsAbortedAndNeverPublished() throws Exception {
        String clusterName = "SinkAbortPrepareOnCheckpointFailureIT_" + System.currentTimeMillis();
        String probeKey = "abort-prepare-" + System.nanoTime();
        Path confFile = Paths.get("/tmp/test_conf", "abort-prepare-" + System.nanoTime() + ".conf");
        Files.createDirectories(confFile.getParent());

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            Map<String, String> values = new HashMap<>();
            values.put("probe_key", probeKey);
            TestUtils.createTestConfigFileFromTemplate(CONF_FILE, values, confFile.toString());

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
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);

            job =
                    engineClient
                            .createExecutionContext(confFile.toString(), jobConfig, seaTunnelConfig)
                            .execute();
            final long jobId = job.getJobId();
            awaitJobStatus(job, JobStatus.RUNNING, STATE_TIMEOUT_SECONDS);

            // ---- Phase 1: a completed checkpoint with a non-zero row counter must exist before
            // the failure. The counter is monotonic, so every later checkpoint is at least this
            // one; arming only after such a checkpoint makes the restore-point assertion below
            // prove that the restored writer continued that counter instead of starting at zero.
            AbortPrepareProbe.Recorder recorder = AbortPrepareProbe.recorder(probeKey);
            Awaitility.await()
                    .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        completedCheckpointCount(checkpointMonitor, jobId)
                                                >= CHECKPOINTS_BEFORE_FAILURE,
                                        "The job must complete "
                                                + CHECKPOINTS_BEFORE_FAILURE
                                                + " checkpoints before the failure is injected,"
                                                + " completed: "
                                                + completedCheckpointCount(
                                                        checkpointMonitor, jobId));
                                Assertions.assertTrue(
                                        recorder.snapshotRows().values().stream()
                                                .anyMatch(rows -> rows > 0L),
                                        "At least one completed checkpoint must carry a non-zero"
                                                + " row counter before the failure is injected,"
                                                + " snapshots: "
                                                + recorder.snapshotRows());
                            });
            long lastCompletedBeforeFailure = latestCompletedId(checkpointMonitor, jobId);

            // ---- Phase 2: fail the next preparation and wait for the writer-side abort.
            recorder.arm();
            Awaitility.await()
                    .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            recorder.aborts().size(),
                                            "The engine must abort the failed sink preparation exactly"
                                                    + " once, recorded aborts: "
                                                    + recorder.aborts()));

            long failedCheckpointId = recorder.failedCheckpointId();
            Assertions.assertTrue(
                    failedCheckpointId > lastCompletedBeforeFailure,
                    "The injected preparation failure must belong to a checkpoint above the last"
                            + " completed one "
                            + lastCompletedBeforeFailure
                            + ", but failed checkpoint was "
                            + failedCheckpointId);
            AbortPrepareProbe.AbortEvent abort = recorder.aborts().get(0);
            Assertions.assertEquals(
                    failedCheckpointId,
                    abort.getCheckpointId(),
                    "The abort must belong to the checkpoint whose preparation failed, aborts: "
                            + recorder.aborts());
            Assertions.assertTrue(
                    abort.isStagedPayloadPresent(),
                    "The abort must arrive while the writer's staged payload is still outstanding,"
                            + " otherwise the engine aborted a preparation that had nothing to roll"
                            + " back and the real staging path is not covered: "
                            + recorder.aborts());
            Assertions.assertFalse(
                    recorder.preparedCheckpointIds().isEmpty(),
                    "The probe writer must have prepared at least the failed checkpoint");
            Assertions.assertTrue(
                    recorder.preparedCheckpointIds().contains(failedCheckpointId),
                    "The failed checkpoint must be a checkpoint the writer really prepared: "
                            + recorder.preparedCheckpointIds());

            // ---- Phase 3: the pipeline must restore in place and keep checkpointing, and the
            // failed checkpoint must never be completed or published.
            Awaitility.await()
                    .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100L, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            latestCompletedId(checkpointMonitor, jobId)
                                                    > failedCheckpointId,
                                            "A checkpoint above the failed id "
                                                    + failedCheckpointId
                                                    + " must complete after the restore, latest"
                                                    + " completed: "
                                                    + latestCompletedId(checkpointMonitor, jobId)));
            Assertions.assertEquals(
                    1,
                    recorder.restores(),
                    "The pipeline must be restored in place exactly once after the preparation"
                            + " failure, restoreWriter calls: "
                            + recorder.restores());
            Assertions.assertFalse(
                    recorder.snapshotRows().containsKey(failedCheckpointId),
                    "The writer must not snapshot a checkpoint whose preparation failed, snapshot"
                            + " history: "
                            + recorder.snapshotRows());
            Assertions.assertEquals(
                    0,
                    recorder.staleStagingViolations(),
                    "A later checkpoint preparation saw the staged payload of the aborted"
                            + " preparation, so the engine did not let the writer roll it back");
            Assertions.assertEquals(
                    1,
                    recorder.aborts().size(),
                    "A successful checkpoint must not trigger abortPrepare, aborts: "
                            + recorder.aborts());
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "The job must stay RUNNING after the failed preparation was aborted");

            // The restore point must be the last checkpoint that completed below the failed id:
            // the probe recorded the row counter of every snapshot under its checkpoint id, and
            // the restored writer must continue exactly that counter, not another checkpoint's.
            long restorePointId = -1L;
            for (CheckpointHistoryEntry entry :
                    checkpointMonitor.getHistory(
                            jobId, PIPELINE_ID, HISTORY_QUERY_LIMIT, CheckpointStatus.COMPLETED)) {
                long entryId = entry.getCheckpointInfo().getCheckpointId();
                if (entryId < failedCheckpointId) {
                    restorePointId = Math.max(restorePointId, entryId);
                }
            }
            Assertions.assertTrue(
                    restorePointId > 0L,
                    "The run must keep a completed checkpoint below the failed id "
                            + failedCheckpointId
                            + " as its restore point");
            Assertions.assertTrue(
                    recorder.snapshotRows().containsKey(restorePointId),
                    "The probe must have snapshotted the restore point "
                            + restorePointId
                            + ", snapshot history: "
                            + recorder.snapshotRows());
            Assertions.assertTrue(
                    recorder.snapshotRows().get(restorePointId) > 0L,
                    "The restore point of this run must carry a non-zero row counter, snapshots: "
                            + recorder.snapshotRows());
            Assertions.assertEquals(
                    recorder.snapshotRows().get(restorePointId).longValue(),
                    recorder.restoredRows(),
                    "The restored writer must continue the row counter of checkpoint "
                            + restorePointId
                            + " ("
                            + recorder.snapshotRows().get(restorePointId)
                            + "), restored: "
                            + recorder.restoredRows());

            List<CheckpointHistoryEntry> completed =
                    checkpointMonitor.getHistory(
                            jobId, PIPELINE_ID, HISTORY_QUERY_LIMIT, CheckpointStatus.COMPLETED);
            Assertions.assertFalse(
                    completed.isEmpty(), "The completed checkpoint history must not be empty");
            Assertions.assertTrue(
                    completed.stream()
                            .noneMatch(
                                    entry ->
                                            entry.getCheckpointInfo().getCheckpointId()
                                                    == failedCheckpointId),
                    "The checkpoint whose preparation failed must never be completed, completed"
                            + " history: "
                            + describe(completed));
            Assertions.assertTrue(
                    completed.stream()
                            .anyMatch(
                                    entry ->
                                            entry.getCheckpointInfo().getCheckpointId()
                                                    < failedCheckpointId),
                    "The history must still contain the restore point below the failed id: "
                            + describe(completed));

            cancelJobBounded(job);
            awaitJobStatus(job, JobStatus.CANCELED, STATE_TIMEOUT_SECONDS);
        } finally {
            // Each cleanup step is independently owned and best effort: a hanging cancel request
            // or a failing client close must not skip the member shutdown below.
            cancelQuietly(job);
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } catch (Throwable closeFailure) {
                log.warn("Could not close the engine client during teardown", closeFailure);
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } finally {
                    Files.deleteIfExists(confFile);
                    AbortPrepareProbe.remove(probeKey);
                }
            }
        }
    }

    private static long completedCheckpointCount(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        PipelineCheckpointOverview pipeline = pipelineOverview(checkpointMonitor, jobId);
        return pipeline == null ? 0L : pipeline.getCounts().getCompleted();
    }

    private static long latestCompletedId(CheckpointMonitorService checkpointMonitor, long jobId) {
        PipelineCheckpointOverview pipeline = pipelineOverview(checkpointMonitor, jobId);
        return pipeline == null || pipeline.getLatestCompleted() == null
                ? -1L
                : pipeline.getLatestCompleted().getCheckpointId();
    }

    private static PipelineCheckpointOverview pipelineOverview(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        // The monitor creates the overview of a pipeline with its first checkpoint, so an absent
        // overview right after the job reached RUNNING is expected.
        return checkpointMonitor
                .getOverview(jobId)
                .map(overview -> overview.getPipelines().get(PIPELINE_ID))
                .orElse(null);
    }

    private static String describe(List<CheckpointHistoryEntry> history) {
        StringBuilder description = new StringBuilder("[");
        for (CheckpointHistoryEntry entry : history) {
            description
                    .append(entry.getCheckpointInfo().getCheckpointId())
                    .append('/')
                    .append(entry.getCheckpointInfo().getStatus())
                    .append(' ');
        }
        return description.append(']').toString();
    }

    private static void awaitJobStatus(
            ClientJobProxy job, JobStatus expected, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(200L, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus actual = job.getJobStatus();
                            Assertions.assertEquals(
                                    expected,
                                    actual,
                                    "job status must reach " + expected + " but was " + actual);
                        });
    }

    /**
     * Cancels the job on a test-owned daemon executor and waits at most {@link
     * #CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins the cluster response without a client-side
     * deadline. Running it here keeps a stuck request from blocking the assertion path that
     * follows; the daemon thread is abandoned after the bounded wait.
     */
    private static void cancelJobBounded(ClientJobProxy job) throws Exception {
        ExecutorService canceller =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "abort-prepare-main-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            canceller
                    .submit(
                            () -> {
                                job.cancelJob();
                                return null;
                            })
                    .get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            canceller.shutdownNow();
        }
    }

    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        // cancelJob() joins a cluster future without a client-side deadline, so the request is
        // observed on a test-owned daemon thread with a bounded wait instead of blocking teardown.
        ExecutorService canceller =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "abort-prepare-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> cancellation = canceller.submit(job::cancelJob);
            try {
                cancellation.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                cancellation.cancel(true);
                log.warn(
                        "The cancel request of the test job did not return within {} s, continuing"
                                + " with the remaining cleanup",
                        CANCEL_TIMEOUT_SECONDS);
            } catch (ExecutionException failure) {
                log.warn(
                        "Ignore failure while cancelling the test job during cleanup",
                        failure.getCause());
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while cancelling the test job during cleanup", interrupted);
        } finally {
            canceller.shutdownNow();
        }
    }
}
