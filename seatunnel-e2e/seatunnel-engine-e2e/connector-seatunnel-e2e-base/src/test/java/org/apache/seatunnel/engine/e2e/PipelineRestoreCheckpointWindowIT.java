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
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.restorewindow.RestoreWindowGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * E2E guard for the checkpoint scheduling window of a pipeline restore: while a task group is
 * putting itself back together, the checkpoint coordinator must not schedule a periodic checkpoint,
 * and the first checkpoint after the restore must continue the checkpoint-id sequence and carry the
 * state that was restored.
 *
 * <p><b>Why this boundary has real regression risk.</b> A mid-run pipeline restore reuses the job
 * and its checkpoint bookkeeping but re-creates the task group: the failure path shuts the
 * coordinator's scheduler down, {@code restoreCoordinator} recreates it through the RESET cleanup
 * and leaves the coordinator marked "not all tasks ready", and the next periodic trigger is only
 * armed from {@code allTaskReady()} once every restored task has reported {@code READY_START}. Two
 * independent pieces must agree for the window to be safe:
 *
 * <ol>
 *   <li>no periodic trigger may create a checkpoint while the restored task group is still being
 *       re-created. A trigger that slips in allocates a checkpoint id and injects a barrier into
 *       task groups that cannot acknowledge it yet, so the id is permanently consumed; the
 *       checkpoint then expires at {@code checkpoint.timeout} and fails the freshly restored
 *       coordinator, which burns a {@code job.retry.times} attempt and can end a job whose restored
 *       task group is perfectly healthy;
 *   <li>the restored task group must apply the writer state assigned by the checkpoint plan before
 *       the next snapshot, otherwise the first post-restore checkpoint silently drops the state of
 *       everything that was written before the failure.
 * </ol>
 *
 * <p>If (1) regresses, the job still reports RUNNING while the checkpoint id sequence gains a gap
 * and the restored coordinator is failed by an expiry; if (2) regresses the job stays RUNNING and
 * checkpoints keep completing, so neither the job status nor the completed-checkpoint counter
 * exposes the data-loss window; only comparing the restored state with the durable state catches
 * it.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code CheckpointSingleFlightIT} holds a
 * checkpoint in flight with all tasks ready, so its trigger sees a live task group; {@code
 * CheckpointExpiryPipelineScopeIT} lets a checkpoint expire and restores a pipeline, but its
 * assertions start after the restore and it does not observe a trigger period inside the restore;
 * {@code SavepointPreconditionRecoveryIT} only rejects a savepoint before tasks are ready on a
 * fresh job; {@code CheckpointRestoreWithStopIT}/{@code SavepointRestoreIT} restore a stopped job
 * where no checkpoint timer is armed across the restore. No test holds a task group inside its
 * restore for longer than a trigger period and checks both the trigger count and the recovered
 * state.
 *
 * <p>The fixture is one streaming {@code FakeSource -> RestoreWindowTest} pipeline with a
 * checkpoint interval of 5 s. The sink injects one row failure after a completed checkpoint, parks
 * the restored writer inside {@code restoreWriter}, and records its writer state. The test samples
 * the checkpoint monitor for a full trigger period while the writer is parked, then releases it.
 */
public class PipelineRestoreCheckpointWindowIT {

    private static final String HOLD_KEY = "pipeline-restore-checkpoint-window";
    private static final long CHECKPOINT_INTERVAL_MS = 5000L;
    private static final long RESTORE_SAMPLE_MS = 6000L;

    @Test
    public void testCheckpointWindowIsQuietWhileThePipelineRestores() throws Exception {
        RestoreWindowGate.reset(HOLD_KEY);
        RestoreWindowGate.Window gate = RestoreWindowGate.window(HOLD_KEY);

        String clusterName = TestUtils.getClusterName("PipelineRestoreCheckpointWindowIT");
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setCheckpointInterval(CHECKPOINT_INTERVAL_MS);
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setCheckpointTimeout(TimeUnit.SECONDS.toMillis(60));

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            CheckpointMonitorService monitor = checkpointMonitor(node);

            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("PipelineRestoreCheckpointWindowIT");

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment executionEnvironment =
                    engineClient.createExecutionContext(
                            TestUtils.getResource(
                                    "restore-window/stream_fake_to_restore_window_sink.conf"),
                            jobConfig,
                            seaTunnelConfig);
            ClientJobProxy clientJobProxy = executionEnvironment.execute();
            long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            // Let the regular checkpoint chain prove it is live, then pick a boundary with no
            // checkpoint in flight so the injected failure cannot race an already-created one.
            PipelineCheckpointOverview pipeline =
                    awaitCleanCheckpointBoundary(monitor, jobId, gate, 2L);
            long boundaryCheckpointId = pipeline.getLatestCompleted().getCheckpointId();
            long triggeredAtBoundary = pipeline.getCounts().getTriggered();
            String durableState = gate.snapshotState(boundaryCheckpointId);
            Assertions.assertNotNull(
                    durableState,
                    "the boundary checkpoint must have produced a writer state, checkpoints="
                            + gate.snapshotStates());

            boolean restoreEntered = false;
            long restoreDeadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            while (!restoreEntered && System.currentTimeMillis() < restoreDeadline) {
                restoreEntered = gate.awaitRestoreEntered(200, TimeUnit.MILLISECONDS);
            }
            Assertions.assertTrue(
                    restoreEntered,
                    "the injected failure must fail the pipeline and start its restore: "
                            + "status="
                            + clientJobProxy.getJobStatus()
                            + ", writers="
                            + gate.writerCreations()
                            + ", rows="
                            + gate.rowsWritten()
                            + ", failures="
                            + gate.injectedFailures()
                            + ", restores="
                            + gate.restoreCalls()
                            + ", counts="
                            + pipeline(monitor, jobId).getCounts());
            Assertions.assertEquals(
                    1, gate.injectedFailures(), "exactly one row failure may be injected");

            // Hold the restored task group across a full trigger period. Any periodic trigger
            // that slipped into the restore window would allocate a checkpoint id here, which the
            // trigger counter and the post-restore id-continuity assertion below would expose.
            long sampleDeadline = System.currentTimeMillis() + RESTORE_SAMPLE_MS;
            while (System.currentTimeMillis() < sampleDeadline) {
                PipelineCheckpointOverview current = pipeline(monitor, jobId);
                Assertions.assertNotNull(current, "the checkpoint overview must exist");
                Assertions.assertEquals(
                        JobStatus.RUNNING,
                        clientJobProxy.getJobStatus(),
                        "a skipped periodic trigger must not fail the restoring job");
                Assertions.assertEquals(
                        triggeredAtBoundary,
                        current.getCounts().getTriggered(),
                        "a periodic checkpoint was triggered while the pipeline was restoring; "
                                + "checkpoint ids: "
                                + checkpointIds(current));
                Assertions.assertTrue(
                        current.getInProgress().isEmpty(),
                        "a checkpoint was left in progress while the pipeline was restoring: "
                                + current.getInProgress());
                Assertions.assertTrue(
                        checkpointIds(current).stream().noneMatch(id -> id > boundaryCheckpointId),
                        "a checkpoint newer than the boundary checkpoint appeared while the "
                                + "pipeline was restoring: "
                                + checkpointIds(current));
                Thread.sleep(50L);
            }

            Assertions.assertEquals(
                    durableState,
                    gate.restoredState(),
                    "the restored writer must receive the state of the last completed checkpoint");

            gate.releaseRestore();

            CheckpointInfo next =
                    awaitFirstCheckpointAfter(monitor, jobId, boundaryCheckpointId, 60);
            Assertions.assertEquals(
                    boundaryCheckpointId + 1,
                    next.getCheckpointId(),
                    "the restore must neither consume nor skip a checkpoint id, history="
                            + checkpointIds(pipeline(monitor, jobId)));
            PipelineCheckpointOverview afterRestore = pipeline(monitor, jobId);
            Assertions.assertEquals(
                    triggeredAtBoundary + 1,
                    afterRestore.getCounts().getTriggered(),
                    "exactly one checkpoint may be created after the restore");
            Assertions.assertEquals(
                    0,
                    afterRestore.getCounts().getFailed(),
                    "no checkpoint may fail across the restore");
            Assertions.assertEquals(
                    1,
                    afterRestore.getCounts().getRestored(),
                    "the pipeline must have restored exactly once");

            long restoredRows = parseRows(durableState);
            long rowsAtNextCheckpoint = parseRows(gate.snapshotState(next.getCheckpointId()));
            Assertions.assertTrue(
                    rowsAtNextCheckpoint > restoredRows,
                    "the first checkpoint after the restore must include the restored rows and "
                            + "the rows written after the restore, restored="
                            + durableState
                            + ", next="
                            + gate.snapshotState(next.getCheckpointId()));

            CompletableFuture<JobStatus> completion =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);
            clientJobProxy.cancelJob();
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(completion.isDone());
                                Assertions.assertEquals(JobStatus.CANCELED, completion.get());
                            });
        } finally {
            gate.disarmWriteFailure();
            gate.releaseRestore();
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /**
     * Waits for a completed checkpoint with id at least {@code minimumId} and no checkpoint in
     * flight, arms the injected failure inside that clean boundary, and re-checks the boundary once
     * more so an unlucky trigger cannot race the arming.
     */
    private static PipelineCheckpointOverview awaitCleanCheckpointBoundary(
            CheckpointMonitorService monitor,
            long jobId,
            RestoreWindowGate.Window gate,
            long minimumId)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        while (System.currentTimeMillis() < deadline) {
            PipelineCheckpointOverview current = pipeline(monitor, jobId);
            if (current != null
                    && current.getInProgress().isEmpty()
                    && current.getLatestCompleted() != null
                    && current.getLatestCompleted().getCheckpointId() >= minimumId) {
                long boundaryId = current.getLatestCompleted().getCheckpointId();
                if (gate.snapshotState(boundaryId) == null) {
                    // The overview is updated slightly before the task-side snapshot is recorded.
                    Thread.sleep(20L);
                    continue;
                }
                gate.armNextWriteFailure();
                PipelineCheckpointOverview recheck = pipeline(monitor, jobId);
                if (recheck != null
                        && recheck.getInProgress().isEmpty()
                        && recheck.getLatestCompleted().getCheckpointId() == boundaryId) {
                    return current;
                }
                gate.disarmWriteFailure();
            }
            Thread.sleep(50L);
        }
        throw new AssertionError(
                "no clean completed checkpoint boundary appeared within 60s, overview="
                        + pipeline(monitor, jobId));
    }

    /** Waits for the first checkpoint that completes after the given boundary. */
    private static CheckpointInfo awaitFirstCheckpointAfter(
            CheckpointMonitorService monitor, long jobId, long boundaryId, long timeoutSeconds) {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(timeoutSeconds);
        while (System.currentTimeMillis() < deadline) {
            PipelineCheckpointOverview current = pipeline(monitor, jobId);
            if (current != null && current.getLatestCompleted() != null) {
                CheckpointInfo latest = current.getLatestCompleted();
                if (latest.getCheckpointId() > boundaryId) {
                    return latest;
                }
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(
                        "interrupted while waiting for the post-restore checkpoint", e);
            }
        }
        throw new AssertionError(
                "no checkpoint completed within "
                        + timeoutSeconds
                        + "s after the pipeline restore, overview="
                        + pipeline(monitor, jobId));
    }

    private static PipelineCheckpointOverview pipeline(
            CheckpointMonitorService monitor, long jobId) {
        CheckpointOverview overview = monitor.getOverview(jobId).orElse(null);
        if (overview == null || overview.getPipelines().isEmpty()) {
            return null;
        }
        return overview.getPipelines().values().iterator().next();
    }

    private static List<Long> checkpointIds(PipelineCheckpointOverview pipeline) {
        if (pipeline == null) {
            return Collections.emptyList();
        }
        return pipeline.getHistory().stream()
                .map(entry -> entry.getCheckpointInfo().getCheckpointId())
                .collect(Collectors.toList());
    }

    private static long parseRows(String state) {
        if (state == null) {
            return -1L;
        }
        return Long.parseLong(state.substring("rows=".length()));
    }

    private static CheckpointMonitorService checkpointMonitor(HazelcastInstanceImpl node) {
        NodeEngine nodeEngine = node.node.getNodeEngine();
        SeaTunnelServer server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCheckpointMonitorService();
    }
}
