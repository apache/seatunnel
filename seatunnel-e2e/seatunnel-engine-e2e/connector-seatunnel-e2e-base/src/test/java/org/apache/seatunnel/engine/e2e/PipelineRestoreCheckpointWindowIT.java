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
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.restorewindow.RestoreWindowGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
 * the restored writer inside {@code restoreWriter}, and records its writer state. Once the restore
 * is acknowledged the test captures the checkpoint the restore continued from, the cumulative
 * trigger/failure baselines, the checkpoint-id cursor and the history identities already recorded
 * at that boundary, samples the checkpoint monitor for a full trigger period while the writer is
 * parked, then releases it and requires the next checkpoint to continue from that cursor.
 *
 * <p>The post-release phase is delimited by the captured cursor rather than by the last completed
 * checkpoint id: a periodic checkpoint allocated just before the injected failure is aborted by the
 * pipeline failure, so it burns an id below the cursor and may leave a terminal failed history
 * entry that belongs to the healthy pre-restore engine, not to the restore window.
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

        ExecutorService cancellation = cancellationExecutor();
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

            // Arm exactly one row failure once a completed checkpoint has recorded its writer
            // state, so the restore that follows continues from real writer state. The checkpoint
            // observed here is deliberately not used as the assertion baseline: a periodic
            // checkpoint may legitimately start or complete before the worker consumes the
            // failure, and the baseline is captured after the restore is acknowledged instead.
            armFailureAfterCompletedCheckpoint(monitor, jobId, gate, 2L);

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

            // The restore is now acknowledged: the restored writer is parked inside restoreWriter,
            // so no checkpoint can complete until the test releases it, and the coordinator has
            // already reset its in-progress metadata. This is the only stable place to capture the
            // checkpoint the restore actually continued from, together with the counters and the
            // checkpoint-id cursor of that boundary.
            Map.Entry<Integer, PipelineCheckpointOverview> heldPipeline =
                    singlePipeline(monitor, jobId);
            Assertions.assertNotNull(heldPipeline, "the checkpoint overview must exist");
            PipelineCheckpointOverview held = heldPipeline.getValue();
            Assertions.assertNotNull(
                    held.getLatestCompleted(),
                    "a pipeline restore can only continue from a completed checkpoint, overview="
                            + held);
            Assertions.assertTrue(
                    held.getInProgress().isEmpty(),
                    "the restore must have reset the in-progress checkpoint metadata: "
                            + held.getInProgress());

            long restoreBaselineId = held.getLatestCompleted().getCheckpointId();
            long triggeredAtHold = held.getCounts().getTriggered();
            long failedAtHold = held.getCounts().getFailed();
            // Snapshot the history identities recorded at the acknowledged restore entry. A
            // periodic checkpoint allocated just before the armed row failure is aborted by the
            // pipeline failure and may leave a FAILED entry above the baseline; that entry belongs
            // to the pre-restore engine, so the hold phase requires "no new event" rather than "no
            // id above the baseline".
            Map<Long, CheckpointStatus> heldHistory = checkpointEventStatuses(held);
            // The id cursor is the actual next allocation. It also covers a checkpoint that was
            // triggered and then aborted before this window: the abort consumes an id, and the
            // aborted checkpoint may be recorded as a terminal (non-completed) history entry below
            // this cursor. The post-release phase therefore starts at the cursor, not at the last
            // completed id.
            long nextCheckpointId = checkpointIdCursor(node, jobId, heldPipeline.getKey());
            Assertions.assertTrue(
                    heldHistory.keySet().stream().allMatch(id -> id < nextCheckpointId),
                    "every recorded event must come from an id already allocated from the "
                            + "checkpoint-id cursor, cursor="
                            + nextCheckpointId
                            + ", history="
                            + heldHistory);
            Assertions.assertTrue(
                    heldHistory.entrySet().stream()
                            .filter(entry -> entry.getKey() > restoreBaselineId)
                            .allMatch(entry -> CheckpointStatus.COMPLETED != entry.getValue()),
                    "only an aborted checkpoint may appear above the restore baseline at restore "
                            + "entry, baseline="
                            + restoreBaselineId
                            + ", history="
                            + heldHistory);

            String durableState = gate.snapshotState(restoreBaselineId);
            Assertions.assertNotNull(
                    durableState,
                    "the restore baseline checkpoint must have produced a writer state, checkpoints="
                            + gate.snapshotStates());
            Assertions.assertEquals(
                    durableState,
                    gate.restoredState(),
                    "the restored writer must receive the state of the last completed checkpoint");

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
                        triggeredAtHold,
                        current.getCounts().getTriggered(),
                        "a periodic checkpoint was triggered while the pipeline was restoring; "
                                + "checkpoint ids: "
                                + checkpointIds(current));
                Assertions.assertEquals(
                        failedAtHold,
                        current.getCounts().getFailed(),
                        "a checkpoint failed while the pipeline was restoring: " + current);
                Assertions.assertTrue(
                        current.getInProgress().isEmpty(),
                        "a checkpoint was left in progress while the pipeline was restoring: "
                                + current.getInProgress());
                List<Long> currentHistoryIds = checkpointIds(current);
                List<Long> appearedDuringHold =
                        currentHistoryIds.stream()
                                .filter(id -> !heldHistory.containsKey(id))
                                .collect(Collectors.toList());
                Assertions.assertTrue(
                        appearedDuringHold.isEmpty(),
                        "a new checkpoint event appeared while the pipeline was restoring: "
                                + "appeared="
                                + appearedDuringHold
                                + ", held="
                                + heldHistory.keySet()
                                + ", history="
                                + currentHistoryIds);
                Thread.sleep(50L);
            }

            gate.releaseRestore();

            // Observe the first checkpoint event at or after the captured cursor, together with the
            // counts of that same observation, so neither a later legitimate checkpoint nor an
            // aborted pre-restore checkpoint above the baseline can be mistaken for the first
            // post-restore one.
            PipelineCheckpointOverview afterRestore =
                    awaitCheckpointEventFrom(monitor, jobId, nextCheckpointId, 60);
            List<CheckpointInfo> postRestore = checkpointEventsFrom(afterRestore, nextCheckpointId);
            Assertions.assertFalse(
                    postRestore.isEmpty(),
                    "the restored pipeline must complete another checkpoint, overview="
                            + afterRestore);
            CheckpointInfo firstAfterRestore = postRestore.get(0);
            Assertions.assertEquals(
                    nextCheckpointId,
                    firstAfterRestore.getCheckpointId(),
                    "the restore must neither consume nor skip a checkpoint id, history="
                            + checkpointIds(afterRestore));
            Assertions.assertTrue(
                    postRestore.stream()
                            .allMatch(info -> CheckpointStatus.COMPLETED == info.getStatus()),
                    "no checkpoint may fail across the restore, history=" + postRestore);
            Assertions.assertEquals(
                    failedAtHold,
                    afterRestore.getCounts().getFailed(),
                    "no checkpoint may fail across the restore, counts="
                            + afterRestore.getCounts());
            Assertions.assertEquals(
                    1,
                    afterRestore.getCounts().getRestored(),
                    "the pipeline must have restored exactly once");

            long restoredRows = parseRows(durableState);
            String nextState = gate.snapshotState(firstAfterRestore.getCheckpointId());
            Assertions.assertNotNull(
                    nextState,
                    "the first checkpoint after the restore must have produced a writer state, "
                            + "checkpoints="
                            + gate.snapshotStates());
            Assertions.assertTrue(
                    parseRows(nextState) > restoredRows,
                    "the first checkpoint after the restore must include the restored rows and "
                            + "the rows written after the restore, restored="
                            + durableState
                            + ", next="
                            + nextState);

            Future<JobStatus> completion = cancellation.submit(clientJobProxy::waitForJobComplete);
            Future<?> cancelRequest = cancellation.submit(clientJobProxy::cancelJob);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        completion.isDone(),
                                        "the job must finish after cancelJob, status="
                                                + clientJobProxy.getJobStatus());
                                Assertions.assertEquals(JobStatus.CANCELED, completion.get());
                            });
            // Surface a failed cancellation request instead of leaving it unobserved.
            cancelRequest.get(30, TimeUnit.SECONDS);
        } finally {
            cancellation.shutdownNow();
            gate.disarmWriteFailure();
            gate.releaseRestore();
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } finally {
                    // Do not retain the owned gate state beyond this test.
                    RestoreWindowGate.reset(HOLD_KEY);
                }
            }
        }
    }

    /**
     * A failed checkpoint restore must not redeploy a pipeline; a cancellation requested while the
     * restore read is in flight must determine the terminal job and pipeline states.
     */
    @ParameterizedTest
    @EnumSource(
            value = JobStatus.class,
            names = {"FAILED", "CANCELED"})
    public void testRestorePreparationFailureDoesNotRedeployPipeline(JobStatus expectedStatus)
            throws Exception {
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
        CheckpointCoordinator coordinator = null;
        IMap<Object, Object> originalState = null;
        CountDownLatch restoreReadEntered = new CountDownLatch(1);
        CountDownLatch releaseRestoreRead = new CountDownLatch(1);
        ExecutorService cancellation = Executors.newSingleThreadExecutor();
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
            awaitCompletedCheckpoint(monitor, jobId, 2L);

            JobMaster jobMaster = liveJobMaster(node, jobId);
            SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
            coordinator =
                    jobMaster
                            .getCheckpointManager()
                            .getCheckpointCoordinator(subPlan.getPipelineId());
            Assertions.assertNotNull(coordinator, "the checkpoint coordinator must exist");
            @SuppressWarnings("unchecked")
            IMap<Object, Object> currentState =
                    (IMap<Object, Object>)
                            ReflectionUtils.getField(coordinator, "runningJobStateIMap")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "runningJobStateIMap field not found"));
            originalState = currentState;
            @SuppressWarnings("unchecked")
            IMap<Object, Object> spiedState = Mockito.spy(currentState);
            String readyToCloseKey = coordinator.getReadyToCloseImapKey();
            AtomicBoolean injected = new AtomicBoolean(false);
            Mockito.doAnswer(
                            invocation -> {
                                if (injected.compareAndSet(false, true)) {
                                    if (expectedStatus == JobStatus.CANCELED) {
                                        restoreReadEntered.countDown();
                                        Assertions.assertTrue(
                                                releaseRestoreRead.await(30, TimeUnit.SECONDS),
                                                "the test did not release the restore read");
                                    }
                                    throw new IllegalStateException(
                                            "injected ready-to-close IMap read failure");
                                }
                                return invocation.callRealMethod();
                            })
                    .when(spiedState)
                    .get(readyToCloseKey);
            ReflectionUtils.setField(coordinator, "runningJobStateIMap", spiedState);

            int writersBeforeFailure = gate.writerCreations();
            gate.armNextWriteFailure();
            Future<?> cancelRequest = null;
            if (expectedStatus == JobStatus.CANCELED) {
                Assertions.assertTrue(
                        restoreReadEntered.await(15, TimeUnit.SECONDS),
                        "restore did not reach the ready-to-close read");
                cancelRequest = cancellation.submit(clientJobProxy::cancelJob);
                Awaitility.await()
                        .atMost(10, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        Boolean.TRUE.equals(
                                                ReflectionUtils.getField(subPlan, "cancelRequested")
                                                        .orElseThrow()));
                releaseRestoreRead.countDown();
            }

            long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
            boolean leftRunning = false;
            JobStatus lastStatus = clientJobProxy.getJobStatus();
            while (System.currentTimeMillis() < deadline && !lastStatus.isEndState()) {
                lastStatus = clientJobProxy.getJobStatus();
                if (lastStatus != JobStatus.RUNNING) {
                    leftRunning = true;
                }
                if (leftRunning && lastStatus == JobStatus.RUNNING) {
                    Assertions.fail(
                            "the pipeline returned to RUNNING after restore preparation failed, "
                                    + "injected="
                                    + injected.get()
                                    + ", restoreCalls="
                                    + gate.restoreCalls()
                                    + ", checkpoints="
                                    + pipeline(monitor, jobId));
                }
                Thread.sleep(50L);
            }

            Assertions.assertTrue(
                    injected.get(),
                    "the restore-preparation IMap read failure was not consumed, status="
                            + lastStatus
                            + ", restoreCalls="
                            + gate.restoreCalls());
            Assertions.assertEquals(expectedStatus, clientJobProxy.getJobStatus());
            Assertions.assertEquals(
                    expectedStatus == JobStatus.CANCELED
                            ? PipelineStatus.CANCELED
                            : PipelineStatus.FAILED,
                    subPlan.getPipelineState());
            if (cancelRequest != null) {
                cancelRequest.get(5, TimeUnit.SECONDS);
            }
            Assertions.assertEquals(0, gate.restoreCalls());
            Assertions.assertEquals(
                    writersBeforeFailure,
                    gate.writerCreations(),
                    "a failed restore preparation must not deploy a new writer");
            Assertions.assertTrue(
                    coordinator.waitCheckpointCoordinatorComplete().isDone(),
                    "the coordinator future must complete on restore preparation failure");
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .get(5, TimeUnit.SECONDS)
                            .getCheckpointCoordinatorStatus());
        } finally {
            releaseRestoreRead.countDown();
            cancellation.shutdownNow();
            if (coordinator != null && originalState != null) {
                ReflectionUtils.setField(coordinator, "runningJobStateIMap", originalState);
            }
            gate.disarmWriteFailure();
            gate.releaseRestore();
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (node != null) {
                        node.shutdown();
                    }
                } finally {
                    RestoreWindowGate.reset(HOLD_KEY);
                }
            }
        }
    }

    private static void awaitCompletedCheckpoint(
            CheckpointMonitorService monitor, long jobId, long minimumId)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        while (System.currentTimeMillis() < deadline) {
            PipelineCheckpointOverview current = pipeline(monitor, jobId);
            if (current != null
                    && current.getLatestCompleted() != null
                    && current.getLatestCompleted().getCheckpointId() >= minimumId) {
                return;
            }
            Thread.sleep(20L);
        }
        throw new AssertionError(
                "no completed checkpoint appeared within 60s, overview="
                        + pipeline(monitor, jobId));
    }

    private static JobMaster liveJobMaster(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster, "the job master must exist while the job is running");
        return jobMaster;
    }

    /**
     * Arms the single injected row failure once a completed checkpoint has recorded its writer
     * state, so the restore that follows continues from real writer state.
     *
     * <p>Arming happens exactly once and this method does not retry: the restore-entry latch is
     * one-shot, so re-arming after the armed failure was consumed would inject a second failure
     * into the already restored pipeline instead of resetting the boundary.
     */
    private static void armFailureAfterCompletedCheckpoint(
            CheckpointMonitorService monitor,
            long jobId,
            RestoreWindowGate.Window gate,
            long minimumId)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(60);
        while (System.currentTimeMillis() < deadline) {
            PipelineCheckpointOverview current = pipeline(monitor, jobId);
            if (current != null
                    && current.getLatestCompleted() != null
                    && current.getLatestCompleted().getCheckpointId() >= minimumId) {
                long completedId = current.getLatestCompleted().getCheckpointId();
                if (gate.snapshotState(completedId) != null) {
                    gate.armNextWriteFailure();
                    return;
                }
            }
            // The writer records its state before it acknowledges the snapshot and the completed
            // checkpoint is only published after every task acknowledged, so the state of a
            // completed id is already recorded here; this check only guards that ordering.
            Thread.sleep(20L);
        }
        throw new AssertionError(
                "no completed checkpoint with a recorded writer state appeared within 60s, overview="
                        + pipeline(monitor, jobId));
    }

    /**
     * Waits until the checkpoint monitor records an event at or after the given cursor and returns
     * the overview of that same observation, so its counts belong to the phase whose first
     * post-cursor event was observed.
     */
    private static PipelineCheckpointOverview awaitCheckpointEventFrom(
            CheckpointMonitorService monitor,
            long jobId,
            long fromCheckpointId,
            long timeoutSeconds) {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(timeoutSeconds);
        while (System.currentTimeMillis() < deadline) {
            PipelineCheckpointOverview current = pipeline(monitor, jobId);
            if (current != null && !checkpointEventsFrom(current, fromCheckpointId).isEmpty()) {
                return current;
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
                "no checkpoint event appeared within "
                        + timeoutSeconds
                        + "s at or after checkpoint id "
                        + fromCheckpointId
                        + " following the pipeline restore, overview="
                        + pipeline(monitor, jobId));
    }

    /**
     * Returns the recorded checkpoint events at or after {@code fromCheckpointId}, ordered oldest
     * first. The history also retains failed checkpoints, so the first entry is the first event of
     * the phase rather than merely the latest completion.
     */
    private static List<CheckpointInfo> checkpointEventsFrom(
            PipelineCheckpointOverview pipeline, long fromCheckpointId) {
        if (pipeline == null) {
            return Collections.emptyList();
        }
        return pipeline.getHistory().stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .filter(info -> info.getCheckpointId() >= fromCheckpointId)
                .sorted(Comparator.comparingLong(CheckpointInfo::getCheckpointId))
                .collect(Collectors.toList());
    }

    /**
     * Snapshots the history identities and their statuses, ordered oldest first, so a phase can be
     * defined by the events that already exist when it starts instead of by their checkpoint ids.
     */
    private static Map<Long, CheckpointStatus> checkpointEventStatuses(
            PipelineCheckpointOverview pipeline) {
        if (pipeline == null) {
            return Collections.emptyMap();
        }
        return pipeline.getHistory().stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .sorted(Comparator.comparingLong(CheckpointInfo::getCheckpointId))
                .collect(
                        Collectors.toMap(
                                CheckpointInfo::getCheckpointId,
                                CheckpointInfo::getStatus,
                                (left, right) -> right,
                                LinkedHashMap::new));
    }

    /**
     * Reads the pipeline's checkpoint-id cursor, i.e. the id the next trigger would allocate. The
     * monitor's cumulative trigger counter cannot serve as the continuation baseline because a
     * trigger aborted by the coordinator reset consumes an id without leaving a monitor event.
     */
    private static long checkpointIdCursor(HazelcastInstanceImpl node, long jobId, int pipelineId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster, "the job master must exist while the job is running");
        CheckpointCoordinator coordinator =
                jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);
        Assertions.assertNotNull(coordinator, "the checkpoint coordinator must exist");
        return coordinator.getCheckpointIdCounter().get();
    }

    private static PipelineCheckpointOverview pipeline(
            CheckpointMonitorService monitor, long jobId) {
        Map.Entry<Integer, PipelineCheckpointOverview> entry = singlePipeline(monitor, jobId);
        return entry == null ? null : entry.getValue();
    }

    /** Returns the single pipeline of the job with its pipeline id, or null when absent. */
    private static Map.Entry<Integer, PipelineCheckpointOverview> singlePipeline(
            CheckpointMonitorService monitor, long jobId) {
        CheckpointOverview overview = monitor.getOverview(jobId).orElse(null);
        if (overview == null || overview.getPipelines().isEmpty()) {
            return null;
        }
        return overview.getPipelines().entrySet().iterator().next();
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

    /**
     * Executor owned by the test so the cancellation request and the completion wait are observed
     * through test-owned daemon threads instead of the common pool.
     */
    private static ExecutorService cancellationExecutor() {
        return Executors.newFixedThreadPool(
                2,
                runnable -> {
                    Thread thread = new Thread(runnable, "restore-window-cancellation");
                    thread.setDaemon(true);
                    return thread;
                });
    }
}
