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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.finalcheckpointcancel.FinalCheckpointCancelGate;
import org.apache.seatunnel.engine.e2e.finalcheckpointcancel.FinalCheckpointCancelProbe;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.record.Barrier;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Guards the batch final-checkpoint window of the Zeta engine against a cancellation: a job whose
 * sources already finished, whose sink already consumed every row and whose final checkpoint is
 * prepared but unacknowledged must end {@code CANCELED} when the client cancels it, and that final
 * checkpoint must never be completed or committed afterwards.
 *
 * <p><b>The contract.</b> On a single in-process node with a fixed three-slot pool ({@code
 * dynamic-slot=false}, {@code slot-num=3}), a one-parallelism BATCH job with checkpointing enabled
 * runs {@code FakeSource} into a test-only two-phase-commit sink. The job's checkpoint interval is
 * far longer than the job, so the first barrier the sink sees is the {@code COMPLETED_POINT_TYPE}
 * checkpoint the engine triggers once every reader reported ready-to-close; it carries the
 * prepare-close barrier id ({@link Barrier#PREPARE_CLOSE_BARRIER_ID}), not a counter id. The sink
 * writer parks inside {@code snapshotState()} of that barrier. While it is parked:
 *
 * <ol>
 *   <li>the job is {@code RUNNING} with exactly one in-progress checkpoint of type {@code
 *       COMPLETED_POINT_TYPE}, strictly partially acknowledged, no completed checkpoint and no
 *       commit, and that state is stable;
 *   <li>the ready-to-close marker of the pipeline is readable in the running-job state map (the
 *       enumerator's location);
 *   <li>a cancel must resolve without waiting for the parked acknowledgement, move the job to
 *       {@code CANCELING}, and abort the pending checkpoint while the writer is still parked: its
 *       in-progress entry disappears from the checkpoint overview and the ready-to-close marker is
 *       removed from the running-job state.
 * </ol>
 *
 * Once the writer is released and acknowledges the final checkpoint late, the acknowledgement must
 * reach the coordinator and be dropped there: the job ends {@code CANCELED} (never {@code
 * FINISHED}), the checkpoint is never recorded completed, the staged commit is never committed, the
 * finished-job history reports {@code CANCELED} for the job and its pipeline, the pipeline keeps
 * exactly one deployment, and every fixed slot is returned so that a replacement job with the same
 * footprint runs to {@code FINISHED} and commits its own final checkpoint exactly once.
 *
 * <p><b>How the late acknowledgement is made real.</b> With an aggregated committer, {@code
 * SinkFlowLifeCycle#processCheckpointBarrier} hands the staged commit to the committer task group
 * before it calls {@code runningTask.ack(barrier)}. The cancel tears that task group down while the
 * writer is parked, so the hand-off fails with a {@code TaskGroupContextNotFoundException} and the
 * acknowledgement is never sent: the test would pass without the coordinator ever seeing a late
 * acknowledgement. The fixture sink therefore commits through a task-local {@code SinkCommitter}:
 * nothing runs between the writer's {@code snapshotState()} returning and the acknowledgement. The
 * released writer really acknowledges, the coordinator receives the acknowledgement for a
 * checkpoint it already aborted and skips it in {@code CheckpointCoordinator#acknowledgeTask}, and
 * the test proves both ends: the writer returned from {@code snapshotState()} without {@code
 * abortPrepare()} (the failure path of the barrier processing) and the coordinator logged the
 * skipped acknowledgement of the final checkpoint id.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The final checkpoint of a batch job
 * is the only checkpoint whose completion flips the pipeline to {@code FINISHED}, and it runs when
 * the sources have nothing left to cancel: the enumerator is in its prepare-close handshake and the
 * readers are only waiting for the final barrier before they close. A cancel that treats such a
 * pipeline as "already done" leaves the final checkpoint alive; the late acknowledgement then
 * completes it, publishes a checkpoint of a job the user cancelled and hands its staged commit to
 * the committer, so a two-phase-commit sink commits the output of a cancelled job while the job
 * still reports {@code CANCELED}. None of that surfaces as a task error.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code CancelWhileCheckpointInFlightIT}
 * cancels a STREAMING job while a <i>periodic</i> checkpoint is unacknowledged: no reader is
 * finished, no final checkpoint exists and the sink has no committer, so neither the
 * finished-source state nor the commit protocol is observed. {@code CancelDuringSavepointIT}
 * cancels a streaming savepoint. {@code CloseFailureTerminalStateIT}, {@code
 * SplitClusterWorkerRestartAfterFinalCheckpointIT} and {@code CheckpointCoordinatorFailoverIT}
 * drive the batch final checkpoint to completion or fail it, but never cancel it. {@code
 * SinkAbortPrepareOnCheckpointFailureIT} covers a failing preparation, not a cancelled checkpoint.
 * No engine E2E cancels a batch job inside its final checkpoint or observes what happens to that
 * checkpoint's staged commit afterwards.
 *
 * <p><b>About the oracles.</b> The monitor entry of a job is removed when the job turns terminal,
 * and the engine does not persist a checkpoint coordinator status for a job that never restored, so
 * neither can be read after the fact. The abort is therefore asserted at the moment it must happen
 * (while the writer is still parked), the drain window is sampled on every poll, and the terminal
 * state is then checked for everything a late completion would leave behind: the job status, the
 * staged commit and the deployment count. The coordinator-side drop of the late acknowledgement
 * leaves no state behind either; it is read from the {@code CheckpointCoordinator} INFO log, which
 * is captured only after the cancel was accepted, so a skipped acknowledgement of the final
 * checkpoint id can only be the released writer's.
 */
@Slf4j
public class BatchFinalCheckpointCancelIT {

    private static final String JOB_TEMPLATE_FILE =
            "finalcheckpointcancel/batch_fake_to_final_checkpoint_hold_sink.conf";

    private static final String DYNAMIC_PROBE_KEY = "dynamic_probe_key";

    /**
     * Slots one instance of the fixture job needs, derived from {@code PhysicalPlanGenerator}: the
     * source split enumerator and one task group holding the fused source and sink tasks. The
     * sink's committer is task-local, so the plan has no committer task group. The node runs a
     * fixed pool of exactly this size, which is what turns the replacement job into a capacity
     * oracle.
     */
    private static final int JOB_SLOT_COUNT = 2;

    /** Rows configured in the job conf; the sink must have consumed all of them before the hold. */
    private static final long EXPECTED_ROWS = 50L;

    /** The single pipeline of the job; pipeline ids start at one. */
    private static final int PIPELINE_ID = 1;

    /**
     * Id of the batch job's final checkpoint: the engine marks it with the prepare-close barrier id
     * instead of consuming a checkpoint counter id.
     */
    private static final long FINAL_CHECKPOINT_ID = Barrier.PREPARE_CLOSE_BARRIER_ID;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 30;
    private static final long STATE_TIMEOUT_SECONDS = 180;
    private static final long HOLD_WINDOW_SECONDS = 60;
    private static final long CANCEL_TIMEOUT_SECONDS = 60;
    private static final long TERMINAL_TIMEOUT_SECONDS = 90;
    private static final long STABILITY_SECONDS = 5;
    private static final long POLL_INTERVAL_MILLIS = 50L;

    @Test
    public void testCancelDuringBatchFinalCheckpointEndsCanceledAndNeverCommits() throws Exception {
        String testCaseName = "testCancelDuringBatchFinalCheckpointEndsCanceledAndNeverCommits";
        String testClusterName = "BatchFinalCheckpointCancelIT_" + testCaseName;
        String probeKey = testCaseName + "_" + System.nanoTime();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        String jobConfigFile = createJobConfigFile(testCaseName, probeKey);
        String replacementProbeKey = testCaseName + "_replacement_" + System.nanoTime();
        String replacementConfigFile =
                createJobConfigFile(testCaseName + "_replacement", replacementProbeKey);
        try {
            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            HazelcastInstanceImpl finalNode = node;
            Awaitility.await()
                    .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            SeaTunnelServer server =
                    finalNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            CoordinatorService coordinatorService = server.getCoordinatorService();
            CheckpointMonitorService checkpointMonitor = server.getCheckpointMonitorService();
            IMap<Object, Object> runningJobState =
                    finalNode.getMap(Constant.IMAP_RUNNING_JOB_STATE);

            // The gate is armed before submission: the very first snapshot of the job is its
            // final checkpoint, and it must be parked the moment it reaches the sink.
            FinalCheckpointCancelProbe.reset(probeKey);
            FinalCheckpointCancelGate.arm(probeKey);
            FinalCheckpointCancelProbe.Recorder recorder =
                    FinalCheckpointCancelProbe.recorder(probeKey);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(jobConfigFile, jobConfig, seaTunnelConfig)
                            .execute();
            long jobId = jobProxy.getJobId();
            awaitJobStatus(coordinatorService, jobId, JobStatus.RUNNING);

            // ---- Phase 1: the final checkpoint is prepared and parked in the sink.
            Awaitility.await()
                    .atMost(HOLD_WINDOW_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(20, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            FinalCheckpointCancelGate.holdingWriters(probeKey),
                                            "the final checkpoint must reach the sink and be held"));
            Assertions.assertEquals(
                    FINAL_CHECKPOINT_ID,
                    FinalCheckpointCancelGate.heldCheckpointId(probeKey),
                    "the first barrier the sink sees must be the job's final checkpoint, so no "
                            + "periodic checkpoint may run before it");
            Assertions.assertEquals(
                    EXPECTED_ROWS,
                    recorder.writtenRows(),
                    "the final checkpoint is triggered only after every source row was written");
            Assertions.assertEquals(
                    EXPECTED_ROWS,
                    recorder.snapshotRows().get(FINAL_CHECKPOINT_ID),
                    "the writer must snapshot the row counter of the fully consumed input");
            Assertions.assertEquals(
                    Collections.singletonList(EXPECTED_ROWS),
                    recorder.preparedRows(),
                    "the writer must stage exactly one commit for the final checkpoint");

            CheckpointCoordinator coordinator =
                    coordinatorService
                            .getJobMaster(jobId)
                            .getCheckpointManager()
                            .getCheckpointCoordinator(PIPELINE_ID);
            String readyToCloseKey = coordinator.getReadyToCloseImapKey();

            // The held state is the baseline of the whole test, so prove it is stable rather than
            // a sample taken between two transitions.
            Awaitility.await()
                    .during(STABILITY_SECONDS, TimeUnit.SECONDS)
                    .atMost(STABILITY_SECONDS + 10, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService.getJobStatus(jobId),
                                        "the job stays RUNNING while its final checkpoint is "
                                                + "unacknowledged");
                                assertFinalCheckpointInProgress(checkpointMonitor, jobId);
                                Assertions.assertTrue(
                                        committedRows(recorder.commits()).isEmpty(),
                                        "nothing may be committed before the final checkpoint is "
                                                + "acknowledged: "
                                                + recorder.commits());
                            });
            Object readyToClose = runningJobState.get(readyToCloseKey);
            Assertions.assertTrue(
                    readyToClose instanceof Set && ((Set<?>) readyToClose).size() == 1,
                    "the ready-to-close marker of the finished source must be persisted before the "
                            + "final checkpoint, but was: "
                            + readyToClose);
            assertSlotOwnership(server, jobId, JOB_SLOT_COUNT);

            // ---- Phase 2: cancel while the final checkpoint is parked.
            CompletableFuture<Void> cancelFuture = CompletableFuture.runAsync(jobProxy::cancelJob);
            awaitCancelResolved(cancelFuture, jobId);
            Assertions.assertEquals(
                    1,
                    FinalCheckpointCancelGate.holdingWriters(probeKey),
                    "the cancel must not wait for the parked acknowledgement");
            // The job turns CANCELING first and the pipelines are cancelled from that state
            // change, so the coordinator-side effects are awaited. They must all land while the
            // writer is still parked, i.e. without waiting for its acknowledgement.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELING,
                                        coordinatorService.getJobStatus(jobId),
                                        "the accepted cancel must move the job to CANCELING");
                                Assertions.assertNull(
                                        runningJobState.get(readyToCloseKey),
                                        "the ready-to-close marker must be removed when the "
                                                + "pipeline's coordinator is cancelled");
                                PipelineCheckpointOverview cancelledOverview =
                                        requirePipeline(checkpointMonitor, jobId);
                                Assertions.assertTrue(
                                        cancelledOverview.getInProgress().isEmpty(),
                                        "the cancelled final checkpoint must leave no in-progress "
                                                + "entry: "
                                                + cancelledOverview);
                                Assertions.assertNull(
                                        cancelledOverview.getLatestCompleted(),
                                        "the cancelled final checkpoint must not be recorded "
                                                + "completed");
                                Assertions.assertEquals(
                                        1,
                                        FinalCheckpointCancelGate.holdingWriters(probeKey),
                                        "the writer must still be parked while the cancel is "
                                                + "already accepted");
                            });

            // ---- Phase 3: the writer acknowledges late; the acknowledgement must be dropped.
            // The sink's committer is task-local, so nothing runs between snapshotState()
            // returning and runningTask.ack(barrier): the acknowledgement really travels to the
            // master. The monitor entry of a job is removed when the job turns terminal, so the
            // monitor cannot be read afterwards: the drain window is sampled on every poll
            // instead, and the terminal state is checked for everything a late completion would
            // leave behind. The coordinator-side drop is read from the CheckpointCoordinator INFO
            // log, attached only now that the cancel was accepted, so a skipped ack of the final
            // checkpoint id can only be the released writer's. The sink task group can only report
            // CANCELED after that ack was processed by the master, so the capture is complete once
            // the job is terminal.
            CapturedCoordinatorLogs coordinatorLogs = CapturedCoordinatorLogs.attach();
            JobStatus terminalStatus;
            try {
                FinalCheckpointCancelGate.release(probeKey);
                terminalStatus =
                        awaitTerminalStatusWithoutCompletedCheckpoint(
                                checkpointMonitor, coordinatorService, jobId);
            } finally {
                coordinatorLogs.detach();
            }
            Assertions.assertEquals(
                    Collections.singleton(FINAL_CHECKPOINT_ID),
                    recorder.releasedSnapshotCheckpointIds(),
                    "the parked writer must return from snapshotState() once the gate opens");
            Assertions.assertEquals(
                    0,
                    recorder.abortPrepareCalls(),
                    "the released writer must reach runningTask.ack(): abortPrepare() is the "
                            + "failure path of the barrier processing, which would mean the "
                            + "acknowledgement was never sent");
            Assertions.assertTrue(
                    coordinatorLogs.skippedAcknowledgement(FINAL_CHECKPOINT_ID),
                    "the late acknowledgement must reach the coordinator, which skips it for the "
                            + "already aborted final checkpoint; captured: "
                            + coordinatorLogs.events());
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    terminalStatus,
                    "the cancelled job must end CANCELED after its writer acknowledges the final "
                            + "checkpoint late, never FINISHED");
            // The terminal state must be sticky: a late acknowledgement must not revive the job.
            Awaitility.await()
                    .during(STABILITY_SECONDS, TimeUnit.SECONDS)
                    .atMost(STABILITY_SECONDS + 10, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        coordinatorService.getJobStatus(jobId),
                                        "a late acknowledgement must not move the cancelled job out "
                                                + "of CANCELED");
                                Assertions.assertNull(
                                        runningJobState.get(readyToCloseKey),
                                        "the ready-to-close marker must stay removed after the "
                                                + "terminal state");
                            });
            CompletableFuture<JobStatus> completionFuture =
                    CompletableFuture.supplyAsync(jobProxy::waitForJobComplete);
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    completionFuture.get(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "the client-visible terminal status must be CANCELED, never FINISHED");

            Assertions.assertTrue(
                    committedRows(recorder.commits()).isEmpty(),
                    "the staged commit of the cancelled final checkpoint must never be committed: "
                            + recorder.commits());
            Assertions.assertEquals(
                    1,
                    recorder.writerCreations(),
                    "a cancelled final checkpoint must not redeploy the pipeline (job.retry.times="
                            + "0)");
            Assertions.assertEquals(
                    EXPECTED_ROWS,
                    recorder.writtenRows(),
                    "the cancelled job must not replay any source row");
            Assertions.assertEquals(
                    Collections.singletonList(EXPECTED_ROWS),
                    recorder.preparedRows(),
                    "no second commit may be staged after the cancel");

            // The finished-job history must report the cancellation for the job and the pipeline.
            JobHistoryService jobHistoryService = coordinatorService.getJobHistoryService();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobHistoryService.JobState historyState =
                                        jobHistoryService.getJobDetailState(jobId);
                                Assertions.assertNotNull(
                                        historyState,
                                        "the finished-job history must keep the cancelled job");
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        historyState.getJobStatus(),
                                        "the history entry must report the job as CANCELED");
                                Assertions.assertEquals(
                                        1,
                                        historyState.getPipelineStateMapperMap().size(),
                                        "the one-pipeline job must have one pipeline history entry");
                                Assertions.assertEquals(
                                        PipelineStatus.CANCELED,
                                        historyState
                                                .getPipelineStateMapperMap()
                                                .values()
                                                .iterator()
                                                .next()
                                                .getPipelineStatus(),
                                        "the pipeline terminal state must be CANCELED in history");
                            });

            // ---- Phase 4: every fixed slot is back, and a replacement job runs normally.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> assertSlotOwnership(server, jobId, 0));
            IMap<PipelineLocation, Object> ownedSlotProfiles =
                    finalNode.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Assertions.assertTrue(
                    ownedSlotProfiles.keySet().stream()
                            .noneMatch(location -> location.getJobId() == jobId),
                    "the cancelled job must own no pipeline slots after its cleanup");

            FinalCheckpointCancelProbe.reset(replacementProbeKey);
            FinalCheckpointCancelProbe.Recorder replacementRecorder =
                    FinalCheckpointCancelProbe.recorder(replacementProbeKey);
            JobConfig replacementConfig = new JobConfig();
            replacementConfig.setName(testCaseName + "_replacement");
            ClientJobProxy replacement =
                    engineClient
                            .createExecutionContext(
                                    replacementConfigFile, replacementConfig, seaTunnelConfig)
                            .execute();
            long replacementId = replacement.getJobId();
            CompletableFuture<JobStatus> replacementCompletion =
                    CompletableFuture.supplyAsync(replacement::waitForJobComplete);
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    replacementCompletion.get(TERMINAL_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "a replacement job with the cancelled job's footprint must finish; a probe "
                            + "that is rejected or stays PENDING means the cancellation leaked "
                            + "capacity");
            Assertions.assertEquals(
                    Collections.singletonList(EXPECTED_ROWS),
                    committedRows(replacementRecorder.commits()),
                    "the uncancelled final checkpoint must be committed exactly once, which proves "
                            + "that the cancelled job's missing commit is the engine's doing and "
                            + "not the fixture's");
            Assertions.assertEquals(
                    1,
                    replacementRecorder.writerCreations(),
                    "the replacement must run exactly one deployment");
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> assertSlotOwnership(server, replacementId, 0));
        } finally {
            FinalCheckpointCancelGate.clear(probeKey);
            FinalCheckpointCancelGate.clear(replacementProbeKey);
            FinalCheckpointCancelProbe.remove(probeKey);
            FinalCheckpointCancelProbe.remove(replacementProbeKey);
            FileUtils.deleteFile(jobConfigFile);
            FileUtils.deleteFile(replacementConfigFile);
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    /**
     * Flattens every commit call into the row counters its commit info carries, so an empty commit
     * call (the engine's committer hooks issue them without payload) does not count as a commit.
     */
    private static List<Long> committedRows(List<List<String>> commits) {
        return commits.stream()
                .flatMap(List::stream)
                .flatMap(info -> Arrays.stream(info.split(",")))
                .filter(part -> !part.isEmpty())
                .map(Long::parseLong)
                .sorted()
                .collect(Collectors.toList());
    }

    /**
     * Waits for the terminal status of the job while sampling its checkpoint overview on every
     * poll. The engine removes the overview when the job turns terminal, so the samples are the
     * only monitor observations of the drain window; any sample that shows a completed checkpoint
     * means the late acknowledgement was accepted.
     */
    private static JobStatus awaitTerminalStatusWithoutCompletedCheckpoint(
            CheckpointMonitorService checkpointMonitor,
            CoordinatorService coordinatorService,
            long jobId) {
        long deadlineNanos =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TERMINAL_TIMEOUT_SECONDS * 1000);
        JobStatus status = coordinatorService.getJobStatus(jobId);
        while (!status.isEndState() && System.nanoTime() < deadlineNanos) {
            checkpointMonitor
                    .getOverview(jobId)
                    .ifPresent(
                            overview -> {
                                PipelineCheckpointOverview pipeline =
                                        overview.getPipelines().get(PIPELINE_ID);
                                if (pipeline != null) {
                                    Assertions.assertEquals(
                                            0,
                                            pipeline.getCounts().getCompleted(),
                                            "the late acknowledgement must not complete the "
                                                    + "cancelled final checkpoint: "
                                                    + pipeline);
                                    Assertions.assertNull(
                                            pipeline.getLatestCompleted(),
                                            "the cancelled final checkpoint must never be recorded "
                                                    + "completed: "
                                                    + pipeline);
                                }
                            });
            sleep(POLL_INTERVAL_MILLIS);
            status = coordinatorService.getJobStatus(jobId);
        }
        Assertions.assertTrue(
                status.isEndState(),
                "the cancelled job must reach a terminal status after its writer was released, but "
                        + "was "
                        + status);
        return status;
    }

    /** Asserts that the only checkpoint of the pipeline is the parked final checkpoint. */
    private static void assertFinalCheckpointInProgress(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        PipelineCheckpointOverview pipeline = requirePipeline(checkpointMonitor, jobId);
        Assertions.assertEquals(
                1,
                pipeline.getInProgress().size(),
                "exactly one in-progress checkpoint: " + pipeline);
        InProgressCheckpoint inProgress = pipeline.getInProgress().get(0);
        Assertions.assertEquals(FINAL_CHECKPOINT_ID, inProgress.getCheckpointId());
        Assertions.assertEquals(
                CheckpointType.COMPLETED_POINT_TYPE,
                inProgress.getCheckpointType(),
                "the parked checkpoint must be the job's final checkpoint");
        Assertions.assertTrue(
                inProgress.getAcknowledgedSubtasks() < inProgress.getTotalSubtasks(),
                "the parked final checkpoint must be strictly partially acknowledged: "
                        + inProgress);
        assertNoCheckpointCompleted(checkpointMonitor, jobId);
    }

    /** Asserts that no checkpoint of the job was ever recorded completed. */
    private static void assertNoCheckpointCompleted(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        PipelineCheckpointOverview pipeline = requirePipeline(checkpointMonitor, jobId);
        Assertions.assertEquals(
                0, pipeline.getCounts().getCompleted(), "no completed checkpoint: " + pipeline);
        Assertions.assertNull(
                pipeline.getLatestCompleted(), "no latest completed checkpoint: " + pipeline);
        Assertions.assertTrue(pipeline.getHistory().isEmpty(), "no completed history: " + pipeline);
    }

    private static PipelineCheckpointOverview requirePipeline(
            CheckpointMonitorService checkpointMonitor, long jobId) {
        CheckpointOverview overview = checkpointMonitor.getOverview(jobId).orElse(null);
        Assertions.assertNotNull(overview, "the monitor must have an overview for job " + jobId);
        PipelineCheckpointOverview pipeline = overview.getPipelines().get(PIPELINE_ID);
        Assertions.assertNotNull(
                pipeline, "missing overview for pipeline " + PIPELINE_ID + ": " + overview);
        return pipeline;
    }

    private static void assertSlotOwnership(
            SeaTunnelServer server, long jobId, int expectedSlotCount) {
        SlotProfile[] assignedSlots = server.getSlotService().getWorkerProfile().getAssignedSlots();
        if (expectedSlotCount == 0) {
            Assertions.assertEquals(
                    0,
                    assignedSlots.length,
                    "the fixed "
                            + JOB_SLOT_COUNT
                            + "-slot pool must be fully free after job "
                            + jobId
                            + " terminated, but slots are still assigned: "
                            + Arrays.toString(assignedSlots));
            return;
        }
        Assertions.assertEquals(
                expectedSlotCount,
                assignedSlots.length,
                "job "
                        + jobId
                        + " must own all "
                        + expectedSlotCount
                        + " slots of the fixed pool: "
                        + Arrays.toString(assignedSlots));
        Set<Long> owners =
                Arrays.stream(assignedSlots)
                        .map(SlotProfile::getOwnerJobID)
                        .collect(Collectors.toSet());
        Assertions.assertEquals(
                Collections.singleton(jobId),
                owners,
                "every slot of the fixed pool must be owned by job " + jobId);
    }

    private static void awaitJobStatus(
            CoordinatorService coordinatorService, long jobId, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertJobStatus(coordinatorService, jobId, expectedStatus));
    }

    /**
     * Fails fast when the job already reached a terminal status other than the expected one, so a
     * job that failed on submission surfaces immediately instead of after the full timeout.
     */
    private static void assertJobStatus(
            CoordinatorService coordinatorService, long jobId, JobStatus expectedStatus) {
        JobStatus status = coordinatorService.getJobStatus(jobId);
        if (status.isEndState() && status != expectedStatus) {
            Assertions.fail(
                    "job "
                            + jobId
                            + " reached the terminal status "
                            + status
                            + " before it could reach "
                            + expectedStatus);
        }
        Assertions.assertEquals(expectedStatus, status, "unexpected job status for job " + jobId);
    }

    private static void awaitCancelResolved(CompletableFuture<Void> cancelFuture, long jobId) {
        try {
            cancelFuture.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            Assertions.fail(
                    "cancelJob() for job "
                            + jobId
                            + " did not resolve within "
                            + CANCEL_TIMEOUT_SECONDS
                            + "s while its final checkpoint was held",
                    e);
        } catch (ExecutionException e) {
            Assertions.fail("cancelJob() for job " + jobId + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            Assertions.fail("interrupted while cancelling job " + jobId, e);
        }
    }

    /**
     * Captures the INFO events of {@code CheckpointCoordinator} while attached.
     *
     * <p>The module logs the engine at WARN, and the coordinator announces a dropped
     * acknowledgement only through its INFO log, so the logger gets a temporary INFO configuration
     * for the drain window. The configuration is additive, so the coordinator's INFO events also
     * reach the console while it is attached.
     */
    private static final class CapturedCoordinatorLogs extends AbstractAppender {

        /** Message {@code CheckpointCoordinator#acknowledgeTask} logs for an unknown checkpoint. */
        private static final String SKIPPED_ACK_MESSAGE = "skip already ack checkpoint id: ";

        private final List<String> events = new CopyOnWriteArrayList<>();

        private CapturedCoordinatorLogs() {
            super(
                    "captured-checkpoint-coordinator",
                    null,
                    PatternLayout.createDefaultLayout(),
                    true,
                    Property.EMPTY_ARRAY);
        }

        static CapturedCoordinatorLogs attach() {
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            Configuration configuration = context.getConfiguration();
            CapturedCoordinatorLogs appender = new CapturedCoordinatorLogs();
            appender.start();
            configuration.addAppender(appender);
            LoggerConfig loggerConfig =
                    new LoggerConfig(CheckpointCoordinator.class.getName(), Level.INFO, true);
            loggerConfig.addAppender(appender, Level.INFO, null);
            configuration.addLogger(loggerConfig.getName(), loggerConfig);
            context.updateLoggers();
            return appender;
        }

        void detach() {
            LoggerContext context = (LoggerContext) LogManager.getContext(false);
            context.getConfiguration().removeLogger(CheckpointCoordinator.class.getName());
            context.updateLoggers();
            stop();
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.getMessage().getFormattedMessage());
        }

        /** Whether the coordinator logged that it skipped an acknowledgement of the checkpoint. */
        boolean skippedAcknowledgement(long checkpointId) {
            String message = SKIPPED_ACK_MESSAGE + checkpointId;
            return events().stream().anyMatch(event -> event.contains(message));
        }

        List<String> events() {
            return new ArrayList<>(events);
        }
    }

    private static String createJobConfigFile(String testCaseName, String probeKey)
            throws Exception {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_PROBE_KEY, probeKey);
        String jobConfigFile =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(JOB_TEMPLATE_FILE, valueMap, jobConfigFile);
        return jobConfigFile;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("The drain window was interrupted", e);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A fixed pool of exactly one job footprint: the replacement job can only run after the
        // cancelled job returned every slot it owned.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(JOB_SLOT_COUNT);
        return seaTunnelConfig;
    }
}
