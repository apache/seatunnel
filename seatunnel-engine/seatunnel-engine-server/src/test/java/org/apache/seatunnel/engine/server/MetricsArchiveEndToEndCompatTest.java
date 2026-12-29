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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptRecord;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateRecord;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsArchiveCoordinator;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsQuality;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSnapshotBuilder;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.CoordinatorTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * End-to-end Engine compatibility tests verifying cross-worker handover totals, force-stop wait
 * window ordering (sweep-before-sample and post-deadline backup fallback), periodic backup feeding
 * archive on worker crash, and atomic concurrent multi-pipeline & stale-run guarded writes in
 * {@link JobHistoryService}.
 */
public class MetricsArchiveEndToEndCompatTest
        extends AbstractSeaTunnelServerTest<MetricsArchiveEndToEndCompatTest> {

    private void registerRunOwner(
            JobHistoryService history, long jobId, String runId, long submittedAt) {
        IMap<Long, JobInfo> runningJobs = instance.getMap(Constant.IMAP_RUNNING_JOB_INFO);
        runningJobs.put(jobId, new JobInfo(submittedAt, null, runId));
        history.registerActiveRunOwner(jobId, runId, submittedAt);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void takeoverWaitsForInterruptedFirstRegistrationUnlessCanceled(boolean cancel) {
        long id = cancel ? 912494L : 912493L;
        String run = "first-registration-" + id;
        TaskGroupLocation loc = new TaskGroupLocation(id, 1, 1);
        MetricsArchiveCoordinator archive =
                server.getCoordinatorService().getMetricsArchiveCoordinator();
        registerRunOwner(
                server.getCoordinatorService().getJobHistoryService(),
                id,
                run,
                System.currentTimeMillis());
        archive.registerRun(run, id, Collections.singletonList(1), 1L, null);
        archive.authorizePipelineDispatch(run, id, 1, 1L, Collections.singleton(loc), false);
        long deadline = System.currentTimeMillis() + 60000L;
        Assertions.assertFalse(
                archive.authorizeAndPrepareAttempt(
                        run, 1, loc, 1L, 1, 101L, "worker", deadline, deadline + 1, true));
        PhysicalVertex vertex = createHandoverVertex(id, loc);
        PhysicalPlan plan = Mockito.mock(PhysicalPlan.class);
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(plan.getPipelineList()).thenReturn(Collections.singletonList(pipeline));
        Mockito.when(plan.getJobStatus()).thenReturn(JobStatus.RUNNING);
        PhysicalVertex survivor = Mockito.mock(PhysicalVertex.class);
        Mockito.when(survivor.restoreExecutionIdentityFromArchive()).thenReturn(true);
        Mockito.when(pipeline.getCoordinatorVertexList())
                .thenReturn(Collections.singletonList(vertex));
        Mockito.when(pipeline.getPhysicalVertexList())
                .thenReturn(Collections.singletonList(survivor));
        JobMaster master = Mockito.mock(JobMaster.class, Mockito.CALLS_REAL_METHODS);
        ReflectionUtils.setField(master, JobMaster.class, "jobRunId", run);
        ReflectionUtils.setField(master, JobMaster.class, "seaTunnelServer", server);
        ReflectionUtils.setField(master, JobMaster.class, "physicalPlan", plan);
        ReflectionUtils.setField(
                master,
                JobMaster.class,
                "jobImmutableInformation",
                Mockito.mock(JobImmutableInformation.class));
        ReflectionUtils.setField(master, JobMaster.class, "executionIdentityPending", true);
        vertex.setJobMaster(master);
        Assertions.assertFalse(master.preparePendingMetrics());
        Assertions.assertTrue(master.needsPendingMetricsPreparation());
        Assertions.assertEquals(0, vertex.getCurrentAttemptSeq());
        Mockito.verify(survivor).restoreExecutionIdentityFromArchive();
        if (cancel) {
            Mockito.when(plan.getJobStatus()).thenReturn(JobStatus.CANCELING);
            Assertions.assertTrue(master.preparePendingMetrics());
            Assertions.assertFalse(master.needsPendingMetricsPreparation());
            Mockito.verify(survivor, Mockito.times(2)).restoreExecutionIdentityFromArchive();
            Assertions.assertEquals(0, vertex.getCurrentAttemptSeq());
            return;
        }
        // The first master's delayed Group write resolves the wait without a second dispatch.
        Assertions.assertTrue(
                archive.authorizeAndPrepareAttempt(
                        run, 1, loc, 1L, 1, 101L, "worker", deadline, deadline - 1, true));
        Assertions.assertTrue(master.preparePendingMetrics());
        Assertions.assertFalse(master.needsPendingMetricsPreparation());
        Assertions.assertEquals(1, vertex.getCurrentAttemptSeq());
    }

    private PhysicalVertex createHandoverVertex(long jobId, TaskGroupLocation loc) {
        IMap<Object, Object> stateMap = instance.getMap("test_e2e_pv_state_" + jobId);
        IMap<Object, Long[]> tsMap = instance.getMap("test_e2e_pv_ts_" + jobId);
        FlakeIdGenerator idGen = instance.getFlakeIdGenerator("test_e2e_pv_id_" + jobId);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("e2e-handover-job");
        JobImmutableInformation jobImmutableInformation =
                Mockito.mock(JobImmutableInformation.class);
        Mockito.when(jobImmutableInformation.getJobId()).thenReturn(jobId);
        Mockito.when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(loc, "sink-group", Collections.emptyList());
        return new PhysicalVertex(
                0,
                1,
                taskGroup,
                idGen,
                1,
                1,
                Collections.emptyList(),
                Collections.emptyList(),
                jobImmutableInformation,
                System.currentTimeMillis(),
                nodeEngine,
                stateMap,
                tsMap);
    }

    @Test
    public void testCrossWorkerRedeployHandoverThroughPhysicalVertexMirrorsIntoLegacyJobMetrics()
            throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService historyService = coordinator.getJobHistoryService();

        long jobId = 9101L;
        String runId = "run-e2e-handover";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        PipelineLocation pipelineLoc = new PipelineLocation(jobId, 1);

        registerRunOwner(historyService, jobId, runId, System.currentTimeMillis());
        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);

        PhysicalVertex vertex = createHandoverVertex(jobId, loc);

        JobMaster jobMaster = Mockito.mock(JobMaster.class);
        SubPlan subPlan = Mockito.mock(SubPlan.class);
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        Mockito.when(jobMaster.getJobRunId()).thenReturn(runId);
        Mockito.when(jobMaster.getSeaTunnelServer()).thenReturn(server);
        Mockito.when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        Mockito.when(physicalPlan.getPipelineList()).thenReturn(Collections.singletonList(subPlan));
        Mockito.when(subPlan.getPipelineLocation()).thenReturn(pipelineLoc);
        Mockito.when(subPlan.getCoordinatorVertexList()).thenReturn(Collections.emptyList());
        Mockito.when(subPlan.getPhysicalVertexList()).thenReturn(Collections.singletonList(vertex));

        vertex.setJobMaster(jobMaster);
        vertex.startPhysicalVertex();

        // Losing the assigned member before deployment must leave no untargeted receipt.
        SlotProfile departed = Mockito.mock(SlotProfile.class);
        Mockito.when(departed.getWorker()).thenReturn(new Address("127.0.0.1", 1));
        TaskDeployState refused =
                vertex.deployWithConsumer(
                        departed,
                        info -> {
                            throw new AssertionError("must not dispatch to a departed member");
                        });
        Assertions.assertFalse(refused.isSuccess());
        Assertions.assertNull(archiveCoordinator.getGroupState(runId, loc));
        Assertions.assertEquals(0, vertex.getCurrentAttemptSeq());
        AtomicReference<TaskGroupImmutableInformation> info1Ref = new AtomicReference<>();
        TaskDeployState deploy1 =
                vertex.deployWithConsumer(
                        null,
                        info -> {
                            info1Ref.set(info);
                            return TaskDeployState.success();
                        });
        Assertions.assertTrue(deploy1.isSuccess());
        TaskGroupImmutableInformation info1 = info1Ref.get();
        Assertions.assertNotNull(info1);
        Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());

        TerminalMetricsSummary summaryA =
                buildTaggedSummary(
                        "s-1",
                        loc,
                        "uuid-worker-A",
                        "10.0.0.1:5801",
                        600L,
                        MetricsQuality.COMPLETE);
        TaskStatusAckResponse ack1 =
                coordinator.handleTaskStatusNotification(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.FAILED,
                                "worker_a_down",
                                runId,
                                info1.getAttemptSeq(),
                                info1.getExecutionId(),
                                "uuid-worker-A",
                                summaryA),
                        true,
                        false);
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ack1.getSampleAck());

        vertex.updateStateByExecutionService(
                new TaskExecutionState(
                        loc,
                        ExecutionState.FAILED,
                        "worker_a_down",
                        runId,
                        info1.getAttemptSeq(),
                        info1.getExecutionId(),
                        "uuid-worker-A",
                        null));
        vertex.reset();
        vertex.initStateFuture();
        vertex.startPhysicalVertex();

        AtomicReference<TaskGroupImmutableInformation> info2Ref = new AtomicReference<>();
        TaskDeployState deploy2 =
                vertex.deployWithConsumer(
                        null,
                        info -> {
                            info2Ref.set(info);
                            return TaskDeployState.success();
                        });
        Assertions.assertTrue(deploy2.isSuccess());
        TaskGroupImmutableInformation info2 = info2Ref.get();
        Assertions.assertNotNull(info2);
        Assertions.assertEquals(2, info2.getAttemptSeq());
        Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());

        TerminalMetricsSummary summaryB =
                buildTaggedSummary(
                        "s-2", loc, "uuid-worker-B", "10.0.0.2:5801", 30L, MetricsQuality.COMPLETE);
        TaskStatusAckResponse ack2 =
                coordinator.handleTaskStatusNotification(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.FINISHED,
                                (String) null,
                                runId,
                                info2.getAttemptSeq(),
                                info2.getExecutionId(),
                                "uuid-worker-B",
                                summaryB),
                        true,
                        false);
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ack2.getSampleAck());

        long now = System.currentTimeMillis();
        PipelineHistoryRecord published =
                archiveCoordinator.archivePipeline(runId, 1, "FINISHED", now);
        Assertions.assertNotNull(published);
        Assertions.assertEquals(PipelineHistoryRecord.Status.READY, published.getStatus());

        JobMetrics legacyMetrics = MetricsArchiveCoordinator.toJobMetrics(published);
        Assertions.assertNotNull(legacyMetrics);
        historyService.storeFinishedPipelineMetrics(jobId, legacyMetrics);

        JobMetrics readBack = historyService.getJobMetrics(jobId);
        Assertions.assertNotNull(readBack);
        List<Measurement> sinkCounts = readBack.get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, sinkCounts.size());
        Assertions.assertEquals(630L, ((Number) sinkCounts.get(0).value()).longValue());
    }

    @Test
    public void testForceStopSweepBeforeLate987WithinWaitWindowThenAccepts987() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService historyService = coordinator.getJobHistoryService();

        long jobId = 9202L;
        String runId = "run-e2e-force-stop-order";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        long t0 = System.currentTimeMillis();

        registerRunOwner(historyService, jobId, runId, t0);
        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        archiveCoordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                archiveCoordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 801L, "uuid-worker-1", t0 + 60_000L, t0, true));

        // Seed legacy JobHistoryService with stale 980 backup written before force-stop.
        TerminalMetricsSummary stale980 =
                buildTaggedSummary(
                        "s-980",
                        loc,
                        "uuid-worker-1",
                        "10.0.0.1:5801",
                        980L,
                        MetricsQuality.BACKUP);
        JobMetrics metrics980 =
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(
                                RawJobMetrics.of(stale980.getCompressedMetricsBlob())));
        historyService.storeRunMetricsIfLatest(jobId, runId, t0, metrics980, false);

        // JobMaster exited after force-stop with 60s wait window B = t0 + 60_000.
        archiveCoordinator.markJobTerminal(
                runId, "CANCELED", t0, 60_000L, 120_000L, 300_000L, null);

        // CRITICAL ORDER: Background sweep runs FIRST while still inside wait window B (t0 + 1s)!
        // It MUST NOT seal the empty OPEN receipt early!
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 1_000L);
        RunArchiveRecord runDuringWait =
                (RunArchiveRecord) instance.getMap(Constant.IMAP_METRICS_RUN_ARCHIVE).get(runId);
        Assertions.assertEquals(RunArchiveRecord.Status.PENDING_COMMIT, runDuringWait.getStatus());
        ExecutionReceiptRecord receiptDuringWait =
                (ExecutionReceiptRecord)
                        instance.getMap(Constant.IMAP_METRICS_GROUP_STATE)
                                .get(new ExecutionReceiptRecord.Key(runId, loc, 1));
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.OPEN, receiptDuringWait.getPhase());

        // Late Worker now delivers final 987 sample at t0 + 5s (still inside B) -> MUST be
        // ACCEPTED!
        TerminalMetricsSummary final987 =
                buildTaggedSummary(
                        "s-987",
                        loc,
                        "uuid-worker-1",
                        "10.0.0.1:5801",
                        987L,
                        MetricsQuality.COMPLETE);
        TaskStatusAckResponse ack =
                coordinator.handleTaskStatusNotification(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.CANCELED,
                                (String) null,
                                runId,
                                1,
                                801L,
                                "uuid-worker-1",
                                final987),
                        false,
                        false);
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ack.getSampleAck());
        Assertions.assertTrue(ack.getStateAck().isTerminal());

        // Next sweep immediately sees all samples arrived, commits READY, and overwrites 980 ->
        // 987!
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 6_000L);
        RunArchiveRecord runAfterSweep =
                (RunArchiveRecord) instance.getMap(Constant.IMAP_METRICS_RUN_ARCHIVE).get(runId);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, runAfterSweep.getStatus());
        Assertions.assertNotNull(runAfterSweep.getJobCommitId());

        List<Measurement> counts =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, counts.size());
        Assertions.assertEquals(987L, ((Number) counts.get(0).value()).longValue());

        // Repeated sweeps remain strictly idempotent (never double-count 987).
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 7_000L);
        List<Measurement> countsAfterReplay =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, countsAfterReplay.size());
        Assertions.assertEquals(987L, ((Number) countsAfterReplay.get(0).value()).longValue());
    }

    @Test
    public void testForceStopSweepAfterWaitWindowSealsBackupAndRejectsLate987() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService historyService = coordinator.getJobHistoryService();

        long jobId = 9203L;
        String runId = "run-e2e-wait-expired";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        long t0 = System.currentTimeMillis();

        registerRunOwner(historyService, jobId, runId, t0);
        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        archiveCoordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                archiveCoordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 802L, "uuid-worker-1", t0 + 60_000L, t0, true));

        // Periodic backup 980 persisted to GroupStateRecord.
        TerminalMetricsSummary backup980 =
                buildTaggedSummary(
                        "b-980",
                        loc,
                        "uuid-worker-1",
                        "10.0.0.1:5801",
                        980L,
                        MetricsQuality.BACKUP);
        IMap<Object, Object> groupMap = instance.getMap(Constant.IMAP_METRICS_GROUP_STATE);
        Assertions.assertEquals(
                GroupStateEntryProcessor.Outcome.APPLIED,
                groupMap.executeOnKey(
                        new GroupStateRecord.Key(runId, loc),
                        GroupStateEntryProcessor.updateBackup(1, 802L, 1L, backup980)));

        // Mark terminal with 5s wait budget B = t0 + 5_000.
        archiveCoordinator.markJobTerminal(runId, "CANCELED", t0, 5_000L, 60_000L, 300_000L, null);

        // Sweep AFTER wait window elapses -> seals OPEN receipt using confirmed 980 BACKUP.
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 6_000L);
        RunArchiveRecord committed =
                (RunArchiveRecord) instance.getMap(Constant.IMAP_METRICS_RUN_ARCHIVE).get(runId);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
        List<Measurement> counts =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, counts.size());
        Assertions.assertEquals(980L, ((Number) counts.get(0).value()).longValue());

        // Late 987 arriving after B was sealed MUST be rejected as STALE_EXECUTION.
        TerminalMetricsSummary late987 =
                buildTaggedSummary(
                        "s-987-late",
                        loc,
                        "uuid-worker-1",
                        "10.0.0.1:5801",
                        987L,
                        MetricsQuality.COMPLETE);
        TaskStatusAckResponse lateAck =
                coordinator.handleTaskStatusNotification(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.CANCELED,
                                (String) null,
                                runId,
                                1,
                                802L,
                                "uuid-worker-1",
                                late987),
                        false,
                        false);
        Assertions.assertEquals(
                TaskStatusAckResponse.SampleAck.STALE_EXECUTION, lateAck.getSampleAck());
    }

    @Test
    public void testPeriodicBackupUpdateFeedsHandoverAndArchiveWhenWorkerCrashes() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();
        IMap<Object, Object> groupMap = instance.getMap(Constant.IMAP_METRICS_GROUP_STATE);

        long jobId = 9204L;
        String runId = "run-e2e-periodic-backup";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        long t0 = System.currentTimeMillis();
        registerRunOwner(coordinator.getJobHistoryService(), jobId, runId, t0);
        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        archiveCoordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                archiveCoordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 901L, "worker-A", t0 + 60_000L, t0, true));

        // Publish periodic backup publishSeq=2 (600 rows); older publishSeq=1 must be rejected.
        TerminalMetricsSummary backup600 =
                buildTaggedSummary(
                        "bk-600", loc, "worker-A", "10.0.0.1:5801", 600L, MetricsQuality.BACKUP);
        TerminalMetricsSummary olderBackup400 =
                buildTaggedSummary(
                        "bk-400", loc, "worker-A", "10.0.0.1:5801", 400L, MetricsQuality.BACKUP);
        Assertions.assertEquals(
                GroupStateEntryProcessor.Outcome.APPLIED,
                groupMap.executeOnKey(
                        new GroupStateRecord.Key(runId, loc),
                        GroupStateEntryProcessor.updateBackup(1, 901L, 2L, backup600)));
        Assertions.assertEquals(
                GroupStateEntryProcessor.Outcome.ALREADY_APPLIED,
                groupMap.executeOnKey(
                        new GroupStateRecord.Key(runId, loc),
                        GroupStateEntryProcessor.updateBackup(1, 901L, 1L, olderBackup400)));
        GroupStateRecord afterStaleBackup =
                (GroupStateRecord) groupMap.get(new GroupStateRecord.Key(runId, loc));
        Assertions.assertEquals("bk-600", afterStaleBackup.getLatestBackupSummary().getSampleId());

        // Worker A crashes abruptly (NO terminal sample sent for attempt 1).
        // Redeploy to Worker B (attempt 2, executionId=902) hands over 600 from periodic backup!
        Assertions.assertTrue(
                archiveCoordinator.replaceGroupExecutionWithHandover(
                        runId,
                        1,
                        loc,
                        2L,
                        1,
                        901L,
                        2,
                        902L,
                        "worker-B",
                        t0 + 90_000L,
                        t0 + 2_000L));

        // Worker B processes 30 more rows and finishes cleanly.
        TerminalMetricsSummary final30 =
                buildTaggedSummary(
                        "s-30", loc, "worker-B", "10.0.0.2:5801", 30L, MetricsQuality.COMPLETE);
        TaskStatusAckResponse ack2 =
                coordinator.handleTaskStatusNotification(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.FINISHED,
                                (String) null,
                                runId,
                                2,
                                902L,
                                "worker-B",
                                final30),
                        true,
                        false);
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ack2.getSampleAck());

        PipelineHistoryRecord history =
                archiveCoordinator.archivePipeline(runId, 1, "FINISHED", t0 + 3_000L);
        Assertions.assertNotNull(history);
        Assertions.assertEquals(MetricsQuality.PARTIAL, history.getQuality());
        JobMetrics metrics = MetricsArchiveCoordinator.toJobMetrics(history);
        List<Measurement> counts = metrics.get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, counts.size());
        Assertions.assertEquals(630L, ((Number) counts.get(0).value()).longValue());
    }

    @Test
    public void testMultiPipelineConcurrentHistoryWriteAndStaleRunGuardAfterSavepointResubmit()
            throws Exception {
        JobHistoryService historyService = server.getCoordinatorService().getJobHistoryService();
        long jobId = 9301L;
        TaskGroupLocation p1Loc = new TaskGroupLocation(jobId, 1, 1);
        TaskGroupLocation p2Loc = new TaskGroupLocation(jobId, 2, 1);

        JobMetrics p1Metrics =
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(
                                RawJobMetrics.of(
                                        buildTaggedSummary(
                                                        "mp-p1",
                                                        p1Loc,
                                                        "w1",
                                                        "10.0.0.1:5801",
                                                        111L,
                                                        MetricsQuality.COMPLETE)
                                                .getCompressedMetricsBlob())));
        JobMetrics p2Metrics =
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(
                                RawJobMetrics.of(
                                        buildTaggedSummary(
                                                        "mp-p2",
                                                        p2Loc,
                                                        "w2",
                                                        "10.0.0.2:5801",
                                                        222L,
                                                        MetricsQuality.COMPLETE)
                                                .getCompressedMetricsBlob())));

        registerRunOwner(historyService, jobId, "run-1", 1_000L);

        // Concurrent P1 and P2 writes into JobHistoryService MUST NOT lose either pipeline's
        // metrics.
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            CountDownLatch gate = new CountDownLatch(1);
            Future<Boolean> f1 =
                    pool.submit(
                            () -> {
                                gate.await();
                                return historyService.storeRunMetricsIfLatest(
                                        jobId, "run-1", 1_000L, p1Metrics, false);
                            });
            Future<Boolean> f2 =
                    pool.submit(
                            () -> {
                                gate.await();
                                return historyService.storeRunMetricsIfLatest(
                                        jobId, "run-1", 1_000L, p2Metrics, false);
                            });
            gate.countDown();
            Assertions.assertTrue(f1.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(f2.get(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }

        JobMetrics merged = historyService.getJobMetrics(jobId);
        Assertions.assertNotNull(merged);
        Map<String, Long> byPipeline =
                merged.get(MetricNames.SINK_WRITE_COUNT).stream()
                        .collect(
                                Collectors.toMap(
                                        m -> m.tag(MetricTags.PIPELINE_ID),
                                        m -> ((Number) m.value()).longValue()));
        Assertions.assertEquals(Long.valueOf(111L), byPipeline.get("1"));
        Assertions.assertEquals(Long.valueOf(222L), byPipeline.get("2"));

        // Savepoint re-submission registers new run-2 under the SAME jobId.
        registerRunOwner(historyService, jobId, "run-2", 500L);
        JobMetrics run2Metrics =
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(
                                RawJobMetrics.of(
                                        buildTaggedSummary(
                                                        "mp-run2",
                                                        p1Loc,
                                                        "w3",
                                                        "10.0.0.3:5801",
                                                        555L,
                                                        MetricsQuality.COMPLETE)
                                                .getCompressedMetricsBlob())));
        Assertions.assertTrue(
                historyService.storeRunMetricsIfLatest(jobId, "run-2", 2_000L, run2Metrics, true));

        // Delayed write from superseded run-1 MUST be rejected and MUST NOT overwrite run-2's 555!
        Assertions.assertFalse(
                historyService.storeRunMetricsIfLatest(jobId, "run-1", 9_999L, p1Metrics, true));
        List<Measurement> afterStaleAttempt =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, afterStaleAttempt.size());
        Assertions.assertEquals(555L, ((Number) afterStaleAttempt.get(0).value()).longValue());
    }

    @Test
    public void recoveredCountersContributeOnlyNewRowsToBackupAndTerminal() throws Exception {
        for (long inherited : new long[] {600, 580, 0}) {
            TaskGroupLocation group = new TaskGroupLocation(9600L + inherited, 1, 1);
            TaskLocation location = new TaskLocation(group, 1L, 0);
            String name = MetricNames.SINK_WRITE_COUNT;
            if (inherited > 0) {
                SeaTunnelMetricsContext old = new SeaTunnelMetricsContext();
                old.counter(name).inc(inherited);
                old.counter(name + "#orders").inc(inherited);
                server.getEngineContext()
                        .getStateStores()
                        .metricsSnapshotStore()
                        .put(location, old);
            }
            CoordinatorTask task =
                    Mockito.mock(
                            CoordinatorTask.class,
                            Mockito.withSettings()
                                    .useConstructor(group.getJobId(), location)
                                    .defaultAnswer(Mockito.CALLS_REAL_METHODS));
            task.setTaskExecutionContext(
                    new TaskExecutionContext(
                            task,
                            (NodeEngineImpl) nodeEngine,
                            server.getEngineContext(),
                            server.getTaskExecutionService()));
            task.init();
            task.getMetricsContext().counter(name).inc(30);
            task.getMetricsContext().counter(name + "#orders").inc(30);
            TaskGroupDefaultImpl tasks =
                    new TaskGroupDefaultImpl(group, "restored", Collections.singletonList(task));
            TerminalMetricsSummary backup =
                    TerminalMetricsSnapshotBuilder.buildBackup(
                            "run", 2, 902L, tasks, null, 1, 100, 65536);
            TerminalMetricsSummary terminal =
                    TerminalMetricsSnapshotBuilder.build(
                            "run", 2, 902L, tasks, null, 2, 200, false, null, 65536);
            Assertions.assertEquals(
                    inherited + 30, task.getMetricsContext().counter(name).getCount());
            for (TerminalMetricsSummary summary : Arrays.asList(backup, terminal)) {
                JobMetrics measured =
                        JobMetricsUtil.toJobMetrics(
                                Collections.singletonList(
                                        RawJobMetrics.of(summary.getCompressedMetricsBlob())));
                Assertions.assertEquals(30L, measured.get(name).get(0).value());
                Assertions.assertEquals(30L, measured.get(name + "#orders").get(0).value());
            }
        }
    }

    @Test
    public void emptyCommittedArchivePreservesOnlyItsOwnObservations() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archive = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService history = coordinator.getJobHistoryService();
        long jobId = 9511L;
        long now = System.currentTimeMillis();
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        for (String run : new String[] {"first", "second"}) {
            registerRunOwner(history, jobId, run, now);
            archive.registerRun(run, jobId, Collections.singletonList(1), 1L, null);
            archive.authorizePipelineDispatch(run, jobId, 1, 1L, Collections.singleton(loc), false);
            if ("first".equals(run)) {
                TerminalMetricsSummary observed =
                        buildTaggedSummary(
                                "observed", loc, "worker", "host", 987L, MetricsQuality.COMPLETE);
                history.projectRunMetrics(
                        jobId,
                        run,
                        JobMetricsUtil.toJobMetrics(
                                Collections.singletonList(
                                        RawJobMetrics.of(observed.getCompressedMetricsBlob()))),
                        false);
            }
            archive.markJobTerminal(run, "CANCELED", now, 1000L, 120000L, 300000L, null);
            archive.archivePipeline(run, 1, "CANCELED", now + 61000);
            RunArchiveRecord committed = archive.tryPublishJobCommit(run, now + 61000);
            Assertions.assertEquals(RunArchiveRecord.Status.READY, committed.getStatus());
            coordinator.syncCommittedRunToJobHistory(committed);
            List<Measurement> values =
                    history.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
            if ("first".equals(run)) {
                Assertions.assertEquals(1, values.size());
                Assertions.assertEquals(987L, values.get(0).value());
            } else {
                Assertions.assertTrue(values.isEmpty());
            }
        }
    }

    @Test
    public void committedBackupCannotRegressAnObservedTerminalCount() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archive = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService history = coordinator.getJobHistoryService();
        long jobId = 9512L;
        long now = System.currentTimeMillis();
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        String run = "observed-newer-than-backup";
        registerRunOwner(history, jobId, run, now);
        archive.registerRun(run, jobId, Collections.singletonList(1), 1L, null);
        archive.authorizePipelineDispatch(run, jobId, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                archive.authorizeAndPrepareAttempt(
                        run, 1, loc, 1, 1, 901L, "w", now + 60000, now, true));
        TerminalMetricsSummary backup =
                buildTaggedSummary("backup", loc, "w", "host", 980L, MetricsQuality.BACKUP);
        instance.getMap(Constant.IMAP_METRICS_GROUP_STATE)
                .executeOnKey(
                        new GroupStateRecord.Key(run, loc),
                        GroupStateEntryProcessor.updateBackup(1, 901L, 1, backup));
        TerminalMetricsSummary observed =
                buildTaggedSummary("observed", loc, "w", "host", 987L, MetricsQuality.COMPLETE);
        history.projectRunMetrics(
                jobId,
                run,
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(
                                RawJobMetrics.of(observed.getCompressedMetricsBlob()))),
                false);
        registerRunOwner(history, jobId, run, now);
        archive.markJobTerminal(run, "CANCELED", now, 1000L, 120000L, 300000L, null);
        PipelineHistoryRecord decided = archive.archivePipeline(run, 1, "CANCELED", now + 61000);
        Assertions.assertEquals(MetricsQuality.BACKUP, decided.getQuality());
        coordinator.syncCommittedRunToJobHistory(archive.tryPublishJobCommit(run, now + 61000));
        Assertions.assertEquals(
                987L,
                history.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT).get(0).value());
    }

    @Test
    public void pipelineTotalReplacesTaskDetailsAndExplicitZeroWins() {
        String name = MetricNames.SINK_WRITE_COUNT;
        HashMap<String, String> tags = new HashMap<>();
        tags.put(MetricTags.PIPELINE_ID, "1");
        Measurement total = Measurement.of(name, 300L, 1L, new HashMap<>(tags));
        tags.put(MetricTags.TASK_ID, "1");
        Measurement first = Measurement.of(name, 100L, 1L, new HashMap<>(tags));
        tags.put(MetricTags.TASK_ID, "2");
        Measurement second = Measurement.of(name, 200L, 1L, tags);
        JobMetrics observed =
                JobMetrics.of(Collections.singletonMap(name, Arrays.asList(first, second)));
        JobMetrics compact =
                JobMetrics.of(Collections.singletonMap(name, Collections.singletonList(total)));
        JobMetrics result =
                MetricsArchiveCoordinator.projectHistory(
                        observed, compact, Collections.singletonMap("1", MetricsQuality.PARTIAL));
        Assertions.assertEquals(Collections.singletonList(total), result.get(name));
        JobMetrics zero =
                JobMetrics.of(
                        Collections.singletonMap(
                                name,
                                Collections.singletonList(Measurement.of(name, 0L, 2L, tags))));
        JobMetrics finished =
                MetricsArchiveCoordinator.projectHistory(
                        observed, zero, Collections.singletonMap("1", MetricsQuality.COMPLETE));
        Assertions.assertEquals(
                100L,
                finished.get(name).stream().mapToLong(m -> ((Number) m.value()).longValue()).sum());
    }

    @Test
    public void endObservationUpdatesOnlyTheActiveBackupBeforeMixedCommit() {
        MetricsArchiveCoordinator archive =
                server.getCoordinatorService().getMetricsArchiveCoordinator();
        long now = System.currentTimeMillis();
        String run = "mixed-end";
        TaskGroupLocation first = new TaskGroupLocation(9513L, 1, 1);
        TaskGroupLocation other = new TaskGroupLocation(9513L, 1, 2);
        registerRunOwner(server.getCoordinatorService().getJobHistoryService(), 9513L, run, now);
        archive.registerRun(run, 9513L, Collections.singletonList(1), 1L, null);
        archive.authorizePipelineDispatch(
                run, 9513L, 1, 1L, new HashSet<>(Arrays.asList(first, other)), false);
        for (TaskGroupLocation loc : Arrays.asList(first, other)) {
            Assertions.assertTrue(
                    archive.authorizeAndPrepareAttempt(
                            run, 1, loc, 1, 1, 901L, "w", now + 60000, now, true));
        }
        IMap<Object, Object> groups = instance.getMap(Constant.IMAP_METRICS_GROUP_STATE);
        groups.executeOnKey(
                new GroupStateRecord.Key(run, first),
                GroupStateEntryProcessor.updateBackup(
                        1,
                        901L,
                        1,
                        buildTaggedSummary(
                                "base", first, "w", "host", 600L, MetricsQuality.BACKUP)));
        Assertions.assertTrue(
                archive.replaceGroupExecutionWithHandover(
                        run, 1, first, 2, 1, 901L, 2, 902L, "b", now + 60000, now));
        TerminalMetricsSummary stale =
                buildTaggedSummary(
                        TerminalMetricsSnapshotBuilder.buildSampleId(run, first, 1, 901L),
                        first,
                        "w",
                        "host",
                        999L,
                        MetricsQuality.BACKUP);
        Assertions.assertTrue(
                archive.recordEndObservations(run, Collections.singletonMap(first, stale))
                        .isEmpty());
        TerminalMetricsSummary current =
                buildTaggedSummary(
                        TerminalMetricsSnapshotBuilder.buildSampleId(run, first, 2, 902L),
                        first,
                        "b",
                        "host2",
                        30L,
                        MetricsQuality.BACKUP);
        JobMetrics observed =
                JobMetricsUtil.toJobMetrics(
                        archive.recordEndObservations(
                                run, Collections.singletonMap(first, current)));
        Assertions.assertEquals(630L, observed.get(MetricNames.SINK_WRITE_COUNT).get(0).value());
        groups.executeOnKey(
                new ExecutionReceiptRecord.Key(run, other, 1),
                ExecutionReceiptEntryProcessor.acceptSample(
                        901L,
                        buildTaggedSummary(
                                "other", other, "w", "host", 10L, MetricsQuality.COMPLETE)));
        archive.markJobTerminal(run, "FINISHED", now, 1000L, 120000L, 300000L, null);
        PipelineHistoryRecord decided = archive.archivePipeline(run, 1, "FINISHED", now + 61000);
        Assertions.assertEquals(MetricsQuality.PARTIAL, decided.getQuality());
        Assertions.assertEquals(
                640L,
                MetricsArchiveCoordinator.toJobMetrics(decided).get(MetricNames.SINK_WRITE_COUNT)
                        .stream()
                        .mapToLong(m -> ((Number) m.value()).longValue())
                        .sum());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void oneUnavailableGroupDoesNotAbortPipelineEndObservations() {
        String run = "backup-write-failure";
        TaskGroupLocation first = new TaskGroupLocation(9514L, 1, 1);
        TaskGroupLocation second = new TaskGroupLocation(9514L, 1, 2);
        IMap<Object, Object> groups = instance.getMap("fallible-groups");
        IMap<Object, Object> failing =
                Mockito.mock(IMap.class, AdditionalAnswers.delegatesTo(groups));
        MetricsArchiveCoordinator archive =
                new MetricsArchiveCoordinator(
                        instance.getMap("fallible-run"),
                        failing,
                        instance.getMap("fallible-pipeline"),
                        instance.getMap("fallible-savepoint"));
        archive.registerRun(run, 9514L, Collections.singletonList(1), 1L, null);
        archive.authorizePipelineDispatch(
                run, 9514L, 1, 1L, new HashSet<>(Arrays.asList(first, second)), false);
        Map<TaskGroupLocation, TerminalMetricsSummary> observations = new LinkedHashMap<>();
        for (TaskGroupLocation loc : Arrays.asList(first, second)) {
            Assertions.assertTrue(
                    archive.authorizeAndPrepareAttempt(
                            run, 1, loc, 1, 1, 901L, "w", 20000L, 10000L, true));
            observations.put(
                    loc,
                    buildTaggedSummary(
                            TerminalMetricsSnapshotBuilder.buildSampleId(run, loc, 1, 901L),
                            loc,
                            "w",
                            "host",
                            10L,
                            MetricsQuality.BACKUP));
        }
        Mockito.doThrow(new IllegalStateException("backup update unavailable"))
                .when(failing)
                .executeOnKey(
                        Mockito.eq(new GroupStateRecord.Key(run, first)),
                        Mockito.any(GroupStateEntryProcessor.class));
        Assertions.assertEquals(1, archive.recordEndObservations(run, observations).size());
        Assertions.assertNull(archive.getGroupState(run, first).getLatestBackupSummary());
        Assertions.assertNotNull(archive.getGroupState(run, second).getLatestBackupSummary());
    }

    @Test
    public void incompleteRegistrationIsReclaimedWithoutClosingLiveJobs() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archive = coordinator.getMetricsArchiveCoordinator();
        long now = System.currentTimeMillis();
        String orphan = "failed-registration";
        String live = "queued-live";
        long job = 9543L;
        archive.registerRun(orphan, job, Arrays.asList(1, 2), 1L, null);
        instance.getMap(Constant.IMAP_METRICS_PIPELINE_ARCHIVE)
                .delete(new PipelineHistoryRecord.Key(orphan, 2));
        registerRunOwner(coordinator.getJobHistoryService(), job, live, now);
        archive.registerRun(live, job, Collections.singletonList(1), 1L, null);
        coordinator.processMetricsArchiveBackgroundSweep(now);
        Assertions.assertNotEquals(
                RunArchiveRecord.Status.ACTIVE, archive.getRunArchive(orphan).getStatus());
        Assertions.assertEquals(
                RunArchiveRecord.Status.ACTIVE, archive.getRunArchive(live).getStatus());
        Assertions.assertTrue(coordinator.getJobHistoryService().isLatestMetricsRun(job, live));
    }

    private static TerminalMetricsSummary buildTaggedSummary(
            String sampleId,
            TaskGroupLocation loc,
            String memberUuid,
            String address,
            long sinkCount,
            MetricsQuality quality) {
        MetricDescriptor descriptor =
                DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER
                        .get()
                        .withTag(MetricTags.JOB_ID, String.valueOf(loc.getJobId()))
                        .withTag(MetricTags.PIPELINE_ID, String.valueOf(loc.getPipelineId()))
                        .withTag(MetricTags.TASK_GROUP_ID, String.valueOf(loc.getTaskGroupId()))
                        .withTag(MetricTags.TASK_GROUP_LOCATION, loc.toString())
                        .withTag(MetricTags.TASK_ID, "100")
                        .withTag(MetricTags.MEMBER, memberUuid)
                        .withTag(MetricTags.ADDRESS, address)
                        .withMetric(MetricNames.SINK_WRITE_COUNT)
                        .withUnit(ProbeUnit.COUNT);
        MetricsCompressor compressor = new MetricsCompressor();
        compressor.addLong(descriptor, sinkCount);
        byte[] blob = compressor.getBlobAndReset();
        String fp =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        sampleId, quality, null, false, 0, blob);
        return new TerminalMetricsSummary(
                TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                sampleId,
                fp,
                System.currentTimeMillis(),
                1L,
                quality,
                null,
                false,
                0,
                blob);
    }
}
