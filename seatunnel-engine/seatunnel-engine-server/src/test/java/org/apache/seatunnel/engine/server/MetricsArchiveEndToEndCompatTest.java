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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsArchiveCoordinator;
import org.apache.seatunnel.engine.server.metrics.archive.MetricsQuality;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusSampleAck;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSnapshotBuilder;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end Engine compatibility tests verifying that existing {@link
 * JobHistoryService#getJobMetrics(Long)} callers (REST/Client with zero external contract changes)
 * automatically observe accurate 101-to-102 cross-worker handover totals and force-stop late 987
 * terminal samples without double counting.
 */
public class MetricsArchiveEndToEndCompatTest
        extends AbstractSeaTunnelServerTest<MetricsArchiveEndToEndCompatTest> {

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

        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);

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
        PhysicalVertex vertex =
                new PhysicalVertex(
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

        // Attempt 1 prepared and deployed via PhysicalVertex.deployWithConsumer (first attempt).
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

        // Worker A reports 600 rows for attempt 1 and fails.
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
        Assertions.assertEquals(TaskStatusSampleAck.ACCEPTED, ack1.getSampleAck());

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

        // Attempt 2 on Worker B triggers automatic 101->102 handover inside PhysicalVertex.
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

        // Worker B reports 30 newly processed rows (different member & address tags!).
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
        Assertions.assertEquals(TaskStatusSampleAck.ACCEPTED, ack2.getSampleAck());

        // Archive pipeline & mirror to legacy JobHistoryService.
        long now = System.currentTimeMillis();
        PipelineHistoryRecord published =
                archiveCoordinator.archivePipeline(runId, 1, "FINISHED", now);
        Assertions.assertNotNull(published);
        Assertions.assertEquals(PipelineHistoryRecord.Status.READY, published.getStatus());

        JobMetrics legacyMetrics = MetricsArchiveCoordinator.toJobMetrics(published);
        Assertions.assertNotNull(legacyMetrics);
        historyService.storeFinishedPipelineMetrics(jobId, legacyMetrics);

        // Legacy getJobMetrics(jobId) sees a SINGLE merged entry of 630 (600 + 30) across Worker A
        // and Worker B.
        JobMetrics readBack = historyService.getJobMetrics(jobId);
        Assertions.assertNotNull(readBack);
        List<Measurement> sinkCounts = readBack.get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, sinkCounts.size());
        Assertions.assertEquals(630L, ((Number) sinkCounts.get(0).value()).longValue());
    }

    @Test
    public void testForceStopLate987SampleOverwritesLegacy980BackupWithoutDoubleCount() {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();
        JobHistoryService historyService = coordinator.getJobHistoryService();

        long jobId = 9202L;
        String runId = "run-e2e-force-stop";
        TaskGroupLocation loc = new TaskGroupLocation(jobId, 1, 1);
        long t0 = System.currentTimeMillis();

        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        archiveCoordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(loc), false);
        Assertions.assertTrue(
                archiveCoordinator.authorizeAndPrepareAttempt(
                        runId, 1, loc, 1L, 1, 801L, "uuid-worker-1", t0 + 60_000L, t0, true));

        // Seed legacy JobHistoryService with stale 980 periodic backup written before force-stop.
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
        historyService.storeFinishedPipelineMetrics(jobId, metrics980);
        Assertions.assertEquals(
                980L,
                ((Number)
                                historyService
                                        .getJobMetrics(jobId)
                                        .get(MetricNames.SINK_WRITE_COUNT)
                                        .get(0)
                                        .value())
                        .longValue());

        // JobMaster exited after force-stop; Run marked PENDING_COMMIT with T < B < W < H.
        archiveCoordinator.markJobTerminal(runId, "CANCELED", t0, 5_000L, 60_000L, 300_000L, null);

        // Late Worker delivers final 987 sample after JobMaster is gone.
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
        Assertions.assertEquals(TaskStatusSampleAck.ACCEPTED, ack.getSampleAck());
        Assertions.assertTrue(ack.getStateAck().isTerminal());

        // Background sweep archives pipeline, publishes jobCommitId, and overwrites legacy 980 with
        // 987.
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 1_000L);
        RunArchiveRecord runAfterSweep =
                (RunArchiveRecord) instance.getMap(Constant.IMAP_METRICS_RUN_ARCHIVE).get(runId);
        Assertions.assertEquals(RunArchiveRecord.Status.READY, runAfterSweep.getStatus());
        Assertions.assertNotNull(runAfterSweep.getJobCommitId());

        List<Measurement> counts =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, counts.size());
        Assertions.assertEquals(987L, ((Number) counts.get(0).value()).longValue());

        // Repeated background sweeps remain strictly idempotent (never double-count 987).
        coordinator.processMetricsArchiveBackgroundSweep(t0 + 2_000L);
        List<Measurement> countsAfterReplay =
                historyService.getJobMetrics(jobId).get(MetricNames.SINK_WRITE_COUNT);
        Assertions.assertEquals(1, countsAfterReplay.size());
        Assertions.assertEquals(987L, ((Number) countsAfterReplay.get(0).value()).longValue());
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
