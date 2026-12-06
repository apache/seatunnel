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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.map.IMap;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Tests for Phase 1 dual-channel acknowledgement routing, stale execution rejection without slot
 * release, late sample acceptance after JobMaster exit or same-jobId re-submission, and
 * interrupt-isolated selective channel retries in {@link TerminalStatusReporter}.
 */
public class DualAckNotificationRoutingTest
        extends AbstractSeaTunnelServerTest<DualAckNotificationRoutingTest> {

    @Test
    public void testStaleExecutionRejectedWithoutChangingStateOrReleasingNewAttemptSlot()
            throws Exception {
        long jobId = 7001L;
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);

        IMap<Object, Object> stateMap = instance.getMap("test_pv_state_" + jobId);
        IMap<Object, Long[]> tsMap = instance.getMap("test_pv_ts_" + jobId);
        FlakeIdGenerator idGen = instance.getFlakeIdGenerator("test_pv_id_" + jobId);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("stale-guard-job");
        JobImmutableInformation jobImmutableInformation =
                Mockito.mock(JobImmutableInformation.class);
        Mockito.when(jobImmutableInformation.getJobId()).thenReturn(jobId);
        Mockito.when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(location, "group-1", Collections.emptyList());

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
        vertex.setJobRunId("run-alpha");
        vertex.startPhysicalVertex();

        // Attempt 1 generated and marked RUNNING.
        TaskGroupImmutableInformation attempt1 = vertex.getTaskGroupImmutableInformation();
        Assertions.assertEquals(1, attempt1.getAttemptSeq());
        Assertions.assertEquals("run-alpha", attempt1.getJobRunId());
        vertex.updateTaskState(ExecutionState.RUNNING);

        // Simulate failure & reset, then attempt 2 generated (attemptSeq must increment to 2).
        Assertions.assertEquals(
                TaskStatusStateAck.APPLIED,
                vertex.applyTerminalStateFromExecutionService(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FAILED,
                                "attempt1_boom",
                                "run-alpha",
                                attempt1.getAttemptSeq(),
                                attempt1.getExecutionId(),
                                "worker-1",
                                null)));
        vertex.reset();
        vertex.initStateFuture();
        vertex.startPhysicalVertex();

        TaskGroupImmutableInformation attempt2 = vertex.getTaskGroupImmutableInformation();
        Assertions.assertEquals(2, attempt2.getAttemptSeq());
        Assertions.assertNotEquals(attempt1.getExecutionId(), attempt2.getExecutionId());
        vertex.updateTaskState(ExecutionState.RUNNING);

        // Wire vertex inside a spied JobMaster to verify slot release behavior.
        JobMaster jobMaster = Mockito.mock(JobMaster.class, Mockito.CALLS_REAL_METHODS);
        jobMaster.setJobRunId("run-alpha");
        SubPlan subPlan = Mockito.mock(SubPlan.class);
        Mockito.when(subPlan.getPipelineLocation()).thenReturn(pipelineLocation);
        Mockito.when(subPlan.getCoordinatorVertexList()).thenReturn(Collections.emptyList());
        Mockito.when(subPlan.getPhysicalVertexList()).thenReturn(Collections.singletonList(vertex));
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        Mockito.when(physicalPlan.getPipelineList()).thenReturn(Collections.singletonList(subPlan));
        setField(jobMaster, "physicalPlan", physicalPlan);
        setField(jobMaster, "jobId", jobId);
        Mockito.doNothing().when(jobMaster).releaseTaskGroupResource(Mockito.any(), Mockito.any());

        // Late terminal report from attempt 1 (executionId=attempt1) must be STALE_EXECUTION and
        // must NOT transition attempt 2 or release attempt 2's slot.
        TaskStatusStateAck staleAck =
                jobMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.CANCELED,
                                (String) null,
                                "run-alpha",
                                attempt1.getAttemptSeq(),
                                attempt1.getExecutionId(),
                                "worker-1",
                                null));
        Assertions.assertEquals(TaskStatusStateAck.STALE_EXECUTION, staleAck);
        Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
        Mockito.verify(jobMaster, Mockito.never())
                .releaseTaskGroupResource(pipelineLocation, location);

        // Active attempt 2 report is APPLIED and releases the slot exactly once.
        TaskStatusStateAck activeAck =
                jobMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FINISHED,
                                (String) null,
                                "run-alpha",
                                attempt2.getAttemptSeq(),
                                attempt2.getExecutionId(),
                                "worker-2",
                                null));
        Assertions.assertEquals(TaskStatusStateAck.APPLIED, activeAck);
        Assertions.assertEquals(ExecutionState.FINISHED, vertex.getExecutionState());
        Mockito.verify(jobMaster, Mockito.times(1))
                .releaseTaskGroupResource(pipelineLocation, location);

        // Duplicate delivery of attempt 2 returns ALREADY_APPLIED without double-releasing slot.
        TaskStatusStateAck dupAck =
                jobMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FINISHED,
                                (String) null,
                                "run-alpha",
                                attempt2.getAttemptSeq(),
                                attempt2.getExecutionId(),
                                "worker-2",
                                null));
        Assertions.assertEquals(TaskStatusStateAck.ALREADY_APPLIED, dupAck);
        Mockito.verify(jobMaster, Mockito.times(1))
                .releaseTaskGroupResource(pipelineLocation, location);
    }

    @Test
    public void testCoordinatorAcceptsLateSampleAfterJobMasterExitAndNewSameJobIdRun()
            throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long sharedJobId = 8001L;
        TaskGroupLocation location = new TaskGroupLocation(sharedJobId, 1, 1);

        // Pre-create Receipt for old run "run-old" (attemptSeq=1, executionId=101).
        IMap<Object, Object> groupStateMap = instance.getMap(Constant.IMAP_METRICS_GROUP_STATE);
        ExecutionReceiptKey oldReceiptKey = new ExecutionReceiptKey("run-old", location, 1);
        long now = System.currentTimeMillis();
        Assertions.assertEquals(
                InitExecutionReceiptEntryProcessor.Result.CREATED,
                groupStateMap.executeOnKey(
                        oldReceiptKey,
                        new InitExecutionReceiptEntryProcessor(
                                101L, "worker-old", now + 60_000L, now)));

        // Install a brand-new active JobMaster for the SAME jobId under "run-new".
        JobMaster newRunJobMaster = Mockito.mock(JobMaster.class, Mockito.CALLS_REAL_METHODS);
        newRunJobMaster.setJobRunId("run-new");
        setField(newRunJobMaster, "jobId", sharedJobId);
        @SuppressWarnings("unchecked")
        Map<Long, JobMaster> runningJobMasterMap =
                (Map<Long, JobMaster>) getField(coordinator, "runningJobMasterMap");
        runningJobMasterMap.put(sharedJobId, newRunJobMaster);

        try {
            // Delayed worker from "run-old" reports final 987 metrics sample.
            byte[] blob987 = "rows=987".getBytes(StandardCharsets.UTF_8);
            String sampleId =
                    TerminalMetricsSnapshotBuilder.buildSampleId("run-old", location, 1, 101L);
            String fp =
                    TerminalMetricsSnapshotBuilder.computeFingerprint(
                            sampleId, MetricsQuality.COMPLETE, null, false, 0, blob987);
            TerminalMetricsSummary summary987 =
                    new TerminalMetricsSummary(
                            TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                            sampleId,
                            fp,
                            now,
                            1L,
                            MetricsQuality.COMPLETE,
                            null,
                            false,
                            0,
                            blob987);
            TaskExecutionState lateReport =
                    new TaskExecutionState(
                            location,
                            ExecutionState.CANCELED,
                            (String) null,
                            "run-old",
                            1,
                            101L,
                            "worker-old",
                            summary987);

            TaskStatusAckResponse ack =
                    coordinator.handleTaskStatusNotification(lateReport, false, false);
            Assertions.assertEquals(TaskStatusStateAck.STALE_EXECUTION, ack.getStateAck());
            Assertions.assertEquals(TaskStatusSampleAck.ACCEPTED, ack.getSampleAck());

            ExecutionReceiptRecord persisted =
                    (ExecutionReceiptRecord) groupStateMap.get(oldReceiptKey);
            Assertions.assertNotNull(persisted);
            Assertions.assertNotNull(persisted.getTerminalSummary());
            Assertions.assertArrayEquals(
                    blob987, persisted.getTerminalSummary().getCompressedMetricsBlob());

            // Also verify behavior after JobMaster completely exits (no entry in
            // runningJobMasterMap): retrying sample returns ALREADY_RECORDED and state returns
            // terminal ACK without throwing JobNotFoundException.
            runningJobMasterMap.remove(sharedJobId);
            TaskStatusAckResponse retryAck =
                    coordinator.handleTaskStatusNotification(lateReport, false, false);
            Assertions.assertTrue(retryAck.getStateAck().isTerminal());
            Assertions.assertEquals(TaskStatusSampleAck.ALREADY_RECORDED, retryAck.getSampleAck());
        } finally {
            runningJobMasterMap.remove(sharedJobId);
            groupStateMap.remove(oldReceiptKey);
        }
    }

    @Test
    public void testTerminalStatusReporterRetriesOnlyUnackedChannelAndFreesSampleMemory()
            throws Exception {
        TaskGroupLocation location = new TaskGroupLocation(9001L, 1, 1);
        byte[] payload = new byte[4096];
        TerminalMetricsSummary summary =
                new TerminalMetricsSummary(
                        1,
                        "sample-retry-1",
                        TerminalMetricsSnapshotBuilder.computeFingerprint(
                                "sample-retry-1", MetricsQuality.COMPLETE, null, false, 0, payload),
                        System.currentTimeMillis(),
                        1L,
                        MetricsQuality.COMPLETE,
                        null,
                        false,
                        0,
                        payload);
        TaskExecutionState state =
                new TaskExecutionState(
                        location,
                        ExecutionState.FINISHED,
                        (String) null,
                        "run-reporter",
                        1,
                        901L,
                        "member-1",
                        summary);

        AtomicInteger calls = new AtomicInteger(0);
        List<Boolean> seenHasSummary = new CopyOnWriteArrayList<>();
        List<Boolean> seenSampleDelivered = new CopyOnWriteArrayList<>();
        CountDownLatch sampleSettledLatch = new CountDownLatch(1);
        CountDownLatch allDoneLatch = new CountDownLatch(1);

        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "test-worker",
                        (loc, st, stateDelivered, sampleDelivered) -> {
                            int attempt = calls.incrementAndGet();
                            seenHasSummary.add(st.getTerminalMetricsSummary() != null);
                            seenSampleDelivered.add(sampleDelivered);
                            if (attempt == 1) {
                                // First RPC: sample accepted, state must retry later.
                                return new TaskStatusAckResponse(
                                        TaskStatusStateAck.RETRY_LATER,
                                        TaskStatusSampleAck.ACCEPTED,
                                        null);
                            }
                            allDoneLatch.countDown();
                            return new TaskStatusAckResponse(
                                    TaskStatusStateAck.APPLIED,
                                    TaskStatusSampleAck.ALREADY_RECORDED,
                                    null);
                        },
                        16,
                        64 * 1024L,
                        10L,
                        50L);

        try {
            reporter.submit(location, state, sampleSettledLatch::countDown);
            Assertions.assertTrue(
                    sampleSettledLatch.await(5, TimeUnit.SECONDS),
                    "Sample settlement callback must run immediately after ACCEPTED");
            Assertions.assertTrue(
                    allDoneLatch.await(5, TimeUnit.SECONDS),
                    "State retry must complete after RETRY_LATER");

            // Poll briefly for pending map removal after second response returns.
            long deadline = System.currentTimeMillis() + 3000L;
            while (reporter.getPendingCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10L);
            }
            Assertions.assertEquals(0, reporter.getPendingCount());
            Assertions.assertEquals(0L, reporter.getPendingSampleBytes());
            Assertions.assertEquals(2, calls.get());
            Assertions.assertEquals(Boolean.TRUE, seenHasSummary.get(0));
            Assertions.assertEquals(Boolean.FALSE, seenSampleDelivered.get(0));
            // Second attempt must omit sample payload and flag sampleDelivered=true.
            Assertions.assertEquals(Boolean.FALSE, seenHasSummary.get(1));
            Assertions.assertEquals(Boolean.TRUE, seenSampleDelivered.get(1));
        } finally {
            reporter.shutdown();
        }
    }

    @Test
    public void testTerminalStatusReporterPrioritizesStateWhenSampleBudgetExceeded()
            throws Exception {
        TaskGroupLocation location = new TaskGroupLocation(9002L, 1, 1);
        byte[] largePayload = new byte[8192];
        TerminalMetricsSummary summary =
                new TerminalMetricsSummary(
                        1,
                        "sample-budget-1",
                        TerminalMetricsSnapshotBuilder.computeFingerprint(
                                "sample-budget-1",
                                MetricsQuality.COMPLETE,
                                null,
                                false,
                                0,
                                largePayload),
                        System.currentTimeMillis(),
                        1L,
                        MetricsQuality.COMPLETE,
                        null,
                        false,
                        0,
                        largePayload);
        TaskExecutionState state =
                new TaskExecutionState(
                        location,
                        ExecutionState.FINISHED,
                        (String) null,
                        "run-budget",
                        1,
                        902L,
                        "member-1",
                        summary);

        CountDownLatch deliveredLatch = new CountDownLatch(1);
        List<Boolean> receivedSummaryFlags = new CopyOnWriteArrayList<>();

        // Configure 1024-byte ceiling (< 8192 payload): sample is dropped locally while state still
        // delivers immediately.
        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "budget-worker",
                        (loc, st, stateDelivered, sampleDelivered) -> {
                            receivedSummaryFlags.add(st.getTerminalMetricsSummary() != null);
                            deliveredLatch.countDown();
                            return new TaskStatusAckResponse(
                                    TaskStatusStateAck.APPLIED,
                                    TaskStatusSampleAck.ALREADY_RECORDED,
                                    null);
                        },
                        16,
                        1024L,
                        10L,
                        50L);
        try {
            reporter.submit(location, state, null);
            Assertions.assertTrue(deliveredLatch.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(Collections.singletonList(Boolean.FALSE), receivedSummaryFlags);
            Assertions.assertEquals(0L, reporter.getPendingSampleBytes());
        } finally {
            reporter.shutdown();
        }
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Class<?> clazz = target.getClass();
        while (clazz != null) {
            try {
                Field field = clazz.getDeclaredField(fieldName);
                field.setAccessible(true);
                field.set(target, value);
                return;
            } catch (NoSuchFieldException ignored) {
                clazz = clazz.getSuperclass();
            }
        }
        throw new NoSuchFieldException(fieldName);
    }

    private static Object getField(Object target, String fieldName) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
    }
}
