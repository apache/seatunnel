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
import org.apache.seatunnel.engine.core.job.JobInfo;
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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.map.IMap;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.awaitility.Awaitility.await;

/**
 * Tests for dual-channel acknowledgement routing, active-master failover execution identity
 * restoration and slot protection, reset-window stale rejection, late sample acceptance after
 * JobMaster exit or same-jobId re-submission, and bounded atomic {@link TerminalStatusReporter}.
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
                TaskStatusAckResponse.StateAck.APPLIED,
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
        // Stale notification arriving in the reset window before next deploy MUST be rejected.
        Assertions.assertEquals(
                TaskStatusAckResponse.StateAck.STALE_EXECUTION,
                vertex.applyTerminalStateFromExecutionService(
                        new TaskExecutionState(
                                location,
                                ExecutionState.CANCELED,
                                (String) null,
                                "run-alpha",
                                attempt1.getAttemptSeq(),
                                attempt1.getExecutionId(),
                                "worker-1",
                                null)));
        Assertions.assertEquals(ExecutionState.CREATED, vertex.getExecutionState());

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
        SlotProfile allocation = Mockito.mock(SlotProfile.class);
        Mockito.doReturn(allocation).when(jobMaster).getOwnedSlotProfiles(location);
        Mockito.doNothing()
                .when(jobMaster)
                .releaseTaskGroupResource(Mockito.any(), Mockito.any(), Mockito.any());

        // Late terminal report from attempt 1 (executionId=attempt1) must be STALE_EXECUTION and
        // must NOT transition attempt 2 or release attempt 2's slot.
        TaskStatusAckResponse.StateAck staleAck =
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
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.STALE_EXECUTION, staleAck);
        Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
        Mockito.verify(jobMaster, Mockito.never())
                .releaseTaskGroupResource(pipelineLocation, location, allocation);

        // Active attempt 2 report is APPLIED and releases the slot exactly once.
        TaskStatusAckResponse.StateAck activeAck =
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
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.APPLIED, activeAck);
        Assertions.assertEquals(ExecutionState.FINISHED, vertex.getExecutionState());
        Mockito.verify(jobMaster, Mockito.times(1))
                .releaseTaskGroupResource(pipelineLocation, location, allocation);

        // Duplicate delivery of attempt 2 returns ALREADY_APPLIED without double-releasing slot.
        TaskStatusAckResponse.StateAck dupAck =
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
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.ALREADY_APPLIED, dupAck);
        Mockito.verify(jobMaster, Mockito.times(1))
                .releaseTaskGroupResource(pipelineLocation, location, allocation);
    }

    @Test
    public void testFailoverRestoresExecutionIdentityProtectsSlotAndAdvancesSeq() throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        MetricsArchiveCoordinator archiveCoordinator = coordinator.getMetricsArchiveCoordinator();

        long jobId = 7009L;
        String runId = "run-failover-identity";
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1);
        PipelineLocation pipelineLocation = new PipelineLocation(jobId, 1);
        long now = System.currentTimeMillis();

        // Populate distributed archive state as if old master ran attempt 1 (101) -> attempt 2
        // (102) and then failed over while attempt 2 is RUNNING.
        instance.getMap(Constant.IMAP_RUNNING_JOB_INFO).put(jobId, new JobInfo(now, null, runId));
        archiveCoordinator.registerRun(runId, jobId, Collections.singletonList(1), 1L, null);
        archiveCoordinator.authorizePipelineDispatch(
                runId, jobId, 1, 1L, Collections.singleton(location), false);
        Assertions.assertTrue(
                archiveCoordinator.authorizeAndPrepareAttempt(
                        runId, 1, location, 1L, 1, 101L, "worker-1", now + 60_000L, now, true));
        Assertions.assertTrue(
                archiveCoordinator.replaceGroupExecutionWithHandover(
                        runId,
                        1,
                        location,
                        2L,
                        1,
                        101L,
                        2,
                        102L,
                        "worker-2",
                        now + 90_000L,
                        now + 1_000L));

        IMap<Object, Object> stateMap = instance.getMap("test_fo_state_" + jobId);
        IMap<Object, Long[]> tsMap = instance.getMap("test_fo_ts_" + jobId);
        FlakeIdGenerator idGen = instance.getFlakeIdGenerator("test_fo_id_" + jobId);
        stateMap.put(location, ExecutionState.RUNNING);
        tsMap.put(location, new Long[ExecutionState.values().length]);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("failover-identity-job");
        JobImmutableInformation jobImmutableInformation =
                Mockito.mock(JobImmutableInformation.class);
        Mockito.when(jobImmutableInformation.getJobId()).thenReturn(jobId);
        Mockito.when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        // Fresh PhysicalVertex rebuilt by new master after failover (attemptSeq=0,
        // currentExecutionId=null initially).
        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(location, "group-fo", Collections.emptyList());
        PhysicalVertex rebuiltVertex =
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
                        now,
                        nodeEngine,
                        stateMap,
                        tsMap);

        JobMaster newMaster = Mockito.mock(JobMaster.class, Mockito.CALLS_REAL_METHODS);
        newMaster.setJobRunId(runId);
        setField(newMaster, "jobId", jobId);
        setField(newMaster, "seaTunnelServer", server);
        SubPlan subPlan = Mockito.mock(SubPlan.class);
        Mockito.when(subPlan.getPipelineLocation()).thenReturn(pipelineLocation);
        Mockito.when(subPlan.getCoordinatorVertexList()).thenReturn(Collections.emptyList());
        Mockito.when(subPlan.getPhysicalVertexList())
                .thenReturn(Collections.singletonList(rebuiltVertex));
        PhysicalPlan physicalPlan = Mockito.mock(PhysicalPlan.class);
        Mockito.when(physicalPlan.getPipelineList()).thenReturn(Collections.singletonList(subPlan));
        setField(newMaster, "physicalPlan", physicalPlan);
        SlotProfile allocation = Mockito.mock(SlotProfile.class);
        Mockito.doReturn(allocation).when(newMaster).getOwnedSlotProfiles(location);
        Mockito.doNothing()
                .when(newMaster)
                .releaseTaskGroupResource(Mockito.any(), Mockito.any(), Mockito.any());
        rebuiltVertex.setJobMaster(newMaster);
        rebuiltVertex.startPhysicalVertex();

        // Stale 101 arrives even before explicit restore -> lazy restore rebuilds 102 and rejects
        // 101 without touching RUNNING state or releasing slot!
        TaskStatusAckResponse.StateAck stale101 =
                newMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FAILED,
                                "stale_101",
                                runId,
                                1,
                                101L,
                                "worker-1",
                                null));
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.STALE_EXECUTION, stale101);
        Assertions.assertEquals(ExecutionState.RUNNING, rebuiltVertex.getExecutionState());
        Assertions.assertEquals(2, rebuiltVertex.getCurrentAttemptSeq());
        Assertions.assertEquals(Long.valueOf(102L), rebuiltVertex.getCurrentExecutionId());
        Mockito.verify(newMaster, Mockito.never())
                .releaseTaskGroupResource(pipelineLocation, location, allocation);

        // If runningJobStateIMap cannot commit the transition (e.g. missing key during transient
        // state), tryUpdateTaskState returns false -> RETRY_LATER and slot is NOT released.
        stateMap.remove(location);
        TaskStatusAckResponse.StateAck retryAck =
                newMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FINISHED,
                                (String) null,
                                runId,
                                2,
                                102L,
                                "worker-2",
                                null));
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.RETRY_LATER, retryAck);
        Mockito.verify(newMaster, Mockito.never())
                .releaseTaskGroupResource(pipelineLocation, location, allocation);

        // Restore RUNNING -> active 102 fails -> APPLIED and releases slot once.
        stateMap.put(location, ExecutionState.RUNNING);
        setField(rebuiltVertex, "currExecutionState", ExecutionState.RUNNING);
        TaskStatusAckResponse.StateAck active102 =
                newMaster.applyTaskExecutionState(
                        new TaskExecutionState(
                                location,
                                ExecutionState.FAILED,
                                "active_102_fail",
                                runId,
                                2,
                                102L,
                                "worker-2",
                                null));
        Assertions.assertEquals(TaskStatusAckResponse.StateAck.APPLIED, active102);
        Mockito.verify(newMaster, Mockito.times(1))
                .releaseTaskGroupResource(pipelineLocation, location, allocation);

        // Subsequent redeploy on the new master MUST advance attemptSeq to 3 (not restart from 1).
        rebuiltVertex.reset();
        rebuiltVertex.initStateFuture();
        rebuiltVertex.startPhysicalVertex();
        TaskGroupImmutableInformation attempt3 = rebuiltVertex.getTaskGroupImmutableInformation();
        Assertions.assertEquals(3, attempt3.getAttemptSeq());
    }

    @Test
    public void testCoordinatorAcceptsLateSampleAfterJobMasterExitAndNewSameJobIdRun()
            throws Exception {
        CoordinatorService coordinator = server.getCoordinatorService();
        long sharedJobId = 8001L;
        TaskGroupLocation location = new TaskGroupLocation(sharedJobId, 1, 1);

        // Pre-create Receipt for old run "run-old" (attemptSeq=1, executionId=101).
        IMap<Object, Object> groupStateMap = instance.getMap(Constant.IMAP_METRICS_GROUP_STATE);
        ExecutionReceiptRecord.Key oldReceiptKey =
                new ExecutionReceiptRecord.Key("run-old", location, 1);
        long now = System.currentTimeMillis();
        Assertions.assertEquals(
                ExecutionReceiptEntryProcessor.InitResult.CREATED,
                groupStateMap.executeOnKey(
                        oldReceiptKey,
                        ExecutionReceiptEntryProcessor.init(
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
            Assertions.assertEquals(
                    TaskStatusAckResponse.StateAck.STALE_EXECUTION, ack.getStateAck());
            Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ack.getSampleAck());

            ExecutionReceiptRecord persisted =
                    (ExecutionReceiptRecord) groupStateMap.get(oldReceiptKey);
            Assertions.assertNotNull(persisted);
            Assertions.assertNotNull(persisted.getTerminalSummary());
            Assertions.assertArrayEquals(
                    blob987, persisted.getTerminalSummary().getCompressedMetricsBlob());

            // Also verify behavior after JobMaster completely exits.
            runningJobMasterMap.remove(sharedJobId);
            TaskStatusAckResponse retryAck =
                    coordinator.handleTaskStatusNotification(lateReport, false, false);
            Assertions.assertTrue(retryAck.getStateAck().isTerminal());
            Assertions.assertEquals(
                    TaskStatusAckResponse.SampleAck.ALREADY_RECORDED, retryAck.getSampleAck());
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
        TerminalMetricsSummary summary = buildDummySummary("sample-retry-1", payload);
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
                                return new TaskStatusAckResponse(
                                        TaskStatusAckResponse.StateAck.RETRY_LATER,
                                        TaskStatusAckResponse.SampleAck.ACCEPTED,
                                        null);
                            }
                            allDoneLatch.countDown();
                            return new TaskStatusAckResponse(
                                    TaskStatusAckResponse.StateAck.APPLIED,
                                    TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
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

            long deadline = System.currentTimeMillis() + 3000L;
            while (reporter.getPendingCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(10L);
            }
            Assertions.assertEquals(0, reporter.getPendingCount());
            Assertions.assertEquals(0L, reporter.getPendingSampleBytes());
            Assertions.assertEquals(2, calls.get());
            Assertions.assertEquals(Boolean.TRUE, seenHasSummary.get(0));
            Assertions.assertEquals(Boolean.FALSE, seenSampleDelivered.get(0));
            Assertions.assertEquals(Boolean.FALSE, seenHasSummary.get(1));
            Assertions.assertEquals(Boolean.TRUE, seenSampleDelivered.get(1));
        } finally {
            reporter.shutdown();
        }
    }

    /** Pending metrics cannot prevent the next completed execution from delivering its state. */
    @Test
    public void testStateAdmissionIsReleasedWhileMetricsRetry() throws Exception {
        TaskGroupLocation first = new TaskGroupLocation(9410L, 1, 1);
        TaskGroupLocation second = new TaskGroupLocation(9410L, 1, 2);
        CountDownLatch firstStateSettled = new CountDownLatch(1);
        CountDownLatch secondStateDelivered = new CountDownLatch(1);
        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "bounded-state",
                        (location, state, stateDone, sampleDone) -> {
                            if (location.equals(second)) {
                                secondStateDelivered.countDown();
                            }
                            return new TaskStatusAckResponse(
                                    TaskStatusAckResponse.StateAck.APPLIED,
                                    location.equals(first)
                                            ? TaskStatusAckResponse.SampleAck.RETRY_LATER
                                            : TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
                                    null);
                        },
                        1,
                        64 * 1024,
                        25,
                        100);
        try {
            Assertions.assertTrue(reporter.tryReserveExecution());
            Assertions.assertFalse(reporter.tryReserveExecution());
            reporter.submit(
                    first,
                    new TaskExecutionState(
                            first,
                            ExecutionState.FINISHED,
                            (String) null,
                            "run",
                            1,
                            101L,
                            "worker",
                            buildDummySummary("first", new byte[8])),
                    null,
                    () -> {
                        reporter.releaseExecution();
                        firstStateSettled.countDown();
                    });
            Assertions.assertTrue(firstStateSettled.await(5, TimeUnit.SECONDS));
            Assertions.assertTrue(reporter.tryReserveExecution());
            reporter.submit(
                    second,
                    new TaskExecutionState(
                            second,
                            ExecutionState.FINISHED,
                            (String) null,
                            "run",
                            1,
                            102L,
                            "worker",
                            null),
                    null,
                    reporter::releaseExecution);
            Assertions.assertTrue(secondStateDelivered.await(5, TimeUnit.SECONDS));
        } finally {
            reporter.shutdown();
        }
    }

    @Test
    public void testTerminalStatusReporterPrioritizesStateWhenSampleBudgetExceeded()
            throws Exception {
        TaskGroupLocation location = new TaskGroupLocation(9002L, 1, 1);
        byte[] largePayload = new byte[8192];
        TerminalMetricsSummary summary = buildDummySummary("sample-budget-1", largePayload);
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

        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "budget-worker",
                        (loc, st, stateDelivered, sampleDelivered) -> {
                            receivedSummaryFlags.add(st.getTerminalMetricsSummary() != null);
                            deliveredLatch.countDown();
                            return new TaskStatusAckResponse(
                                    TaskStatusAckResponse.StateAck.APPLIED,
                                    TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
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

    @Test
    public void testTerminalStatusReporterAtomicByteBudgetAndStrictMaxPendingItemsCap()
            throws Exception {
        final long maxBytes = 10_000L;
        final int maxPendingItems = 8;
        final int totalSubmissions = 40;
        AtomicBoolean masterConnected = new AtomicBoolean(false);
        Set<Long> deliveredExecIds = ConcurrentHashMap.newKeySet();
        AtomicLong peakSampleBytes = new AtomicLong(0L);
        AtomicInteger peakPendingCount = new AtomicInteger(0);
        CountDownLatch allDelivered = new CountDownLatch(totalSubmissions);
        List<TaskExecutionState> rejected = new CopyOnWriteArrayList<>();
        WorkerDeploymentClaimRegistry claims = new WorkerDeploymentClaimRegistry("member-cap");

        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "cap-worker",
                        (loc, st, stateDelivered, sampleDelivered) -> {
                            if (!masterConnected.get()) {
                                return new TaskStatusAckResponse(
                                        TaskStatusAckResponse.StateAck.RETRY_LATER,
                                        TaskStatusAckResponse.SampleAck.RETRY_LATER,
                                        "disconnected");
                            }
                            if (deliveredExecIds.add(st.getExecutionId())) {
                                allDelivered.countDown();
                            }
                            return new TaskStatusAckResponse(
                                    TaskStatusAckResponse.StateAck.APPLIED,
                                    TaskStatusAckResponse.SampleAck.ACCEPTED,
                                    null);
                        },
                        maxPendingItems,
                        maxBytes,
                        15L,
                        40L);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < totalSubmissions; i++) {
                final int idx = i;
                futures.add(
                        pool.submit(
                                () -> {
                                    try {
                                        startGate.await();
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                    }
                                    TaskGroupLocation loc =
                                            new TaskGroupLocation(9500L + idx, 1, 1);
                                    byte[] payload = new byte[4096];
                                    TerminalMetricsSummary summary =
                                            buildDummySummary("cap-sample-" + idx, payload);
                                    TaskExecutionState st =
                                            new TaskExecutionState(
                                                    loc,
                                                    ExecutionState.FINISHED,
                                                    (String) null,
                                                    "run-cap",
                                                    1,
                                                    10_000L + idx,
                                                    "member-cap",
                                                    summary);
                                    if (idx < maxPendingItems) {
                                        claims.tryClaim(
                                                "run-cap",
                                                loc,
                                                1,
                                                st.getExecutionId(),
                                                "member-cap");
                                        claims.markExited("run-cap", loc, 1, st.getExecutionId());
                                        reporter.submitClaimed(st, claims);
                                    } else {
                                        try {
                                            reporter.submit(loc, st, null);
                                        } catch (RejectedExecutionException full) {
                                            rejected.add(st);
                                        }
                                    }
                                    peakSampleBytes.accumulateAndGet(
                                            reporter.getPendingSampleBytes(), Math::max);
                                    peakPendingCount.accumulateAndGet(
                                            reporter.getPendingCount(), Math::max);
                                }));
            }
            startGate.countDown();
            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }

            // While disconnected, active pending count MUST never exceed maxPendingItems and byte
            // usage MUST never exceed maxBytes (atomic CAS budget).
            Assertions.assertTrue(
                    peakPendingCount.get() <= maxPendingItems,
                    "Active pending count exceeded cap: " + peakPendingCount.get());
            Assertions.assertTrue(
                    reporter.getPendingCount() <= maxPendingItems,
                    "Current pending count exceeded cap: " + reporter.getPendingCount());
            Assertions.assertTrue(
                    peakSampleBytes.get() <= maxBytes,
                    "Byte budget exceeded cap: " + peakSampleBytes.get());
            // All active and overflow states have an owner. Further direct callers retain
            // their own states until admission succeeds, even if the outage is prolonged.
            Assertions.assertEquals(maxPendingItems, reporter.getPendingCount());
            Assertions.assertEquals(maxPendingItems, reporter.getOverflowCount());
            Assertions.assertEquals(totalSubmissions - 2 * maxPendingItems, rejected.size());
            Assertions.assertThrows(
                    RejectedExecutionException.class,
                    () ->
                            reporter.reserveUnclaimedExecution(
                                    rejected.get(0).getTaskGroupLocation()));

            masterConnected.set(true);
            for (TaskExecutionState state : rejected) {
                await().atMost(5, TimeUnit.SECONDS)
                        .ignoreException(RejectedExecutionException.class)
                        .untilAsserted(
                                () -> reporter.submit(state.getTaskGroupLocation(), state, null));
            }
            Assertions.assertTrue(
                    allDelivered.await(15, TimeUnit.SECONDS),
                    "All queued + overflow states must drain after reconnect, delivered="
                            + deliveredExecIds.size());
            long deadline = System.currentTimeMillis() + 5000L;
            while ((reporter.getPendingCount() > 0 || reporter.getOverflowCount() > 0)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(15L);
            }
            Assertions.assertEquals(0, reporter.getPendingCount());
            Assertions.assertEquals(0, reporter.getOverflowCount());
            Assertions.assertEquals(0L, reporter.getPendingSampleBytes());
        } finally {
            pool.shutdownNow();
            reporter.shutdown();
        }
    }

    @Test
    public void disconnectedWorkerDefersOnlyStatesOfOutstandingClaims() throws Exception {
        WorkerDeploymentClaimRegistry claims = new WorkerDeploymentClaimRegistry("worker");
        CountDownLatch unblock = new CountDownLatch(1);
        CountDownLatch drained = new CountDownLatch(1);
        Set<Long> delivered = ConcurrentHashMap.newKeySet();
        TerminalStatusReporter reporter =
                new TerminalStatusReporter(
                        "claims",
                        (loc, state, stateDone, sampleDone) -> {
                            if (!unblock.await(3, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("offline");
                            }
                            delivered.add(state.getExecutionId());
                            if (state.getExecutionId() == 3L
                                    && state.getTerminalMetricsSummary() == null) {
                                drained.countDown();
                            }
                            return new TaskStatusAckResponse(
                                    TaskStatusAckResponse.StateAck.APPLIED,
                                    TaskStatusAckResponse.SampleAck.ALREADY_RECORDED,
                                    null);
                        },
                        1,
                        4096,
                        25,
                        100);
        try {
            for (int i = 1; i <= 3; i++) {
                TaskGroupLocation loc = new TaskGroupLocation(9415L, 1, i);
                claims.tryClaim("run", loc, 1, i, "worker");
                claims.markExited("run", loc, 1, i);
                reporter.submitClaimed(
                        new TaskExecutionState(
                                loc,
                                ExecutionState.FINISHED,
                                (String) null,
                                "run",
                                1,
                                (long) i,
                                "worker",
                                buildDummySummary("sample-" + i, new byte[8])),
                        claims);
            }
            Assertions.assertEquals(1, reporter.getPendingCount());
            Assertions.assertEquals(0, reporter.getOverflowCount());
            claims.closeClaim("run", new TaskGroupLocation(9415L, 1, 2), 1, 2L, true);
            unblock.countDown();
            Assertions.assertTrue(drained.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(new HashSet<>(Arrays.asList(1L, 3L)), delivered);
        } finally {
            unblock.countDown();
            reporter.shutdown();
        }
    }

    private static TerminalMetricsSummary buildDummySummary(String sampleId, byte[] payload) {
        return new TerminalMetricsSummary(
                1,
                sampleId,
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        sampleId, MetricsQuality.COMPLETE, null, false, 0, payload),
                System.currentTimeMillis(),
                1L,
                MetricsQuality.COMPLETE,
                null,
                false,
                0,
                payload);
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
