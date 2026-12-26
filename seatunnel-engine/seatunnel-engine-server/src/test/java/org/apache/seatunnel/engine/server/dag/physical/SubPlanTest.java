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

package org.apache.seatunnel.engine.server.dag.physical;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.map.IMap;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Covers checkpoint coordinator restore decisions for running pipelines with an intentionally
 * closed idle source reader, the restore-cause retention and the terminal state a rejected
 * replacement admission must publish.
 */
class SubPlanTest extends AbstractSeaTunnelServerTest<SubPlanTest> {

    /**
     * Default {@code job.retry.times} of the fixture. A capacity-rejected restore has to consume
     * one restore round per attempt instead of ending the pipeline after the in-place admission
     * loop.
     */
    private static final int MAX_RESTORE_ATTEMPTS_WITH_CAPACITY_REJECTION = 3;

    @Test
    void shouldKeepCheckpointCoordinatorStartedWithFinishedIdlePhysicalTask() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, idleReader),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, true);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldResetCheckpointCoordinatorWithFinishedNonIdlePhysicalTask() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex finishedTransform = mockPhysicalVertex(ExecutionState.FINISHED);
        when(finishedTransform.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(false);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, finishedTransform),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, false);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldRejectFailedPhysicalTaskDuringRunningRestore() {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);

        PhysicalVertex coordinator = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex incrementalReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex failedReader = mockPhysicalVertex(ExecutionState.FAILED);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Arrays.asList(incrementalReader, failedReader),
                            Collections.singletonList(coordinator));

            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.RUNNING);
            subPlan.restorePipelineState();

            verify(checkpointManager).reportedPipelineRunning(1, false);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldTreatUnknownCoordinatorStateAsNotStarted() {
        PhysicalVertex coordinator = mockPhysicalVertex(null);
        PhysicalVertex runningReader = mockPhysicalVertex(ExecutionState.RUNNING);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(runningReader),
                            Collections.singletonList(coordinator));

            Assertions.assertFalse(subPlan.isCheckpointCoordinatorAlreadyStarted());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldOnlyTreatRunningOrRecoverableFinishedPhysicalVertexAsReady() {
        PhysicalVertex runningReader = mockPhysicalVertex(ExecutionState.RUNNING);
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);
        PhysicalVertex finishedTransform = mockPhysicalVertex(ExecutionState.FINISHED);
        when(finishedTransform.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(false);
        PhysicalVertex failedReader = mockPhysicalVertex(ExecutionState.FAILED);

        Assertions.assertTrue(SubPlan.isRecoverableRunningState(runningReader));
        Assertions.assertTrue(SubPlan.isRecoverableRunningState(idleReader));
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(finishedTransform));
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(failedReader));
    }

    @Test
    void shouldReadPhysicalStateOnceAndRejectFinishedCoordinator() {
        PhysicalVertex idleReader = mockPhysicalVertex(ExecutionState.FINISHED);
        when(idleReader.getExecutionState())
                .thenReturn(ExecutionState.FINISHED, ExecutionState.FAILED);
        when(idleReader.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED))
                .thenReturn(true);
        Assertions.assertTrue(SubPlan.isRecoverableRunningState(idleReader));
        verify(idleReader, times(1)).getExecutionState();

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.RUNNING)),
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FINISHED)));
            Assertions.assertFalse(subPlan.isCheckpointCoordinatorAlreadyStarted());
        } finally {
            executorService.shutdownNow();
        }
        Assertions.assertFalse(SubPlan.isRecoverableRunningState(mockPhysicalVertex(null)));
    }

    @Test
    void shouldRetainWhyEachEarlierRunEnded() {
        // errorByPhysicalVertex holds only the current attempt and is replaced on every restore,
        // so a pipeline that has restarted repeatedly otherwise reports a restore count with no
        // reason attached. These exercise the retention directly: driving a real restore needs a
        // live JobMaster and checkpoint manager, which would test those rather than this.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FAILED)),
                            Collections.emptyList());

            Assertions.assertTrue(subPlan.getRestoreCauses().isEmpty());

            subPlan.retainRestoreCause(1, "java.net.ConnectException: Connection refused");
            subPlan.retainRestoreCause(2, "java.net.ConnectException: Connection refused");

            List<String> causes = subPlan.getRestoreCauses();
            Assertions.assertEquals(2, causes.size());
            Assertions.assertTrue(causes.get(0).startsWith("restore 1: "));
            Assertions.assertTrue(causes.get(0).contains("Connection refused"));
            Assertions.assertTrue(causes.get(1).startsWith("restore 2: "));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldRecordARestoreWithNoErrorRatherThanOmitIt() {
        // "restarted and we do not know why" is a different and more alarming state than
        // "restarted because the sink refused the connection"; dropping it hides the difference.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FAILED)),
                            Collections.emptyList());

            subPlan.retainRestoreCause(1, null);
            subPlan.retainRestoreCause(2, "   ");

            List<String> causes = subPlan.getRestoreCauses();
            Assertions.assertEquals(2, causes.size());
            causes.forEach(
                    cause ->
                            Assertions.assertTrue(
                                    cause.contains("no error was recorded"),
                                    "unexpected placeholder: " + cause));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldBoundTheRetainedCausesAndTruncateLongOnes() {
        // job.retry.times already bounds how many restores happen, but it is user-configurable,
        // so the list is capped independently and each entry is truncated.
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FAILED)),
                            Collections.emptyList());

            StringBuilder huge = new StringBuilder();
            for (int i = 0; i < 5000; i++) {
                huge.append('x');
            }
            for (int attempt = 1; attempt <= 40; attempt++) {
                subPlan.retainRestoreCause(attempt, huge.toString());
            }

            List<String> causes = subPlan.getRestoreCauses();
            Assertions.assertEquals(16, causes.size(), "retained causes should be capped");
            // The oldest were dropped, so the newest attempt must still be present.
            Assertions.assertTrue(causes.get(causes.size() - 1).startsWith("restore 40: "));
            causes.forEach(
                    cause ->
                            Assertions.assertTrue(
                                    cause.length() < 2200,
                                    "cause was not truncated: " + cause.length()));
            Assertions.assertTrue(causes.get(0).contains("(truncated)"));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldReturnACopyOfTheRetainedCauses() {
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FAILED)),
                            Collections.emptyList());
            subPlan.retainRestoreCause(1, "boom");

            subPlan.getRestoreCauses().clear();

            Assertions.assertEquals(1, subPlan.getRestoreCauses().size());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldCaptureTheRealErrorWhenARestoreIsPrepared() throws Exception {
        // The tests above call retainRestoreCause directly, which proves the retention works but
        // not that anything calls it. This drives prepareRestorePipeline instead.
        //
        // The mocked plan forwards addPipelineEndCallback to initStateFuture the way PhysicalPlan
        // does, because that is the call which replaces errorByPhysicalVertex. With a plain mock
        // the callback does nothing, so moving the capture below it would still pass here while
        // in production every entry would become the placeholder. Wiring it up means this covers
        // the reordering as well as the deletion.
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        doAnswer(
                        invocation -> {
                            ((SubPlan) invocation.getArgument(0)).initStateFuture();
                            return null;
                        })
                .when(physicalPlan)
                .addPipelineEndCallback(any(SubPlan.class));

        PhysicalVertex vertex = mockPhysicalVertex(ExecutionState.FAILED);
        when(vertex.initStateFuture())
                .thenReturn(new PassiveCompletableFuture<>(new CompletableFuture<>()));

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(vertex),
                            Collections.emptyList());
            subPlan.setJobMaster(jobMaster);
            subPlan.setCurrPipelineStatus(PipelineStatus.FAILED);

            String failure = "java.sql.SQLException: Access denied for user 'etl'@'10.0.1.7'";
            setErrorByPhysicalVertex(subPlan, failure);

            // A false return means reset() threw and the catch branch ran, which would let a
            // broken restore path look like a successful capture.
            Assertions.assertTrue(
                    invokePrepareRestorePipeline(subPlan), "prepareRestorePipeline failed");

            List<String> causes = subPlan.getRestoreCauses();
            Assertions.assertEquals(1, causes.size(), "the restore cause was not captured");
            Assertions.assertTrue(
                    causes.get(0).contains("Access denied for user"),
                    "captured the placeholder instead of the real error: " + causes.get(0));
            Assertions.assertTrue(causes.get(0).startsWith("restore 1: "));
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Seed the field a failing PhysicalVertex would have set. Reflection is used only to stand in
     * for that callback; the behaviour under test is reached through the real method below.
     */
    @SuppressWarnings("unchecked")
    private static void setErrorByPhysicalVertex(SubPlan subPlan, String message) throws Exception {
        Field field = SubPlan.class.getDeclaredField("errorByPhysicalVertex");
        field.setAccessible(true);
        ((AtomicReference<String>) field.get(subPlan)).set(message);
    }

    private static boolean invokePrepareRestorePipeline(SubPlan subPlan) throws Exception {
        Method method = SubPlan.class.getDeclaredMethod("prepareRestorePipeline");
        method.setAccessible(true);
        return (Boolean) method.invoke(subPlan);
    }

    /**
     * A rejected replacement admission must end the run in a terminal state, so the plan reports a
     * failed job instead of a finished one.
     *
     * <p>This is the reported defect: {@link SubPlan#prepareRestorePipeline()} resets the run to
     * {@code CREATED} and installs a new completion future, so completing that future with the
     * reset state made {@link PhysicalPlan} count the pipeline as finished and a single-pipeline
     * job report {@code FINISHED} even though its replacement slots were never admitted. The test
     * drives the real {@link SubPlan}, {@link PhysicalPlan} and job state transitions; only the
     * slot allocation is mocked, because making a real fixed-capacity cluster fail its ownership
     * write is a different test.
     */
    @Test
    void shouldEndJobAsFailedWhenRestoreAdmissionIsRejected() throws Exception {
        assertJobWithRejectedRestoreAdmission(
                false, JobMaster.PreApplyResult.OWNERSHIP_UNCONFIRMED, JobStatus.FAILED);
    }

    /**
     * A rejected replacement admission must not skip the configured restore budget: a capacity
     * shortfall is a temporary cluster property, so the pipeline has to wait {@code
     * job.retry.interval.seconds} and consume one of {@code job.retry.times} instead of ending
     * after the short in-place admission loop.
     */
    @Test
    void shouldConsumeTheConfiguredRestoreBudgetWhenReplacementCapacityIsRejected()
            throws Exception {
        assertJobWithRejectedRestoreAdmission(
                false, JobMaster.PreApplyResult.CAPACITY_REJECTED, JobStatus.FAILED);
    }

    /**
     * A capacity-rejected restore must actually wait {@code job.retry.interval.seconds} between
     * admission rounds, not merely count them. The first round resets the run to {@code CREATED}; a
     * later round that re-entered the reset would throw on the non-end state and skip the wait,
     * exhausting the remaining budget back-to-back. With a nonzero interval the gap between
     * consecutive admission attempts must therefore be at least the configured interval.
     */
    @Test
    void shouldWaitTheConfiguredIntervalBetweenCapacityRejectedRestoreRounds() throws Exception {
        List<Long> admissionAttemptNanos = new ArrayList<>();
        assertJobWithRejectedRestoreAdmission(
                false,
                JobMaster.PreApplyResult.CAPACITY_REJECTED,
                JobStatus.FAILED,
                1,
                admissionAttemptNanos);
        Assertions.assertEquals(
                MAX_RESTORE_ATTEMPTS_WITH_CAPACITY_REJECTION,
                admissionAttemptNanos.size(),
                "a capacity rejection must be retried once per configured restore round");
        long minGapNanos = TimeUnit.MILLISECONDS.toNanos(900);
        for (int i = 1; i < admissionAttemptNanos.size(); i++) {
            long gapNanos = admissionAttemptNanos.get(i) - admissionAttemptNanos.get(i - 1);
            Assertions.assertTrue(
                    gapNanos >= minGapNanos,
                    "a capacity-rejected restore round must wait job.retry.interval.seconds before"
                            + " the next admission, gap was "
                            + TimeUnit.NANOSECONDS.toMillis(gapNanos)
                            + "ms");
        }
    }

    /**
     * A cancellation that arrives while the replacement admission is pending must win over the
     * failure, exactly as it does for a worker failure: the job was asked to stop, so the rejected
     * run ends {@code CANCELED} instead of {@code FAILED}.
     */
    @Test
    void shouldEndJobAsCanceledWhenRestoreAdmissionIsRejectedAfterCancelRequest() throws Exception {
        assertJobWithRejectedRestoreAdmission(
                true, JobMaster.PreApplyResult.OWNERSHIP_UNCONFIRMED, JobStatus.CANCELED);
    }

    /**
     * An engine-driven stop cancels a run too, even when no cancellation reached the pipeline yet.
     */
    @Test
    void shouldTreatTheJobStateAsACancelOrStopRequest() {
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            SubPlan subPlan =
                    newSubPlan(
                            executorService,
                            Collections.singletonList(mockPhysicalVertex(ExecutionState.FAILED)),
                            Collections.emptyList());
            subPlan.setJobMaster(jobMaster);

            when(physicalPlan.getJobStatus()).thenReturn(JobStatus.RUNNING);
            Assertions.assertFalse(subPlan.isCancelOrStopRequested());
            when(physicalPlan.getJobStatus()).thenReturn(JobStatus.FAILING);
            Assertions.assertFalse(subPlan.isCancelOrStopRequested());
            when(physicalPlan.getJobStatus()).thenReturn(JobStatus.CANCELING);
            Assertions.assertTrue(subPlan.isCancelOrStopRequested());
            when(physicalPlan.getJobStatus()).thenReturn(JobStatus.CANCELED);
            Assertions.assertTrue(subPlan.isCancelOrStopRequested());

            // The request can reach the pipeline before the job state does; it must count as well.
            when(physicalPlan.getJobStatus()).thenReturn(JobStatus.RUNNING);
            subPlan.markCancelRequested();
            Assertions.assertTrue(subPlan.isCancelOrStopRequested());
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Runs a one-pipeline job whose failed pipeline prepares a restore and is then rejected by the
     * replacement admission, and checks the job and pipeline status the plan publishes.
     */
    private void assertJobWithRejectedRestoreAdmission(
            boolean cancelDuringAdmission,
            JobMaster.PreApplyResult rejection,
            JobStatus expectedJobStatus)
            throws Exception {
        assertJobWithRejectedRestoreAdmission(
                cancelDuringAdmission, rejection, expectedJobStatus, 0, null);
    }

    private void assertJobWithRejectedRestoreAdmission(
            boolean cancelDuringAdmission,
            JobMaster.PreApplyResult rejection,
            JobStatus expectedJobStatus,
            int retryIntervalSeconds,
            List<Long> admissionAttemptNanos)
            throws Exception {
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        CompletableFuture<Void> pipelineEndListen = new CompletableFuture<>();
        pipelineEndListen.complete(null);
        when(checkpointManager.listenPipeline(anyInt(), any())).thenReturn(pipelineEndListen);
        PassiveCompletableFuture<CheckpointCoordinatorState> canceledCheckpoint =
                new PassiveCompletableFuture<>(
                        CompletableFuture.<CheckpointCoordinatorState>completedFuture(null));
        when(checkpointManager.cancelCheckpoint(anyInt())).thenReturn(canceledCheckpoint);

        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        // A restore only happens while the job still wants to restore.
        when(jobMaster.isNeedRestore()).thenReturn(true);
        AtomicInteger admissionAttempts = new AtomicInteger();
        when(jobMaster.preApplyResourcesWithCause(any(SubPlan.class)))
                .thenAnswer(
                        invocation -> {
                            admissionAttempts.incrementAndGet();
                            if (admissionAttemptNanos != null) {
                                admissionAttemptNanos.add(System.nanoTime());
                            }
                            if (cancelDuringAdmission) {
                                // PhysicalPlan marks every pipeline cancel-requested before it
                                // starts the cancel, which can happen while this admission runs.
                                ((SubPlan) invocation.getArgument(0)).markCancelRequested();
                            }
                            return rejection;
                        });

        ExecutorService subPlanExecutor = Executors.newSingleThreadExecutor();
        ExecutorService planExecutor = Executors.newSingleThreadExecutor();
        try {
            when(jobMaster.getExecutorService()).thenReturn(planExecutor);

            JobImmutableInformation jobImmutableInformation =
                    newJobImmutableInformation(retryIntervalSeconds);
            PhysicalVertex vertex = mockPhysicalVertex(ExecutionState.FAILED);
            when(vertex.initStateFuture())
                    .thenReturn(new PassiveCompletableFuture<>(new CompletableFuture<>()));
            SubPlan subPlan =
                    newSubPlan(
                            subPlanExecutor,
                            Collections.singletonList(vertex),
                            Collections.emptyList(),
                            jobImmutableInformation);

            PhysicalPlan physicalPlan =
                    new PhysicalPlan(
                            Collections.singletonList(subPlan),
                            planExecutor,
                            jobImmutableInformation,
                            System.currentTimeMillis(),
                            nodeEngine
                                    .getHazelcastInstance()
                                    .getMap("sub-plan-test-job-state-" + UUID.randomUUID()),
                            nodeEngine
                                    .getHazelcastInstance()
                                    .getMap("sub-plan-test-job-timestamps-" + UUID.randomUUID()));
            physicalPlan.setJobMaster(jobMaster);
            when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
            // The run starts failed, which is the state the restore path under test is entered
            // from; a CREATED pipeline would be started as a fresh deployment instead.
            subPlan.setCurrPipelineStatus(PipelineStatus.FAILED);

            PassiveCompletableFuture<JobResult> jobFuture = physicalPlan.initStateFuture();
            physicalPlan.startJob();
            subPlan.startSubPlanStateProcess();

            JobResult result = jobFuture.get(60, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    expectedJobStatus,
                    result.getStatus(),
                    "a rejected replacement admission must not be reported as a finished job");
            Assertions.assertEquals(physicalPlan.getJobStatus(), result.getStatus());
            Assertions.assertTrue(
                    subPlan.getPipelineState().isEndState(),
                    "the pipeline must publish a terminal state, was "
                            + subPlan.getPipelineState());
            Assertions.assertTrue(
                    subPlan.getErrorByPhysicalVertex().get().contains("not restored"),
                    "the rejected admission must retain its error: "
                            + subPlan.getErrorByPhysicalVertex().get());
            if (rejection == JobMaster.PreApplyResult.CAPACITY_REJECTED) {
                // The default job.retry.times is 3, and every capacity rejection has to consume one
                // restore round instead of ending the pipeline after the in-place admission loop.
                Assertions.assertEquals(
                        MAX_RESTORE_ATTEMPTS_WITH_CAPACITY_REJECTION,
                        admissionAttempts.get(),
                        "a capacity rejection must be retried once per configured restore round");
                Assertions.assertEquals(
                        MAX_RESTORE_ATTEMPTS_WITH_CAPACITY_REJECTION,
                        subPlan.getPipelineRestoreNum(),
                        "a capacity rejection must consume the configured restore budget");
            }
        } finally {
            subPlanExecutor.shutdownNow();
            planExecutor.shutdownNow();
        }
    }

    private JobImmutableInformation newJobImmutableInformation() {
        return newJobImmutableInformation(0);
    }

    private JobImmutableInformation newJobImmutableInformation(int retryIntervalSeconds) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("test");
        jobConfig
                .getEnvOptions()
                .put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), retryIntervalSeconds);

        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(1L);
        when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);
        return jobImmutableInformation;
    }

    private SubPlan newSubPlan(
            ExecutorService executorService,
            List<PhysicalVertex> physicalVertexList,
            List<PhysicalVertex> coordinatorVertexList) {
        return newSubPlan(
                executorService,
                physicalVertexList,
                coordinatorVertexList,
                newJobImmutableInformation());
    }

    private SubPlan newSubPlan(
            ExecutorService executorService,
            List<PhysicalVertex> physicalVertexList,
            List<PhysicalVertex> coordinatorVertexList,
            JobImmutableInformation jobImmutableInformation) {
        // prepareRestorePipeline really sleeps for job.retry.interval.seconds, which defaults to
        // 3. Only the restore test reaches that sleep, but the whole class shares this factory and
        // no unit test should spend seconds waiting.
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("sub-plan-test-running-state-" + UUID.randomUUID());
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("sub-plan-test-state-timestamps-" + UUID.randomUUID());

        return new SubPlan(
                1,
                1,
                System.currentTimeMillis(),
                physicalVertexList,
                coordinatorVertexList,
                jobImmutableInformation,
                executorService,
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                Collections.emptyMap());
    }

    private PhysicalVertex mockPhysicalVertex(ExecutionState executionState) {
        PhysicalVertex physicalVertex = mock(PhysicalVertex.class);
        when(physicalVertex.getExecutionState()).thenReturn(executionState);
        return physicalVertex;
    }
}
