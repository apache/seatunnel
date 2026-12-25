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
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineExecutionState;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.map.IMap;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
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
 * closed idle source reader.
 */
class SubPlanTest extends AbstractSeaTunnelServerTest<SubPlanTest> {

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

    @Test
    void shouldIgnoreStaleTransitionsWhileRestoreBackoffIsInFlight() throws Exception {
        ExecutorService executorService = Executors.newCachedThreadPool();
        JobMaster jobMaster = mock(JobMaster.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        when(jobMaster.isNeedRestore()).thenReturn(true);

        SubPlan subPlan =
                newSubPlan(executorService, Collections.emptyList(), Collections.emptyList(), 5);
        subPlan.setJobMaster(jobMaster);
        subPlan.updatePipelineState(PipelineStatus.FAILED);
        Future<?> restoreTask = executorService.submit(subPlan::startSubPlanStateProcess);
        try {
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> subPlan.getRestoreBackoffEntryNanos() > 0);
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());
            Assertions.assertEquals(PipelineStatus.CREATED, subPlan.getPipelineState());

            subPlan.updatePipelineState(PipelineStatus.FAILING);
            subPlan.updatePipelineState(PipelineStatus.FAILED);
            subPlan.updatePipelineState(PipelineStatus.FINISHED);

            Assertions.assertEquals(
                    PipelineStatus.CREATED,
                    subPlan.getPipelineState(),
                    "stale transitions from the previous attempt must not overwrite the in-flight"
                            + " restore");
            Assertions.assertEquals(
                    1,
                    subPlan.getPipelineRestoreNum(),
                    "the restore must not be prepared twice during its backoff");
        } finally {
            subPlan.stopSubPlanStateProcess();
            restoreTask.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldDeferStartupSchedulingWhileRestoreBackoffIsInFlight() throws Exception {
        ExecutorService executorService = Executors.newCachedThreadPool();
        JobMaster jobMaster = mock(JobMaster.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        when(jobMaster.isNeedRestore()).thenReturn(true);

        SubPlan subPlan =
                newSubPlan(executorService, Collections.emptyList(), Collections.emptyList(), 3600);
        subPlan.setJobMaster(jobMaster);
        subPlan.updatePipelineState(PipelineStatus.FAILED);
        Future<?> restoreTask = executorService.submit(subPlan::startSubPlanStateProcess);
        try {
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> subPlan.getRestoreBackoffEntryNanos() > 0);
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());
            Assertions.assertEquals(PipelineStatus.CREATED, subPlan.getPipelineState());

            // PhysicalPlan.stateProcess() starts CREATED pipelines whenever the plan is started
            // again, such as after a master failover. It must not let that startup race ahead of
            // the restore waiter that still owns this pipeline.
            subPlan.startSubPlanStateProcess();
            Assertions.assertEquals(
                    PipelineStatus.CREATED,
                    subPlan.getPipelineState(),
                    "plan startup must not schedule the pipeline while its restore backoff is in"
                            + " flight");

            // Keep the backoff parked until the guard assertion is complete, then interrupt the
            // waiting restore explicitly instead of depending on wall-clock expiry to release it.
            restoreTask.cancel(true);
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> PipelineStatus.RUNNING.equals(subPlan.getPipelineState()));
        } finally {
            subPlan.stopSubPlanStateProcess();
            restoreTask.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldAcceptFailureAfterCancelingWhileRestoreBackoffIsInFlight() throws Exception {
        ExecutorService executorService = Executors.newCachedThreadPool();
        JobMaster jobMaster = mock(JobMaster.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        when(jobMaster.isNeedRestore()).thenReturn(true);

        SubPlan subPlan =
                newSubPlan(executorService, Collections.emptyList(), Collections.emptyList(), 5);
        subPlan.setJobMaster(jobMaster);
        subPlan.updatePipelineState(PipelineStatus.FAILED);
        Future<?> restoreTask = executorService.submit(subPlan::startSubPlanStateProcess);
        try {
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> subPlan.getRestoreBackoffEntryNanos() > 0);

            // A checkpoint error can leave the reset pipeline CANCELING while the restore
            // backoff is still in flight. The FAILED transition that follows is the terminal
            // outcome of that cancellation, not a stale transition from the old attempt.
            subPlan.updatePipelineState(PipelineStatus.CANCELING);
            subPlan.updatePipelineState(PipelineStatus.FAILED);

            Assertions.assertEquals(
                    PipelineStatus.FAILED,
                    subPlan.getPipelineState(),
                    "a FAILED transition after CANCELING must not be ignored as stale");
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());
        } finally {
            subPlan.stopSubPlanStateProcess();
            restoreTask.cancel(true);
            executorService.shutdownNow();
        }
    }

    @Test
    void shouldFinishTerminalBookkeepingWhenCancellationWinsDuringRestoreBackoff()
            throws Exception {
        ExecutorService executorService = Executors.newCachedThreadPool();
        JobMaster jobMaster = mock(JobMaster.class);
        CheckpointManager checkpointManager = mock(CheckpointManager.class);
        PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
        when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
        when(jobMaster.getPhysicalPlan()).thenReturn(physicalPlan);
        when(jobMaster.isNeedRestore()).thenReturn(true);
        CompletableFuture<Void> checkpointEndFuture = new CompletableFuture<>();
        checkpointEndFuture.complete(null);
        when(checkpointManager.listenPipeline(anyInt(), any(PipelineStatus.class)))
                .thenReturn(checkpointEndFuture);

        SubPlan subPlan =
                newSubPlan(executorService, Collections.emptyList(), Collections.emptyList(), 5);
        subPlan.setJobMaster(jobMaster);
        PassiveCompletableFuture<PipelineExecutionState> pipelineFuture = subPlan.initStateFuture();
        subPlan.updatePipelineState(PipelineStatus.FAILED);
        Future<?> restoreTask = executorService.submit(subPlan::startSubPlanStateProcess);
        try {
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> subPlan.getRestoreBackoffEntryNanos() > 0);
            Assertions.assertEquals(1, subPlan.getPipelineRestoreNum());

            subPlan.markCancelRequested();
            subPlan.updatePipelineState(PipelineStatus.CANCELED);

            PipelineExecutionState terminalState = pipelineFuture.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(PipelineStatus.CANCELED, terminalState.getPipelineStatus());
            Assertions.assertEquals(
                    1,
                    subPlan.getPipelineRestoreNum(),
                    "cancellation during the backoff must not prepare another restore");
            restoreTask.get(5, TimeUnit.SECONDS);
        } finally {
            restoreTask.cancel(true);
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

    private SubPlan newSubPlan(
            ExecutorService executorService,
            List<PhysicalVertex> physicalVertexList,
            List<PhysicalVertex> coordinatorVertexList) {
        return newSubPlan(executorService, physicalVertexList, coordinatorVertexList, 0);
    }

    private SubPlan newSubPlan(
            ExecutorService executorService,
            List<PhysicalVertex> physicalVertexList,
            List<PhysicalVertex> coordinatorVertexList,
            int restoreIntervalSeconds) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("test");
        // Most tests do not exercise the restore backoff; the backoff tests pass a positive
        // interval explicitly so they can re-enter the state machine while awaitRestoreBackoff
        // has released the monitor.
        jobConfig
                .getEnvOptions()
                .put(EnvCommonOptions.JOB_RETRY_INTERVAL_SECONDS.key(), restoreIntervalSeconds);

        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(1L);
        when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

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
