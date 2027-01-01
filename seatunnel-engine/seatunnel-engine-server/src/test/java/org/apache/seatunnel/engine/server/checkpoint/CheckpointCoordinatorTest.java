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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.FinalCheckpointHandover.Entry;
import org.apache.seatunnel.engine.server.checkpoint.FinalCheckpointHandover.Phase;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.common.Constant.IMAP_RUNNING_JOB_STATE;

public class CheckpointCoordinatorTest
        extends AbstractSeaTunnelServerTest<CheckpointCoordinatorTest> {

    private CheckpointCoordinator takeoverCoordinator(
            IMap<Object, Object> map,
            SubPlan pipeline,
            TaskLocation source,
            ExecutorService executor) {
        CheckpointConfig config = new CheckpointConfig();
        config.setStorage(new CheckpointStorageConfig());
        CheckpointManager manager = Mockito.mock(CheckpointManager.class);
        Mockito.when(manager.isCurrentMaster()).thenReturn(true);
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(Set.of(source))
                        .startingSubtasks(Set.of(source))
                        .build();
        CheckpointCoordinator coordinator =
                Mockito.spy(
                        new CheckpointCoordinator(
                                manager,
                                Mockito.mock(CheckpointStorage.class),
                                config,
                                1L,
                                plan,
                                Mockito.mock(CheckpointIDCounter.class),
                                null,
                                executor,
                                map,
                                false,
                                null));
        coordinator.initializeHandover(pipeline, true);
        return coordinator;
    }

    @Test
    void finalReadyReportDuringRestoreIsMergedBeforeTrigger() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        IMap<Object, Object> map =
                nodeEngine.getHazelcastInstance().getMap("reset-" + UUID.randomUUID());
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:22"));
        TaskLocation source = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointCoordinator coordinator = takeoverCoordinator(map, pipeline, source, executor);
        try {
            FinalCheckpointHandover initial =
                    FinalCheckpointHandover.open(
                            coordinator.getHandoverKey(), map, pipeline, false);
            initial.started(initial.current());
            Assertions.assertFalse(coordinator.recoverFinalCheckpoint(pipeline, true));
            // Deliver the only report after the IMap read, before RESET clears transient state.
            Mockito.doAnswer(
                            invocation -> {
                                coordinator.readyToClose(source);
                                return invocation.callRealMethod();
                            })
                    .when(coordinator)
                    .cleanPendingCheckpoint(CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET);
            CompletableFuture<CheckpointBarrier> triggered = new CompletableFuture<>();
            Mockito.doAnswer(
                            call -> {
                                triggered.complete(call.getArgument(0));
                                return new InvocationFuture<?>[0];
                            })
                    .when(coordinator)
                    .triggerCheckpoint(Mockito.any());
            Mockito.doReturn(new InvocationFuture<?>[0])
                    .when(coordinator)
                    .notifyCheckpointCompleted(Mockito.any());
            coordinator.restoreCoordinator(true);
            CheckpointBarrier barrier = triggered.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    CheckpointType.COMPLETED_POINT_TYPE, barrier.getCheckpointType());
            CheckpointBarrier stale =
                    new CheckpointBarrier(
                            barrier.getId(),
                            barrier.getTimestamp() - 1,
                            barrier.getCheckpointType());
            TaskGroupLocation group = source.getTaskGroupLocation();
            Assertions.assertTrue(
                    FinalCheckpointHandover.acceptsBarrier(
                            map, group, 22L, barrier.getTimestamp()));
            Assertions.assertFalse(
                    FinalCheckpointHandover.acceptsBarrier(
                            map, group, 21L, barrier.getTimestamp()));
            Assertions.assertFalse(
                    FinalCheckpointHandover.acceptsBarrier(map, group, 22L, stale.getTimestamp()));
            coordinator.acknowledgeTask(
                    new TaskAcknowledgeOperation(source, stale, Collections.emptyList()));
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
            Assertions.assertEquals(
                    Phase.WAITING_ACK, new Entry(map.get(coordinator.getHandoverKey())).phase);
            coordinator.acknowledgeTask(
                    new TaskAcknowledgeOperation(source, barrier, Collections.emptyList()));
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FINISHED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .get(10, TimeUnit.SECONDS)
                            .getCheckpointCoordinatorStatus());
            Mockito.verify(coordinator).notifyCheckpointCompleted(Mockito.any());
            Assertions.assertFalse(
                    FinalCheckpointHandover.acceptsBarrier(
                            map, group, 22L, barrier.getTimestamp()));
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
            map.destroy();
        }
    }

    @Test
    void runningVerticesWithoutStartupConfirmationMustRestart() {
        ExecutorService executor = Executors.newCachedThreadPool();
        IMap<Object, Object> map =
                nodeEngine.getHazelcastInstance().getMap("start-" + UUID.randomUUID());
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:22"));
        TaskLocation source = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointCoordinator coordinator = takeoverCoordinator(map, pipeline, source, executor);
        try {
            FinalCheckpointHandover old =
                    FinalCheckpointHandover.open(
                            coordinator.getHandoverKey(), map, pipeline, false);
            coordinator.reportedTask(
                    new org.apache.seatunnel.engine.server.checkpoint.operation
                            .TaskReportStatusOperation(source, SeaTunnelTaskState.READY_START));
            Assertions.assertTrue(coordinator.recoverFinalCheckpoint(pipeline, true));
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .join()
                            .getCheckpointCoordinatorStatus());
            Assertions.assertFalse(coordinator.preventsRetry());
            Mockito.verify(pipeline).makePipelineFailing(Mockito.any());
            Mockito.verify(coordinator, Mockito.never()).notifyTaskStart();
            Assertions.assertThrows(IllegalStateException.class, () -> old.started(old.current()));
        } finally {
            executor.shutdownNow();
            map.destroy();
        }
    }

    @Test
    void cancellationReleasesBlockedCompletionBeforeLateWorkerResponse() throws Exception {
        verifyLateWorkerResponse(false);
        verifyLateWorkerResponse(true);
    }

    private void verifyLateWorkerResponse(boolean fail) throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        CountDownLatch release = new CountDownLatch(1);
        CheckpointCoordinator coordinator = Mockito.spy(buildMinimalCoordinator(executor));
        CompletableFuture<CheckpointBarrier> triggered = new CompletableFuture<>();
        CompletableFuture<InvocationFuture<?>> sent = new CompletableFuture<>();
        CompletableFuture<Void> returned = new CompletableFuture<>();
        Operation blocked =
                new Operation() {
                    @Override
                    public void run() throws Exception {
                        if (!release.await(30, TimeUnit.SECONDS)) {
                            throw new TimeoutException("Worker completion was not released");
                        }
                        if (fail) {
                            throw new IllegalStateException("Late worker failure");
                        }
                    }
                };
        Mockito.doAnswer(
                        call -> {
                            triggered.complete(call.getArgument(0));
                            return new InvocationFuture<?>[0];
                        })
                .when(coordinator)
                .triggerCheckpoint(Mockito.any());
        Mockito.doAnswer(
                        call -> {
                            InvocationFuture<?> response =
                                    nodeEngine
                                            .getOperationService()
                                            .createInvocationBuilder(
                                                    SeaTunnelServer.SERVICE_NAME,
                                                    blocked,
                                                    nodeEngine.getThisAddress())
                                            .setAsync()
                                            .invoke();
                            sent.complete(response);
                            return new InvocationFuture<?>[] {response};
                        })
                .when(coordinator)
                .notifyCheckpointCompleted(Mockito.any());
        Mockito.doAnswer(
                        call -> {
                            call.callRealMethod();
                            returned.complete(null);
                            return null;
                        })
                .when(coordinator)
                .completePendingCheckpoint(Mockito.any(), Mockito.any(), Mockito.any());
        try {
            coordinator.restoreCoordinator(true);
            CheckpointBarrier barrier = triggered.get(10, TimeUnit.SECONDS);
            TaskLocation source = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
            coordinator.acknowledgeTask(
                    new TaskAcknowledgeOperation(source, barrier, Collections.emptyList()));
            InvocationFuture<?> response = sent.get(10, TimeUnit.SECONDS);
            executor.submit(() -> coordinator.cancelCheckpoint().join()).get(5, TimeUnit.SECONDS);
            returned.get(5, TimeUnit.SECONDS);
            Assertions.assertFalse(response.isDone());
            coordinator.restoreCoordinator(false);
            release.countDown();
            if (fail) {
                Assertions.assertInstanceOf(
                        IllegalStateException.class,
                        Assertions.assertThrows(
                                        java.util.concurrent.ExecutionException.class,
                                        () -> response.get(5, TimeUnit.SECONDS))
                                .getCause());
            } else {
                response.get(5, TimeUnit.SECONDS);
            }
            Mockito.verify(coordinator, Mockito.never()).notifyCheckpointEnd(Mockito.any());
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
        } finally {
            release.countDown();
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
        }
    }

    @Test
    void completionFromBeforeResetCannotNotifyReplacementTasks() {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CheckpointCoordinator coordinator = Mockito.spy(buildMinimalCoordinator(executor));
        try {
            CompletableFuture<CheckpointCoordinatorState> before =
                    (CompletableFuture<CheckpointCoordinatorState>)
                            ReflectionUtils.getField(coordinator, "checkpointCoordinatorFuture")
                                    .orElseThrow();
            PendingCheckpoint pending =
                    new PendingCheckpoint(
                            1L,
                            1,
                            1L,
                            100L,
                            CheckpointType.CHECKPOINT_TYPE,
                            new HashSet<>(),
                            new HashMap<>(),
                            new HashMap<>());
            CompletedCheckpoint completed =
                    new CompletedCheckpoint(
                            1L,
                            1,
                            1L,
                            100L,
                            CheckpointType.CHECKPOINT_TYPE,
                            101L,
                            new HashMap<>(),
                            new HashMap<>());
            coordinator.cancelCheckpoint();
            coordinator.restoreCoordinator(false);
            Assertions.assertFalse(coordinator.notifyCompleted(before, pending, completed));
            coordinator.completePendingCheckpoint(before, pending, completed);
            Mockito.verify(coordinator, Mockito.never()).notifyCheckpointCompleted(Mockito.any());
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
        }
    }

    @Test
    void failedStartupInvalidationEndsTakeoverWithoutRetry() {
        ExecutorService executor = Executors.newCachedThreadPool();
        IMap<Object, Object> map =
                nodeEngine.getHazelcastInstance().getMap("invalidate-" + UUID.randomUUID());
        IMap<Object, Object> unreliable =
                Mockito.mock(IMap.class, org.mockito.AdditionalAnswers.delegatesTo(map));
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:22"));
        CheckpointCoordinator coordinator =
                takeoverCoordinator(
                        unreliable,
                        pipeline,
                        new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1),
                        executor);
        try {
            String key = coordinator.getHandoverKey();
            FinalCheckpointHandover.open(key, map, pipeline, false);
            Mockito.doAnswer(
                            call -> {
                                Object next = call.getArgument(2);
                                if (new Entry(next).phase == Phase.INVALID) {
                                    throw new IllegalStateException("cannot invalidate startup");
                                }
                                return map.replace(key, call.getArgument(1), next);
                            })
                    .when(unreliable)
                    .replace(Mockito.eq(key), Mockito.any(), Mockito.any());
            Assertions.assertTrue(coordinator.recoverFinalCheckpoint(pipeline, true));
            Assertions.assertTrue(coordinator.preventsRetry());
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .join()
                            .getCheckpointCoordinatorStatus());
            Mockito.verify(pipeline).makePipelineFailing(Mockito.any());
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
            map.destroy();
        }
    }

    @Test
    void recoveryFailureCannotStrandPipelineOrPermitBlindRetry() {
        ExecutorService executor = Executors.newCachedThreadPool();
        IMap<Object, Object> map = Mockito.mock(IMap.class);
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.getPipelineState()).thenReturn(PipelineStatus.RUNNING);
        CheckpointCoordinator coordinator =
                takeoverCoordinator(
                        map,
                        pipeline,
                        new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1),
                        executor);
        try {
            Mockito.when(map.get(coordinator.getHandoverKey()))
                    .thenThrow(new IllegalStateException("read timed out"));
            Assertions.assertTrue(coordinator.recoverFinalCheckpoint(pipeline, true));
            Assertions.assertTrue(coordinator.preventsRetry());
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .join()
                            .getCheckpointCoordinatorStatus());
            Mockito.verify(pipeline).makePipelineFailing(Mockito.any());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void uncertainCommitInCancelingPipelineOnlyHonorsJobCancellation() {
        for (JobStatus status : List.of(JobStatus.RUNNING, JobStatus.CANCELING)) {
            ExecutorService executor = Executors.newCachedThreadPool();
            IMap<Object, Object> map =
                    nodeEngine.getHazelcastInstance().getMap("cancel-" + UUID.randomUUID());
            SubPlan pipeline = Mockito.mock(SubPlan.class);
            Mockito.when(pipeline.getPipelineState()).thenReturn(PipelineStatus.CANCELING);
            Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:22"));
            CheckpointCoordinator coordinator =
                    takeoverCoordinator(
                            map,
                            pipeline,
                            new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1),
                            executor);
            try {
                map.put(1L, status);
                FinalCheckpointHandover old =
                        FinalCheckpointHandover.open(
                                coordinator.getHandoverKey(), map, pipeline, false);
                old.started(old.current());
                old.notifying(old.begin(old.current(), 100));
                Assertions.assertTrue(coordinator.recoverFinalCheckpoint(pipeline, true));
                CheckpointCoordinatorState result =
                        coordinator.waitCheckpointCoordinatorComplete().join();
                Assertions.assertTrue(coordinator.preventsRetry());
                Assertions.assertEquals(
                        status == JobStatus.CANCELING
                                ? CheckpointCoordinatorStatus.CANCELED
                                : CheckpointCoordinatorStatus.FAILED,
                        result.getCheckpointCoordinatorStatus());
                if (status == JobStatus.RUNNING) {
                    Assertions.assertTrue(result.getThrowableMsg().contains("Check sink commits"));
                }
            } finally {
                executor.shutdownNow();
                map.destroy();
            }
        }
    }

    @Test
    void finalBarrierFencesPreviousAttemptsEvenWhenClockMovesBack() {
        IMap<Object, Object> map = nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
        String key = "handover-" + UUID.randomUUID();
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:1", "2:2"));
        try {
            Assertions.assertNull(FinalCheckpointHandover.open(key, map, pipeline, true));
            FinalCheckpointHandover first = FinalCheckpointHandover.open(key, map, pipeline, false);
            first.started(first.current());
            Entry stale = first.begin(first.current(), 100);
            FinalCheckpointHandover second = FinalCheckpointHandover.open(key, map, pipeline, true);
            Assertions.assertEquals(Phase.INVALID, second.takeover());
            Assertions.assertNull(first.notifying(stale));
            second.reset();
            second.started(second.current());
            Entry retry = second.begin(second.current(), 99);
            Assertions.assertEquals(101, retry.timestamp);
            Entry notifying = second.notifying(retry);
            Assertions.assertNotNull(notifying);
            Assertions.assertNull(second.notifying(retry));
            FinalCheckpointHandover third = FinalCheckpointHandover.open(key, map, pipeline, true);
            Assertions.assertEquals(Phase.UNCERTAIN, third.takeover());
            Assertions.assertFalse(second.confirm(notifying));
            Assertions.assertTrue(third.preventsRetry());
            Assertions.assertThrows(IllegalStateException.class, third::reset);
            Assertions.assertEquals(
                    Phase.UNCERTAIN,
                    FinalCheckpointHandover.open(key, map, pipeline, true).takeover());
        } finally {
            map.remove(key);
        }
    }

    @Test
    void confirmedFinalBarrierRequiresEveryOriginalExecution() {
        IMap<Object, Object> map = nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
        String key = "handover-" + UUID.randomUUID();
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:1", "2:2"));
        try {
            FinalCheckpointHandover first = FinalCheckpointHandover.open(key, map, pipeline, false);
            first.started(first.current());
            Entry pending = first.begin(first.current(), 100);
            Entry notifying = first.notifying(pending);
            Assertions.assertTrue(first.confirm(notifying));
            first.invalidate();
            Assertions.assertTrue(first.preventsRetry());
            for (int i = 0; i < 2; i++) {
                Assertions.assertEquals(
                        Phase.CONFIRMED,
                        FinalCheckpointHandover.open(key, map, pipeline, true).takeover());
            }
            Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:1", "2:3"));
            Assertions.assertEquals(
                    Phase.UNCERTAIN,
                    FinalCheckpointHandover.open(key, map, pipeline, true).takeover());
        } finally {
            map.remove(key);
        }
    }

    @Test
    void lostConditionalWriteReplyCannotAuthorizeDuplicateNotification() {
        IMap<Object, Object> map = nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
        String key = "handover-" + UUID.randomUUID();
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.finalCheckpointExecutions()).thenReturn(List.of("1:1"));
        IMap<Object, Object> unreliable =
                Mockito.mock(IMap.class, org.mockito.AdditionalAnswers.delegatesTo(map));
        Mockito.doAnswer(
                        call -> {
                            Assertions.assertTrue(
                                    map.replace(key, call.getArgument(1), call.getArgument(2)));
                            throw new IllegalStateException("lost reply");
                        })
                .when(unreliable)
                .replace(Mockito.eq(key), Mockito.any(), Mockito.any());
        try {
            FinalCheckpointHandover first =
                    FinalCheckpointHandover.open(key, unreliable, pipeline, false);
            first.started(first.current());
            Entry pending = first.begin(first.current(), 100);
            Entry notifying = first.notifying(pending);
            Assertions.assertNotNull(notifying);
            Assertions.assertNull(first.notifying(pending));
            first.invalidate();
            Assertions.assertTrue(first.preventsRetry());
            Assertions.assertFalse(first.confirm(notifying));
        } finally {
            map.remove(key);
        }
    }

    /**
     * A master-restored coordinator must complete checkpoints using only live acknowledgements.
     * Removing idle-close reconstruction leaves the real pending checkpoint waiting forever for the
     * finished reader and its fused downstream task.
     */
    @Test
    void testRunningRestoreCompletesCheckpointWithoutFinishedReaderAcknowledgements()
            throws Exception {
        TaskGroupLocation idleGroup = new TaskGroupLocation(1L, 1, 10);
        TaskLocation idleReader = new TaskLocation(idleGroup, 0, 0);
        TaskLocation idleSink = new TaskLocation(idleGroup, 1, 0);
        TaskLocation activeReader = new TaskLocation(new TaskGroupLocation(1L, 1, 11), 0, 0);
        TaskLocation enumerator = new TaskLocation(new TaskGroupLocation(1L, 1, 12), 0, 0);
        Set<TaskLocation> allTasks =
                new HashSet<>(Arrays.asList(idleReader, idleSink, activeReader, enumerator));
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(allTasks)
                        .startingSubtasks(Collections.singleton(enumerator))
                        .build();
        CheckpointConfig config = new CheckpointConfig();
        config.setStorage(new CheckpointStorageConfig());
        config.setCheckpointInterval(60000);
        IMap<Object, Object> state =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("idle-reader-restore-" + UUID.randomUUID());
        state.put(idleGroup, ExecutionState.FINISHED);
        state.put(activeReader.getTaskGroupLocation(), ExecutionState.RUNNING);
        state.put(enumerator.getTaskGroupLocation(), ExecutionState.RUNNING);
        CheckpointIDCounter counter = Mockito.mock(CheckpointIDCounter.class);
        Mockito.when(counter.getAndIncrement()).thenReturn(1L, 2L);
        CheckpointManager manager = Mockito.mock(CheckpointManager.class);
        ExecutorService executor = Executors.newCachedThreadPool();
        CheckpointCoordinator coordinator =
                Mockito.spy(
                        new CheckpointCoordinator(
                                manager,
                                Mockito.mock(CheckpointStorage.class),
                                config,
                                1L,
                                plan,
                                counter,
                                null,
                                executor,
                                state,
                                false,
                                null));
        Mockito.when(manager.getCheckpointCoordinator(1)).thenReturn(coordinator);
        Mockito.doCallRealMethod().when(manager).reportedPipelineRunning(1, true);
        CompletableFuture<CheckpointBarrier> triggered = new CompletableFuture<>();
        // Stub only worker transport; readiness, pending checkpoint and acknowledgement logic run.
        Mockito.doAnswer(
                        invocation -> {
                            triggered.complete(invocation.getArgument(0));
                            return new InvocationFuture<?>[0];
                        })
                .when(coordinator)
                .triggerCheckpoint(Mockito.any(CheckpointBarrier.class));
        Mockito.doReturn(new InvocationFuture<?>[0])
                .when(coordinator)
                .notifyCheckpointCompleted(Mockito.any(CompletedCheckpoint.class));
        Mockito.doReturn(new InvocationFuture<?>[0])
                .when(coordinator)
                .notifyCheckpointEnd(Mockito.any(CompletedCheckpoint.class));
        CompletableFuture<CompletedCheckpoint> completed = new CompletableFuture<>();
        Mockito.doAnswer(
                        invocation -> {
                            invocation.callRealMethod();
                            completed.complete(invocation.getArgument(2));
                            return null;
                        })
                .when(coordinator)
                .completePendingCheckpoint(
                        Mockito.any(), Mockito.any(), Mockito.any(CompletedCheckpoint.class));
        try {
            manager.reportedPipelineRunning(1, true);
            CheckpointBarrier barrier = triggered.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    new HashSet<>(Arrays.asList(idleReader, idleSink)), barrier.closedTasks());
            Assertions.assertEquals(CheckpointType.CHECKPOINT_TYPE, barrier.getCheckpointType());
            coordinator.acknowledgeTask(
                    new TaskAcknowledgeOperation(activeReader, barrier, Collections.emptyList()));
            coordinator.acknowledgeTask(
                    new TaskAcknowledgeOperation(enumerator, barrier, Collections.emptyList()));
            CompletedCheckpoint checkpoint = completed.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(barrier.getId(), checkpoint.getCheckpointId());
            Assertions.assertEquals(CheckpointType.CHECKPOINT_TYPE, checkpoint.getCheckpointType());
            Assertions.assertEquals(
                    1,
                    checkpoint
                            .getTaskStatistics()
                            .get(activeReader.getTaskVertexId())
                            .getNumAcknowledgedSubtasks());
            Assertions.assertEquals(
                    0,
                    checkpoint
                            .getTaskStatistics()
                            .get(idleReader.getTaskVertexId())
                            .getNumAcknowledgedSubtasks());
        } finally {
            coordinator.cleanPendingCheckpoint(CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET);
            executor.shutdownNow();
        }
    }

    @Test
    void testACKNotExistPendingCheckpoint() {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        CheckpointManager checkpointManager =
                new CheckpointManager(
                        1L,
                        false,
                        RestoreMode.NONE,
                        null,
                        nodeEngine,
                        null,
                        planMap,
                        checkpointConfig,
                        server.getCheckpointService().getCheckpointStorage(),
                        instance.getExecutorService("test"),
                        nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                        server.getEngineContext(),
                        null);
        checkpointManager.acknowledgeTask(
                new TaskAcknowledgeOperation(
                        new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1),
                        new CheckpointBarrier(
                                999, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE),
                        new ArrayList<>()));
    }

    @Test
    void testSchedulerThreadShouldNotBeInterruptedBeforeJobMasterCleaned()
            throws ExecutionException, InterruptedException, TimeoutException {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        // quickly fail the checkpoint
        checkpointConfig.setCheckpointTimeout(5000);
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(
                1,
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(
                                Collections.singleton(
                                        new TaskLocation(new TaskGroupLocation(1L, 1, 1), 0, 0)))
                        .build());
        CompletableFuture<Boolean> threadIsInterrupted = new CompletableFuture<>();
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointManager checkpointManager =
                    new CheckpointManager(
                            1L,
                            false,
                            RestoreMode.NONE,
                            null,
                            nodeEngine,
                            null,
                            planMap,
                            checkpointConfig,
                            server.getCheckpointService().getCheckpointStorage(),
                            executorService,
                            nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                            server.getEngineContext(),
                            null) {

                        @Override
                        void handleCheckpointError(int pipelineId, BooleanSupplier sameAttempt) {
                            threadIsInterrupted.complete(Thread.interrupted());
                        }
                    };
            checkpointManager.reportedPipelineRunning(1, true);
            Assertions.assertFalse(threadIsInterrupted.get(1, TimeUnit.MINUTES));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testCheckpointContinuesWorkAfterClockDrift()
            throws ExecutionException, InterruptedException, TimeoutException {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        checkpointConfig.setCheckpointTimeout(5000);
        checkpointConfig.setCheckpointInterval(5000);
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(
                1,
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(
                                Collections.singleton(
                                        new TaskLocation(new TaskGroupLocation(1L, 1, 1), 0, 0)))
                        .build());
        ExecutorService executorService = Executors.newCachedThreadPool();
        CompletableFuture<Boolean> invokedHandleCheckpointError = new CompletableFuture<>();
        Instant now = Instant.now();
        Instant startTime = now.minusSeconds(10);
        try (MockedStatic<Instant> mockedInstant = Mockito.mockStatic(Instant.class)) {
            mockedInstant.when(Instant::now).thenReturn(startTime);
            CheckpointManager checkpointManager =
                    new CheckpointManager(
                            1L,
                            false,
                            RestoreMode.NONE,
                            null,
                            nodeEngine,
                            null,
                            planMap,
                            checkpointConfig,
                            server.getCheckpointService().getCheckpointStorage(),
                            executorService,
                            nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                            server.getEngineContext(),
                            null) {
                        @Override
                        void handleCheckpointError(int pipelineId, BooleanSupplier sameAttempt) {
                            invokedHandleCheckpointError.complete(true);
                        }
                    };
            ReflectionUtils.setField(
                    checkpointManager.getCheckpointCoordinator(1),
                    "latestTriggerTimestamp",
                    new AtomicLong(startTime.toEpochMilli()));
            checkpointManager.reportedPipelineRunning(1, true);
            Assertions.assertTrue(invokedHandleCheckpointError.get(1, TimeUnit.MINUTES));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testCheckpointMinPause() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CheckpointCoordinator coordinator = Mockito.spy(buildMinimalCoordinator(executor));
        try {
            CheckpointConfig config =
                    (CheckpointConfig)
                            ReflectionUtils.getField(coordinator, "coordinatorConfig")
                                    .orElseThrow();
            config.setCheckpointInterval(10000);
            config.setCheckpointMinPause(5000);
            ((AtomicBoolean) ReflectionUtils.getField(coordinator, "isAllTaskReady").orElseThrow())
                    .set(true);
            ReflectionUtils.setField(coordinator, "latestTriggerTimestamp", new AtomicLong(0));
            ReflectionUtils.setField(
                    coordinator,
                    "latestCompletedCheckpoint",
                    new CompletedCheckpoint(
                            1L,
                            1,
                            1L,
                            0L,
                            CheckpointType.CHECKPOINT_TYPE,
                            8000L,
                            new HashMap<>(),
                            new HashMap<>()));
            Mockito.doNothing()
                    .when(coordinator)
                    .scheduleTriggerPendingCheckpoint(Mockito.any(), Mockito.anyLong());
            // At 10s the interval has elapsed, but only 2s have passed since completion.
            Instant now = Instant.ofEpochMilli(10000L);
            try (MockedStatic<Instant> time = Mockito.mockStatic(Instant.class)) {
                time.when(Instant::now).thenReturn(now);
                coordinator.tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
            }
            Mockito.verify(coordinator)
                    .scheduleTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE, 3000L);
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
        }
    }

    @Test
    void waitingSavepointCannotStartInRestoredAttempt() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        try {
            AtomicBoolean ready =
                    (AtomicBoolean)
                            ReflectionUtils.getField(coordinator, "isAllTaskReady").orElseThrow();
            ready.set(true);
            ((AtomicInteger) ReflectionUtils.getField(coordinator, "pendingCounter").orElseThrow())
                    .set(1);
            CompletableFuture<Thread> caller = new CompletableFuture<>();
            Future<?> request =
                    executor.submit(
                            () -> {
                                caller.complete(Thread.currentThread());
                                return coordinator.startSavepoint().get(5, TimeUnit.SECONDS);
                            });
            Thread waiting = caller.get(5, TimeUnit.SECONDS);
            org.awaitility.Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> waiting.getState() == Thread.State.TIMED_WAITING);
            synchronized (ReflectionUtils.getField(coordinator, "lock").orElseThrow()) {
                coordinator.cancelCheckpoint();
                coordinator.restoreCoordinator(false);
                ready.set(true);
            }
            ExecutionException failure =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(
                    failure.getCause().getCause() instanceof CheckpointException,
                    failure::toString);
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
        }
    }

    @Test
    void testFilteringClosedTasksAndActions() {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        planMap.put(1, CheckpointPlan.builder().pipelineId(1).build());
        TestCheckpointManager checkpointManager =
                new TestCheckpointManager(
                        1L,
                        nodeEngine,
                        planMap,
                        checkpointConfig,
                        server.getCheckpointService().getCheckpointStorage(),
                        instance.getExecutorService("test"),
                        nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                        server.getEngineContext(),
                        null);

        TaskGroupLocation group1 = new TaskGroupLocation(1L, 1, 1);
        TaskLocation task1 = new TaskLocation(group1, 1, 1);
        TaskLocation task2 = new TaskLocation(group1, 2, 1);

        ActionStateKey actionKey1 = new ActionStateKey("action1");
        ActionStateKey actionKey2 = new ActionStateKey("action2");

        Map<TaskLocation, Set<Tuple2<ActionStateKey, Integer>>> subtaskActions = new HashMap<>();
        subtaskActions.put(task1, new HashSet<>(Arrays.asList(Tuple2.tuple2(actionKey1, 0))));
        subtaskActions.put(task2, new HashSet<>(Arrays.asList(Tuple2.tuple2(actionKey2, 0))));

        Map<ActionStateKey, Integer> pipelineActions = new HashMap<>();
        pipelineActions.put(actionKey1, 1);
        pipelineActions.put(actionKey2, 1);

        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(new HashSet<>(Arrays.asList(task1, task2)))
                        .startingSubtasks(new HashSet<>(Arrays.asList(task1, task2)))
                        .subtaskActions(subtaskActions)
                        .pipelineActions(pipelineActions)
                        .build();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        CheckpointCoordinator coordinator =
                new CheckpointCoordinator(
                        checkpointManager,
                        null,
                        checkpointConfig,
                        1L,
                        plan,
                        null,
                        null,
                        executor,
                        Mockito.mock(com.hazelcast.map.IMap.class),
                        false,
                        null);

        Map<Long, SeaTunnelTaskState> taskStatus = coordinator.getPipelineTaskStatus();
        taskStatus.put(task1.getTaskID(), SeaTunnelTaskState.RUNNING);
        taskStatus.put(task2.getTaskID(), SeaTunnelTaskState.CLOSED);

        Map<ActionStateKey, ActionState> actionStates =
                (Map<ActionStateKey, ActionState>)
                        ReflectionUtils.invoke(coordinator, "getActionStates");
        Assertions.assertTrue(actionStates.containsKey(actionKey1));
        Assertions.assertFalse(actionStates.containsKey(actionKey2));

        Map<Long, TaskStatistics> stats =
                (Map<Long, TaskStatistics>)
                        ReflectionUtils.invoke(coordinator, "getTaskStatistics");
        Assertions.assertTrue(stats.containsKey(task1.getTaskID()));
        Assertions.assertFalse(stats.containsKey(task2.getTaskID()));

        CheckpointBarrier barrier =
                new CheckpointBarrier(
                        1L, System.currentTimeMillis(), CheckpointType.CHECKPOINT_TYPE);
        coordinator.triggerCheckpoint(barrier);
        Assertions.assertEquals(1, checkpointManager.operations.size());

        executor.shutdownNow();
    }

    @Test
    void testReadyToClosePartialProgressPersistedAndRestoredCorrectly() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            TaskLocation task1 = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
            TaskLocation task2 = new TaskLocation(new TaskGroupLocation(1L, 1, 2), 2, 2);
            TaskLocation task3 = new TaskLocation(new TaskGroupLocation(1L, 1, 3), 3, 3);
            Set<TaskLocation> allStarting = new HashSet<>(Arrays.asList(task1, task2, task3));

            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());

            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(allStarting)
                            .startingSubtasks(allStarting)
                            .build();

            IMap<Object, Object> realIMap =
                    nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
            String readyToCloseKey = "checkpoint_state_1_1_ready_to_close";
            realIMap.remove(readyToCloseKey);

            CheckpointManager mockManager = Mockito.mock(CheckpointManager.class);
            CheckpointStorage mockStorage = Mockito.mock(CheckpointStorage.class);
            CheckpointIDCounter mockIdCounter = Mockito.mock(CheckpointIDCounter.class);

            // Phase 1: partial readyToClose (1 of 3)
            CheckpointCoordinator coord1 =
                    new CheckpointCoordinator(
                            mockManager,
                            mockStorage,
                            checkpointConfig,
                            1L,
                            plan,
                            mockIdCounter,
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy1 = Mockito.spy(coord1);
            Mockito.doNothing()
                    .when(spy1)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            spy1.readyToClose(task1);

            Object stored = realIMap.get(readyToCloseKey);
            Assertions.assertInstanceOf(Set.class, stored);
            Assertions.assertEquals(
                    1,
                    ((Set<?>) stored).size(),
                    "After 1 of 3 readyToClose, IMap should contain exactly 1 task");
            Mockito.verify(spy1, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);

            // Phase 2: restore with partial progress → should trigger normal checkpoint
            CheckpointCoordinator coord2 =
                    new CheckpointCoordinator(
                            mockManager,
                            mockStorage,
                            checkpointConfig,
                            1L,
                            plan,
                            mockIdCounter,
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy2 = Mockito.spy(coord2);
            Mockito.doReturn(true)
                    .when(spy2)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(spy2)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            spy2.restoreCoordinator(true);

            Mockito.verify(spy2).tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
            Mockito.verify(spy2, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);

            // Phase 3: all tasks readyToClose (3 of 3)
            spy1.readyToClose(task2);
            spy1.readyToClose(task3);

            stored = realIMap.get(readyToCloseKey);
            Assertions.assertInstanceOf(Set.class, stored);
            Assertions.assertEquals(
                    3,
                    ((Set<?>) stored).size(),
                    "After 3 of 3 readyToClose, IMap should contain all 3 tasks");
            Mockito.verify(spy1).tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);

            // Phase 4: restore with full progress → should trigger COMPLETED_POINT
            CheckpointCoordinator coord3 =
                    new CheckpointCoordinator(
                            mockManager,
                            mockStorage,
                            checkpointConfig,
                            1L,
                            plan,
                            mockIdCounter,
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy3 = Mockito.spy(coord3);
            Mockito.doReturn(true)
                    .when(spy3)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(spy3)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            spy3.restoreCoordinator(true);

            Mockito.verify(spy3).tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
            Mockito.verify(spy3, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);

        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testRestoreCoordinatorShouldBeIdempotentWithPartialReadyToCloseProgress() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            TaskLocation task1 = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
            TaskLocation task2 = new TaskLocation(new TaskGroupLocation(1L, 1, 2), 2, 2);
            TaskLocation task3 = new TaskLocation(new TaskGroupLocation(1L, 1, 3), 3, 3);
            Set<TaskLocation> allStarting = new HashSet<>(Arrays.asList(task1, task2, task3));

            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(allStarting)
                            .startingSubtasks(allStarting)
                            .build();

            IMap<Object, Object> realIMap =
                    nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
            String readyToCloseKey = "checkpoint_state_1_1_ready_to_close";
            realIMap.put(readyToCloseKey, new HashSet<>(Collections.singleton(task1)));

            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            Mockito.mock(CheckpointManager.class),
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy = Mockito.spy(coordinator);
            Mockito.doReturn(true)
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(spy)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            Assertions.assertDoesNotThrow(() -> spy.restoreCoordinator(true));
            Assertions.assertDoesNotThrow(() -> spy.restoreCoordinator(true));

            Mockito.verify(spy, Mockito.times(2))
                    .tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
            Mockito.verify(spy, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);

            Set<TaskLocation> restoredReadyToClose =
                    (Set<TaskLocation>)
                            ReflectionUtils.getField(spy, "readyToCloseStartingTask")
                                    .orElse(Collections.emptySet());
            Assertions.assertEquals(
                    1,
                    restoredReadyToClose.size(),
                    "Repeated restore should not duplicate partial readyToClose progress");
            Assertions.assertTrue(restoredReadyToClose.contains(task1));
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testRestoreCoordinatorShouldFallbackToCheckpointWhenReadyToCloseKeyMissing() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            TaskLocation task1 = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
            TaskLocation task2 = new TaskLocation(new TaskGroupLocation(1L, 1, 2), 2, 2);
            Set<TaskLocation> allStarting = new HashSet<>(Arrays.asList(task1, task2));

            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(allStarting)
                            .startingSubtasks(allStarting)
                            .build();

            IMap<Object, Object> realIMap =
                    nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
            String readyToCloseKey = "checkpoint_state_1_1_ready_to_close";
            realIMap.remove(readyToCloseKey);

            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            Mockito.mock(CheckpointManager.class),
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy = Mockito.spy(coordinator);
            Mockito.doReturn(true)
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(spy)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            Assertions.assertDoesNotThrow(() -> spy.restoreCoordinator(true));
            Mockito.verify(spy).tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
            Mockito.verify(spy, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testRestoreCoordinatorShouldFallbackToCheckpointWhenReadyToCloseValueCorrupted() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            TaskLocation task1 = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
            TaskLocation task2 = new TaskLocation(new TaskGroupLocation(1L, 1, 2), 2, 2);
            Set<TaskLocation> allStarting = new HashSet<>(Arrays.asList(task1, task2));

            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(allStarting)
                            .startingSubtasks(allStarting)
                            .build();

            IMap<Object, Object> realIMap =
                    nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE);
            String readyToCloseKey = "checkpoint_state_1_1_ready_to_close";
            realIMap.set(readyToCloseKey, "corrupted_ready_to_close_payload");

            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            Mockito.mock(CheckpointManager.class),
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            executorService,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy = Mockito.spy(coordinator);
            Mockito.doReturn(true)
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(spy)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            Assertions.assertDoesNotThrow(() -> spy.restoreCoordinator(true));
            Mockito.verify(spy).tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
            Mockito.verify(spy, Mockito.never())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testUpdateReadyToCloseStartingTaskWithTenTaskLocationsConcurrently() throws Exception {
        ExecutorService coordinatorExecutor = Executors.newCachedThreadPool();
        ExecutorService concurrentExecutor = Executors.newFixedThreadPool(10);
        try {
            Set<TaskLocation> allStarting = new HashSet<>();
            for (int i = 1; i <= 10; i++) {
                allStarting.add(new TaskLocation(new TaskGroupLocation(1L, 1, i), i, i));
            }

            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(allStarting)
                            .startingSubtasks(allStarting)
                            .build();

            IMap<Object, Object> realIMap = Mockito.mock(IMap.class);
            String readyToCloseKey = "checkpoint_state_1_1_ready_to_close";
            Map<Object, Object> simulatedImapStorage = new ConcurrentHashMap<>();
            Mockito.when(realIMap.get(Mockito.any()))
                    .thenAnswer(invocation -> simulatedImapStorage.get(invocation.getArgument(0)));

            CountDownLatch firstSnapshotReady = new CountDownLatch(1);
            CountDownLatch fullSnapshotWritten = new CountDownLatch(1);
            CountDownLatch allowFirstSnapshotWrite = new CountDownLatch(1);
            AtomicBoolean blockedFirstSnapshot = new AtomicBoolean(false);

            AtomicInteger computeCallCount = new AtomicInteger(0);
            AtomicInteger setCallCount = new AtomicInteger(0);

            Mockito.doAnswer(
                            invocation -> {
                                Object key = invocation.getArgument(0);
                                java.util.function.BiFunction<Object, Object, Object>
                                        remappingFunction = invocation.getArgument(1);
                                if (!readyToCloseKey.equals(key)) {
                                    return simulatedImapStorage.compute(key, remappingFunction);
                                }
                                computeCallCount.incrementAndGet();
                                if (blockedFirstSnapshot.compareAndSet(false, true)) {
                                    firstSnapshotReady.countDown();
                                    if (!allowFirstSnapshotWrite.await(30, TimeUnit.SECONDS)) {
                                        throw new AssertionError(
                                                "Timed out while waiting to release first snapshot write");
                                    }
                                }
                                Object result =
                                        simulatedImapStorage.compute(key, remappingFunction);
                                @SuppressWarnings("unchecked")
                                Set<TaskLocation> snapshot = (Set<TaskLocation>) result;
                                if (snapshot.size() == allStarting.size()) {
                                    fullSnapshotWritten.countDown();
                                }
                                return result;
                            })
                    .when(realIMap)
                    .compute(Mockito.any(), Mockito.any());

            Mockito.doAnswer(
                            invocation -> {
                                Object key = invocation.getArgument(0);
                                Object value = invocation.getArgument(1);
                                if (readyToCloseKey.equals(key)) {
                                    setCallCount.incrementAndGet();
                                }
                                simulatedImapStorage.put(key, value);
                                return null;
                            })
                    .when(realIMap)
                    .set(Mockito.any(), Mockito.any());

            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            Mockito.mock(CheckpointManager.class),
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            coordinatorExecutor,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator spy = Mockito.spy(coordinator);
            Mockito.doNothing()
                    .when(spy)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            CountDownLatch finishLatch = new CountDownLatch(allStarting.size());
            List<Future<?>> futures = new ArrayList<>(allStarting.size());
            List<TaskLocation> taskLocations = new ArrayList<>(allStarting);
            TaskLocation firstTask = taskLocations.get(0);

            Future<?> firstFuture =
                    concurrentExecutor.submit(
                            () -> {
                                try {
                                    spy.readyToClose(firstTask);
                                } finally {
                                    finishLatch.countDown();
                                }
                            });
            futures.add(firstFuture);

            Assertions.assertTrue(
                    firstSnapshotReady.await(30, TimeUnit.SECONDS),
                    "Should observe the first snapshot write");

            for (int i = 1; i < taskLocations.size(); i++) {
                TaskLocation taskLocation = taskLocations.get(i);
                Future<?> future =
                        concurrentExecutor.submit(
                                () -> {
                                    try {
                                        spy.readyToClose(taskLocation);
                                    } finally {
                                        finishLatch.countDown();
                                    }
                                });
                futures.add(future);
            }

            Assertions.assertTrue(
                    fullSnapshotWritten.await(30, TimeUnit.SECONDS),
                    "Should observe full snapshot write before releasing first write");
            allowFirstSnapshotWrite.countDown();
            Assertions.assertTrue(
                    finishLatch.await(30, TimeUnit.SECONDS),
                    "All concurrent readyToClose calls should finish in time");
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }

            Object persistedValue = simulatedImapStorage.get(readyToCloseKey);
            Assertions.assertInstanceOf(
                    Set.class, persistedValue, "Persisted ready-to-close state should be a Set");
            Set<TaskLocation> persisted = (Set<TaskLocation>) persistedValue;
            Assertions.assertEquals(10, persisted.size());
            Assertions.assertTrue(persisted.containsAll(allStarting));
            Mockito.verify(spy, Mockito.atLeastOnce())
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);

            Assertions.assertTrue(
                    computeCallCount.get() >= 10,
                    "Production code must use atomic compute() for ready-to-close persistence,"
                            + " actual compute calls: "
                            + computeCallCount.get());
            Assertions.assertEquals(
                    0,
                    setCallCount.get(),
                    "Production code must NOT use non-atomic set() for ready-to-close persistence;"
                            + " set() would cause lost-update under concurrency");

            // Restore from persisted IMap state and verify merged set is fully recoverable.
            CheckpointCoordinator restoredCoordinator =
                    new CheckpointCoordinator(
                            Mockito.mock(CheckpointManager.class),
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            coordinatorExecutor,
                            realIMap,
                            false,
                            null);
            CheckpointCoordinator restoreSpy = Mockito.spy(restoredCoordinator);
            Mockito.doReturn(true)
                    .when(restoreSpy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());
            Mockito.doNothing()
                    .when(restoreSpy)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));
            restoreSpy.restoreCoordinator(true);

            Set<TaskLocation> restoredReadyToClose =
                    (Set<TaskLocation>)
                            ReflectionUtils.getField(restoreSpy, "readyToCloseStartingTask")
                                    .orElse(Collections.emptySet());
            Assertions.assertEquals(
                    allStarting,
                    restoredReadyToClose,
                    "Restored ready-to-close state should recover the full merged set");
            Mockito.verify(restoreSpy)
                    .tryTriggerPendingCheckpoint(CheckpointType.COMPLETED_POINT_TYPE);
        } finally {
            concurrentExecutor.shutdownNow();
            coordinatorExecutor.shutdownNow();
        }
    }

    // ------------------------------------------------------------------
    // Regression tests: notifyCompleted returns false → callers bail out
    // ------------------------------------------------------------------

    /**
     * Helper: build a minimal {@link CheckpointCoordinator} whose external dependencies are all
     * mocked, so the test never touches Hazelcast / Hadoop I/O.
     */
    @Test
    void failedAttemptCannotShutDownRestoredScheduler() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        CheckpointManager manager = Mockito.mock(CheckpointManager.class);
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor, manager);
        try {
            // A pipeline can restore synchronously before the error callback returns.
            Mockito.doAnswer(
                            call -> {
                                BooleanSupplier sameAttempt = call.getArgument(1);
                                Assertions.assertTrue(sameAttempt.getAsBoolean());
                                coordinator.restoreCoordinator(false);
                                Assertions.assertFalse(sameAttempt.getAsBoolean());
                                SubPlan successor =
                                        Mockito.mock(SubPlan.class, Mockito.CALLS_REAL_METHODS);
                                successor.handleCheckpointError(sameAttempt);
                                Mockito.verify(successor, Mockito.never())
                                        .updatePipelineState(Mockito.any());
                                return null;
                            })
                    .when(manager)
                    .handleCheckpointError(Mockito.eq(1), Mockito.any(BooleanSupplier.class));
            var old = coordinator.waitCheckpointCoordinatorComplete();
            coordinator.reportCheckpointErrorFromTask("old attempt failed");
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    old.get(5, TimeUnit.SECONDS).getCheckpointCoordinatorStatus());
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
            ScheduledExecutorService scheduler =
                    (ScheduledExecutorService)
                            ReflectionUtils.getField(coordinator, "scheduler").orElseThrow();
            Assertions.assertTrue(scheduler.submit(() -> true).get(5, TimeUnit.SECONDS));
        } finally {
            coordinator.cancelCheckpoint();
            executor.shutdownNow();
        }
    }

    private CheckpointCoordinator buildMinimalCoordinator(ExecutorService executorService) {
        return buildMinimalCoordinator(executorService, Mockito.mock(CheckpointManager.class));
    }

    private CheckpointCoordinator buildMinimalCoordinator(
            ExecutorService executorService, CheckpointManager mockManager) {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());

        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(Collections.singleton(taskLocation))
                        .startingSubtasks(Collections.singleton(taskLocation))
                        .build();

        CheckpointStorage mockStorage = Mockito.mock(CheckpointStorage.class);
        CheckpointIDCounter mockIdCounter = Mockito.mock(CheckpointIDCounter.class);
        @SuppressWarnings("unchecked")
        IMap<Object, Object> mockIMap = Mockito.mock(IMap.class);

        return new CheckpointCoordinator(
                mockManager,
                mockStorage,
                checkpointConfig,
                1L,
                plan,
                mockIdCounter,
                null,
                executorService,
                mockIMap,
                false,
                null);
    }

    @Test
    void testIsNoErrorCompletedUsesCheckpointStateMatrix() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executorService);
            @SuppressWarnings("unchecked")
            IMap<Object, Object> runningJobStateIMap =
                    (IMap<Object, Object>)
                            ReflectionUtils.getField(coordinator, "runningJobStateIMap")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "runningJobStateIMap field not found"));
            CheckpointCoordinatorStatus[] states = {
                null,
                CheckpointCoordinatorStatus.RUNNING,
                CheckpointCoordinatorStatus.CANCELED,
                CheckpointCoordinatorStatus.FAILED,
                CheckpointCoordinatorStatus.FINISHED,
                CheckpointCoordinatorStatus.SUSPEND
            };
            for (CheckpointType checkpointType : CheckpointType.values()) {
                for (boolean restored : new boolean[] {false, true}) {
                    CompletedCheckpoint completedCheckpoint =
                            new CompletedCheckpoint(
                                    1L,
                                    1,
                                    1L,
                                    System.currentTimeMillis(),
                                    checkpointType,
                                    System.currentTimeMillis(),
                                    new HashMap<>(),
                                    new HashMap<>());
                    completedCheckpoint.setRestored(restored);
                    ReflectionUtils.setField(
                            coordinator, "latestCompletedCheckpoint", completedCheckpoint);

                    for (CheckpointCoordinatorStatus status : states) {
                        Mockito.when(runningJobStateIMap.get(Mockito.any())).thenReturn(status);
                        boolean expected =
                                checkpointType.isFinalCheckpoint()
                                        && (status == CheckpointCoordinatorStatus.FINISHED
                                                || status == CheckpointCoordinatorStatus.SUSPEND)
                                        && !restored;
                        Assertions.assertEquals(
                                expected,
                                coordinator.isNoErrorCompleted(),
                                String.format(
                                        "checkpointType=%s, status=%s, restored=%s",
                                        checkpointType, status, restored));
                    }
                }
            }
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testDuplicateSchemaChangeAfterCheckpointCompletionIsIgnored() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executorService);
            CheckpointCoordinator spy = Mockito.spy(coordinator);
            Mockito.doNothing()
                    .when(spy)
                    .scheduleTriggerPendingCheckpoint(
                            Mockito.any(CheckpointType.class), Mockito.anyLong());

            AtomicBoolean schemaChanging =
                    (AtomicBoolean)
                            ReflectionUtils.getField(spy, "schemaChanging")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "schemaChanging field not found"));
            schemaChanging.set(true);
            CompletedCheckpoint checkpoint =
                    new CompletedCheckpoint(
                            1L,
                            1,
                            1L,
                            System.currentTimeMillis(),
                            CheckpointType.SCHEMA_CHANGE_AFTER_POINT_TYPE,
                            System.currentTimeMillis(),
                            new HashMap<>(),
                            new HashMap<>());

            spy.completeSchemaChangeAfterCheckpoint(checkpoint);
            Assertions.assertDoesNotThrow(
                    () -> spy.completeSchemaChangeAfterCheckpoint(checkpoint));
            Mockito.verify(spy, Mockito.times(1))
                    .scheduleTriggerPendingCheckpoint(
                            Mockito.eq(CheckpointType.CHECKPOINT_TYPE), Mockito.anyLong());
        } finally {
            executorService.shutdownNow();
        }
    }

    @Test
    void testCancelDoesNotRecreateScheduler() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        CheckpointCoordinator coordinator = null;
        try {
            coordinator = buildMinimalCoordinator(executorService);
            coordinator.cancelCheckpoint().join();

            ScheduledExecutorService scheduler =
                    (ScheduledExecutorService)
                            ReflectionUtils.getField(coordinator, "scheduler")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "scheduler field not found"));
            Assertions.assertTrue(
                    scheduler.isShutdown(),
                    "terminal cleanup must not replace the shutdown checkpoint scheduler");
        } finally {
            try {
                if (coordinator != null) {
                    coordinator.cancelCheckpoint().join();
                }
            } finally {
                executorService.shutdownNow();
            }
        }
    }

    /**
     * Pipeline restore and master failover both revive the scheduler through {@code
     * CHECKPOINT_COORDINATOR_RESET}; reset cleanup must leave a live scheduler.
     */
    @Test
    void testResetRecreatesLiveScheduler() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        CheckpointCoordinator coordinator = null;
        try {
            coordinator = buildMinimalCoordinator(executorService);

            coordinator.restoreCoordinator(true);

            ScheduledExecutorService scheduler =
                    (ScheduledExecutorService)
                            ReflectionUtils.getField(coordinator, "scheduler")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "scheduler field not found"));
            Assertions.assertFalse(
                    scheduler.isShutdown(),
                    "a coordinator reset must leave a schedulable checkpoint scheduler behind");
        } finally {
            try {
                if (coordinator != null) {
                    coordinator.cancelCheckpoint().join();
                }
            } finally {
                executorService.shutdownNow();
            }
        }
    }

    /**
     * Regression: when {@code notifyCompleted()} fails (returns {@code false}), {@code
     * completePendingCheckpoint} must return immediately without decrementing {@code
     * pendingCounter} or executing any other "success path" logic.
     *
     * <p>Before the fix the chained call on the {@code null} result of {@code
     * pendingCheckpoints.remove()} caused a {@link NullPointerException}.
     */
    @Test
    void testCompletePendingCheckpointShouldReturnEarlyWhenNotifyCompletedFails() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executorService);
            CheckpointCoordinator spy = Mockito.spy(coordinator);

            // Mock notifyCompleted to simulate failure: clear pendingCheckpoints (as
            // handleCoordinatorError would) and return false.
            Mockito.doAnswer(
                            invocation -> {
                                @SuppressWarnings("unchecked")
                                ConcurrentHashMap<Long, PendingCheckpoint> map =
                                        (ConcurrentHashMap<Long, PendingCheckpoint>)
                                                ReflectionUtils.getField(spy, "pendingCheckpoints")
                                                        .orElse(null);
                                if (map != null) {
                                    map.clear();
                                }
                                return false;
                            })
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());

            long checkpointId = 1L;
            CompletedCheckpoint completedCheckpoint =
                    new CompletedCheckpoint(
                            1L,
                            1,
                            checkpointId,
                            System.currentTimeMillis(),
                            CheckpointType.CHECKPOINT_TYPE,
                            System.currentTimeMillis(),
                            new HashMap<>(),
                            new HashMap<>());

            PendingCheckpoint pendingCheckpoint =
                    new PendingCheckpoint(
                            1L,
                            1,
                            checkpointId,
                            System.currentTimeMillis(),
                            CheckpointType.CHECKPOINT_TYPE,
                            new HashSet<>(),
                            new HashMap<>(),
                            new HashMap<>());

            @SuppressWarnings("unchecked")
            ConcurrentHashMap<Long, PendingCheckpoint> pendingCheckpoints =
                    (ConcurrentHashMap<Long, PendingCheckpoint>)
                            ReflectionUtils.getField(spy, "pendingCheckpoints")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "pendingCheckpoints field not found"));
            pendingCheckpoints.put(checkpointId, pendingCheckpoint);

            // Set pendingCounter to 1 so we can verify it is NOT decremented after failure.
            AtomicInteger pendingCounter =
                    (AtomicInteger)
                            ReflectionUtils.getField(spy, "pendingCounter")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "pendingCounter field not found"));
            pendingCounter.set(1);

            // Must not throw, and must not execute the success path.
            Assertions.assertDoesNotThrow(
                    () -> spy.completePendingCheckpoint(completedCheckpoint),
                    "completePendingCheckpoint must not throw when notifyCompleted fails");

            // pendingCounter must remain 1 – the success path (decrementAndGet) was skipped.
            Assertions.assertEquals(
                    1,
                    pendingCounter.get(),
                    "pendingCounter must not be decremented when notifyCompleted fails");
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Regression: when {@code notifyCompleted()} fails inside {@code allTaskReady()}, the method
     * must return immediately and must NOT schedule the next checkpoint trigger.
     */
    @Test
    void testAllTaskReadyShouldNotScheduleCheckpointWhenNotifyCompletedFails() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executorService);
            CheckpointCoordinator spy = Mockito.spy(coordinator);

            // notifyTaskStart() must return a non-null empty array so allOf(...).join() succeeds.
            Mockito.doReturn(new com.hazelcast.spi.impl.operationservice.impl.InvocationFuture[0])
                    .when(spy)
                    .notifyTaskStart();

            // Simulate notifyCompleted failure.
            Mockito.doReturn(false)
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());

            // Set all tasks to READY_START so allTaskReady() passes the guard checks.
            Map<Long, SeaTunnelTaskState> taskStatus = spy.getPipelineTaskStatus();
            CheckpointPlan plan =
                    (CheckpointPlan)
                            ReflectionUtils.getField(spy, "plan")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "plan field not found"));
            plan.getPipelineSubtasks()
                    .forEach(t -> taskStatus.put(t.getTaskID(), SeaTunnelTaskState.READY_START));

            // Invoke allTaskReady() via the package-private reportedTask path by directly calling
            // the protected restoreCoordinator and then manipulating state, or call allTaskReady
            // via reflection since it is private.
            ReflectionUtils.invoke(spy, "allTaskReady");

            // scheduleTriggerPendingCheckpoint must NOT have been called.
            Mockito.verify(spy, Mockito.never())
                    .scheduleTriggerPendingCheckpoint(
                            Mockito.any(CheckpointType.class), Mockito.anyLong());
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Regression: when {@code notifyCompleted()} fails inside {@code restoreCoordinator(true)}, the
     * method must return immediately and must NOT call {@code tryTriggerPendingCheckpoint}.
     */
    @Test
    void testRestoreCoordinatorShouldNotTriggerCheckpointWhenNotifyCompletedFails() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executorService);
            CheckpointCoordinator spy = Mockito.spy(coordinator);

            // Simulate notifyCompleted failure.
            Mockito.doReturn(false)
                    .when(spy)
                    .notifyCompleted(Mockito.any(), Mockito.any(), Mockito.any());

            // alreadyStarted=true is the branch that calls notifyCompleted.
            spy.restoreCoordinator(true);

            // tryTriggerPendingCheckpoint must NOT have been called.
            Mockito.verify(spy, Mockito.never())
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Regression for the per-subtask state remap in {@code CheckpointCoordinator#restoreTaskState}:
     * for every old/new parallelism pair in 1..4 x 1..4, every subtask state recorded in the
     * checkpoint must be handed to exactly one subtask of the restored plan (no duplicate, no
     * drop), a subtask must only receive checkpointed indexes congruent to its own index modulo the
     * new parallelism, and the coordinator task must receive exactly the coordinator state.
     *
     * <p>Before the fix the remap step was looked up through {@code
     * TaskLocation#getTaskVertexId()}, which is unique per subtask, so the step degenerated to 1
     * and subtask j received every checkpointed state with index >= j, duplicating splits after any
     * restore with parallelism > 1.
     */
    @Test
    void testRestoreTaskStateDeliversEveryCheckpointedSubtaskStateExactlyOnce() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            for (int oldParallelism = 1; oldParallelism <= 4; oldParallelism++) {
                for (int newParallelism = 1; newParallelism <= 4; newParallelism++) {
                    assertRestoreRemap(executorService, oldParallelism, newParallelism);
                }
            }
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Restores a checkpoint taken at {@code oldParallelism} into a plan with {@code newParallelism}
     * subtasks through the real {@code restoreTaskState} path and asserts the remap contract on the
     * {@link NotifyTaskRestoreOperation}s sent to the member nodes.
     */
    private void assertRestoreRemap(
            ExecutorService executorService, int oldParallelism, int newParallelism) {
        String scenario = "oldParallelism=" + oldParallelism + ", newParallelism=" + newParallelism;
        ActionStateKey actionKey = new ActionStateKey("ActionStateKey - remap-source");

        // Checkpoint taken at the old parallelism: one state per old subtask plus the coordinator
        // (split enumerator) state, indexed exactly as PendingCheckpoint#acknowledgeTask records
        // them (subtask index -> subtaskStates, COORDINATOR_INDEX -> coordinatorState).
        ActionState actionState = new ActionState(actionKey, oldParallelism);
        actionState.reportState(
                CheckpointPlan.COORDINATOR_INDEX,
                new ActionSubtaskState(
                        actionKey,
                        CheckpointPlan.COORDINATOR_INDEX,
                        Collections.singletonList("coordinator".getBytes(StandardCharsets.UTF_8))));
        for (int index = 0; index < oldParallelism; index++) {
            actionState.reportState(
                    index,
                    new ActionSubtaskState(
                            actionKey,
                            index,
                            Collections.singletonList(
                                    String.valueOf(index).getBytes(StandardCharsets.UTF_8))));
        }
        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        taskStates.put(actionKey, actionState);
        long now = System.currentTimeMillis();
        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        1L,
                        1,
                        1L,
                        now,
                        CheckpointType.SAVEPOINT_TYPE,
                        now,
                        taskStates,
                        new HashMap<>());
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId("1")
                        .pipelineId(1)
                        .checkpointId(1L)
                        .states(new ProtoStuffSerializer().serialize(completedCheckpoint))
                        .build();

        // Plan of the restored job at the new parallelism, shaped like the output of
        // PhysicalPlanGenerator: the coordinator task is registered with COORDINATOR_INDEX and
        // every parallelism index gets its own task group (hence its own task id) registered
        // with that index.
        TaskLocation coordinatorTask = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 0, 0);
        Map<TaskLocation, Set<Tuple2<ActionStateKey, Integer>>> subtaskActions = new HashMap<>();
        subtaskActions.put(
                coordinatorTask,
                Collections.singleton(Tuple2.tuple2(actionKey, CheckpointPlan.COORDINATOR_INDEX)));
        List<TaskLocation> subtasks = new ArrayList<>();
        for (int index = 0; index < newParallelism; index++) {
            TaskLocation subtask =
                    new TaskLocation(new TaskGroupLocation(1L, 1, 2 + index), 0, index);
            subtasks.add(subtask);
            subtaskActions.put(subtask, Collections.singleton(Tuple2.tuple2(actionKey, index)));
        }
        Map<ActionStateKey, Integer> pipelineActions = new HashMap<>();
        pipelineActions.put(actionKey, newParallelism);
        Set<TaskLocation> pipelineSubtasks = new HashSet<>(subtasks);
        pipelineSubtasks.add(coordinatorTask);
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(pipelineSubtasks)
                        .startingSubtasks(Collections.singleton(coordinatorTask))
                        .pipelineActions(pipelineActions)
                        .subtaskActions(subtaskActions)
                        .build();

        int derivedParallelism =
                CheckpointCoordinator.getActionParallelism(plan.getSubtaskActions()).get(actionKey);
        Assertions.assertEquals(
                newParallelism,
                derivedParallelism,
                scenario + ": the remap step must be the per-action parallelism");

        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        CheckpointManager mockManager = Mockito.mock(CheckpointManager.class);
        Mockito.doReturn(Mockito.mock(InvocationFuture.class))
                .when(mockManager)
                .sendOperationToMemberNode(Mockito.any(TaskOperation.class));
        @SuppressWarnings("unchecked")
        IMap<Object, Object> mockIMap = Mockito.mock(IMap.class);
        CheckpointCoordinator coordinator =
                new CheckpointCoordinator(
                        mockManager,
                        Mockito.mock(CheckpointStorage.class),
                        checkpointConfig,
                        1L,
                        plan,
                        Mockito.mock(CheckpointIDCounter.class),
                        pipelineState,
                        executorService,
                        mockIMap,
                        true,
                        null);

        ReflectionUtils.invoke(coordinator, "restoreTaskState", coordinatorTask);
        for (TaskLocation subtask : subtasks) {
            ReflectionUtils.invoke(coordinator, "restoreTaskState", subtask);
        }

        ArgumentCaptor<TaskOperation> captor = ArgumentCaptor.forClass(TaskOperation.class);
        Mockito.verify(mockManager, Mockito.times(newParallelism + 1))
                .sendOperationToMemberNode(captor.capture());
        Map<TaskLocation, List<Integer>> restoredIndexes = new HashMap<>();
        for (TaskOperation operation : captor.getAllValues()) {
            Assertions.assertInstanceOf(NotifyTaskRestoreOperation.class, operation, scenario);
            @SuppressWarnings("unchecked")
            List<ActionSubtaskState> restored =
                    (List<ActionSubtaskState>)
                            ReflectionUtils.getField(operation, "restoredState")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "restoredState field not found"));
            restoredIndexes.put(
                    operation.getTaskLocation(),
                    restored.stream()
                            .map(ActionSubtaskState::getIndex)
                            .collect(Collectors.toList()));
        }

        Assertions.assertEquals(
                Collections.singletonList(CheckpointPlan.COORDINATOR_INDEX),
                restoredIndexes.get(coordinatorTask),
                scenario + ": the coordinator task must receive exactly the coordinator state");

        List<Integer> delivered = new ArrayList<>();
        for (TaskLocation subtask : subtasks) {
            List<Integer> indexes = restoredIndexes.get(subtask);
            Assertions.assertNotNull(indexes, scenario + ": subtask " + subtask.getTaskIndex());
            for (Integer index : indexes) {
                Assertions.assertEquals(
                        subtask.getTaskIndex(),
                        index % newParallelism,
                        scenario
                                + ": subtask "
                                + subtask.getTaskIndex()
                                + " received checkpointed index "
                                + index);
            }
            delivered.addAll(indexes);
        }
        Collections.sort(delivered);
        List<Integer> expected = new ArrayList<>();
        for (int index = 0; index < oldParallelism; index++) {
            expected.add(index);
        }
        Assertions.assertEquals(
                expected,
                delivered,
                scenario + ": every checkpointed subtask state must be restored exactly once");
    }

    @Test
    void testCompletedPointSkipsTimeoutWhenCheckpointDisabled() {
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        try {
            TaskLocation task = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 0);
            Set<TaskLocation> tasks = Collections.singleton(task);
            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setStorage(new CheckpointStorageConfig());
            checkpointConfig.setCheckpointEnable(false);
            checkpointConfig.setCheckpointTimeout(100L);

            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(tasks)
                            .startingSubtasks(tasks)
                            .build();
            CheckpointManager mockManager = Mockito.mock(CheckpointManager.class);
            Mockito.when(mockManager.sendOperationToMemberNode(Mockito.any()))
                    .thenReturn(Mockito.mock(InvocationFuture.class));
            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            mockManager,
                            Mockito.mock(CheckpointStorage.class),
                            checkpointConfig,
                            1L,
                            plan,
                            Mockito.mock(CheckpointIDCounter.class),
                            null,
                            executorService,
                            Mockito.mock(IMap.class),
                            false,
                            null);
            FinalCheckpointHandover handover = Mockito.mock(FinalCheckpointHandover.class);
            Mockito.when(handover.current())
                    .thenReturn(Mockito.mock(FinalCheckpointHandover.Entry.class));
            ReflectionUtils.setField(coordinator, "handover", handover);

            CompletableFuture<CheckpointCoordinatorState> attempt =
                    (CompletableFuture<CheckpointCoordinatorState>)
                            ReflectionUtils.getField(coordinator, "checkpointCoordinatorFuture")
                                    .orElseThrow(IllegalStateException::new);
            @SuppressWarnings("unchecked")
            Map<Long, PendingCheckpoint> pendingCheckpoints =
                    (Map<Long, PendingCheckpoint>)
                            ReflectionUtils.getField(coordinator, "pendingCheckpoints")
                                    .orElseThrow(IllegalStateException::new);

            PendingCheckpoint pending =
                    new PendingCheckpoint(
                            1L,
                            1,
                            1L,
                            System.currentTimeMillis(),
                            CheckpointType.COMPLETED_POINT_TYPE,
                            new HashSet<>(Collections.singleton(task.getTaskID())),
                            new HashMap<>(),
                            new HashMap<>());
            pendingCheckpoints.put(1L, pending);

            ReflectionUtils.invoke(coordinator, "triggerRegisteredCheckpoint", attempt, pending);
            Assertions.assertNull(
                    pending.checkpointTimeOutFuture,
                    "Batch jobs with checkpointing disabled must not arm checkpoint.timeout on the final flush barrier");
        } finally {
            executorService.shutdownNow();
        }
    }
}

class TestCheckpointManager extends CheckpointManager {
    public List<TaskOperation> operations = new ArrayList<>();

    public TestCheckpointManager(
            long jobId,
            NodeEngine nodeEngine,
            Map<Integer, CheckpointPlan> checkpointPlanMap,
            CheckpointConfig checkpointConfig,
            CheckpointStorage checkpointStorage,
            ExecutorService executorService,
            IMap<Object, Object> runningJobStateIMap,
            SeaTunnelEngineContext engineContext,
            CheckpointMonitorService checkpointMonitorService) {
        super(
                jobId,
                false,
                RestoreMode.NONE,
                null,
                nodeEngine,
                null,
                checkpointPlanMap,
                checkpointConfig,
                checkpointStorage,
                executorService,
                runningJobStateIMap,
                engineContext,
                checkpointMonitorService);
    }

    @Override
    protected InvocationFuture<?> sendOperationToMemberNode(TaskOperation operation) {
        this.operations.add(operation);
        return null;
    }
}
