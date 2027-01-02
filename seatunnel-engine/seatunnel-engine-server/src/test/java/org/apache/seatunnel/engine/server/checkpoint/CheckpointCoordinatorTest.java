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
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointBarrierTriggerOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.CheckpointEndOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.DeploymentCheckpointOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.GetTaskExecutionIdOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskStartOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.operation.TaskOperation;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.jet.datamodel.Tuple2;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.lang.reflect.Field;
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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.common.Constant.IMAP_RUNNING_JOB_STATE;

public class CheckpointCoordinatorTest
        extends AbstractSeaTunnelServerTest<CheckpointCoordinatorTest> {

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
        CheckpointManager manager = mockCheckpointManagerWithWorker();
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
                            completed.complete(invocation.getArgument(0));
                            return null;
                        })
                .when(coordinator)
                .completePendingCheckpoint(Mockito.any(CompletedCheckpoint.class));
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
                        // This scheduler-only fixture has no deployed worker.
                        @Override
                        CompletableFuture<Long> getRunningExecutionId(TaskLocation location) {
                            return CompletableFuture.completedFuture(1L);
                        }

                        @Override
                        protected void handleCheckpointError(int pipelineId, boolean neverRestore) {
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
                        // This scheduler-only fixture has no deployed worker.
                        @Override
                        CompletableFuture<Long> getRunningExecutionId(TaskLocation location) {
                            return CompletableFuture.completedFuture(1L);
                        }

                        @Override
                        protected void handleCheckpointError(int pipelineId, boolean neverRestore) {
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
    void testCheckpointMinPause() {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());
        checkpointConfig.setCheckpointInterval(10000); // 10 seconds
        checkpointConfig.setCheckpointMinPause(5000); // 5 seconds min-pause
        checkpointConfig.setCheckpointTimeout(30000);

        Map<Integer, CheckpointPlan> planMap = new HashMap<>();
        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        planMap.put(
                1,
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(Collections.singleton(taskLocation))
                        .startingSubtasks(Collections.singleton(taskLocation))
                        .build());

        ExecutorService executorService = Executors.newCachedThreadPool();
        JobMaster mockJobMaster = Mockito.mock(JobMaster.class);
        Mockito.when(mockJobMaster.getJobId()).thenReturn(1L);
        Mockito.when(mockJobMaster.isNeedRestore()).thenReturn(false);
        Mockito.when(mockJobMaster.queryTaskGroupAddress(Mockito.any(TaskGroupLocation.class)))
                .thenReturn(nodeEngine.getThisAddress());

        // Simulate the scenario: checkpoint starts at 0s, completes at 8s, next should trigger at
        // 13s
        Instant time0s = Instant.ofEpochMilli(0);
        // Checkpoint completes at 8s
        Instant time8s = Instant.ofEpochMilli(8000);
        Instant time10s = Instant.ofEpochMilli(10000);

        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        1L,
                        1,
                        1L,
                        time0s.toEpochMilli(), // triggerTimestamp (started at 0s)
                        CheckpointType.CHECKPOINT_TYPE,
                        time8s.toEpochMilli(), // completedTimestamp (completed at 8s)
                        new HashMap<>(),
                        new HashMap<>());

        try (MockedStatic<Instant> mockedInstant = Mockito.mockStatic(Instant.class)) {
            mockedInstant.when(Instant::now).thenReturn(time10s);

            CheckpointManager checkpointManager =
                    new CheckpointManager(
                            1L,
                            false,
                            RestoreMode.NONE,
                            null,
                            nodeEngine,
                            mockJobMaster,
                            planMap,
                            checkpointConfig,
                            server.getCheckpointService().getCheckpointStorage(),
                            executorService,
                            nodeEngine.getHazelcastInstance().getMap(IMAP_RUNNING_JOB_STATE),
                            server.getEngineContext(),
                            null) {
                        // This scheduler-only fixture has no deployed worker.
                        @Override
                        CompletableFuture<Long> getRunningExecutionId(TaskLocation location) {
                            return CompletableFuture.completedFuture(1L);
                        }

                        @Override
                        public void acknowledgeTask(TaskAcknowledgeOperation ackOperation) {
                            mockedInstant.when(Instant::now).thenReturn(time8s);
                            super.acknowledgeTask(ackOperation);
                        }

                        @Override
                        public CheckpointCoordinator getCheckpointCoordinator(int pipelineId) {

                            CheckpointCoordinator originalCoordinator =
                                    super.getCheckpointCoordinator(pipelineId);
                            CheckpointCoordinator spyCheckpointCoordinator =
                                    Mockito.spy(originalCoordinator);
                            Mockito.doAnswer(
                                            invocation -> {
                                                Object argument = invocation.getArgument(1);
                                                Assertions.assertEquals(
                                                        3000,
                                                        Integer.parseInt(argument.toString()),
                                                        "Checkpoint should be delayed by exactly 3 seconds (from 10s to 13s)");
                                                return invocation.callRealMethod();
                                            })
                                    .when(spyCheckpointCoordinator)
                                    .scheduleTriggerPendingCheckpoint(
                                            Mockito.any(CheckpointType.class), Mockito.anyLong());

                            Mockito.doReturn(new InvocationFuture[0])
                                    .when(spyCheckpointCoordinator)
                                    .notifyCheckpointCompleted(completedCheckpoint);
                            Mockito.doReturn(new InvocationFuture[0])
                                    .when(spyCheckpointCoordinator)
                                    .notifyCheckpointEnd(completedCheckpoint);

                            ReflectionUtils.setField(
                                    spyCheckpointCoordinator,
                                    "latestCompletedCheckpoint",
                                    completedCheckpoint);

                            return spyCheckpointCoordinator;
                        }
                    };

            ReflectionUtils.setField(
                    checkpointManager.getCheckpointCoordinator(1),
                    "latestTriggerTimestamp",
                    new AtomicLong(time0s.toEpochMilli()));
            checkpointManager.reportedPipelineRunning(1, true);

        } finally {
            executorService.shutdownNow();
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
        coordinator.registerDeployment(task1.getTaskGroupLocation(), 1L);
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

            CheckpointManager mockManager = mockCheckpointManagerWithWorker();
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
            Mockito.doReturn(true).when(spy2).notifyCompleted(Mockito.any());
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
            Mockito.doReturn(true).when(spy3).notifyCompleted(Mockito.any());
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
                            mockCheckpointManagerWithWorker(),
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
            Mockito.doReturn(true).when(spy).notifyCompleted(Mockito.any());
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
                            mockCheckpointManagerWithWorker(),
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
            Mockito.doReturn(true).when(spy).notifyCompleted(Mockito.any());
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
                            mockCheckpointManagerWithWorker(),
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
            Mockito.doReturn(true).when(spy).notifyCompleted(Mockito.any());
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
                            mockCheckpointManagerWithWorker(),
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
                            mockCheckpointManagerWithWorker(),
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
            Mockito.doReturn(true).when(restoreSpy).notifyCompleted(Mockito.any());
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

    private CheckpointManager mockCheckpointManagerWithWorker() {
        CheckpointManager manager = Mockito.mock(CheckpointManager.class);
        Mockito.when(manager.getRunningExecutionId(Mockito.any()))
                .thenReturn(CompletableFuture.completedFuture(1L));
        return manager;
    }

    /**
     * Helper: build a minimal {@link CheckpointCoordinator} whose external dependencies are all
     * mocked, so the test never touches Hazelcast / Hadoop I/O.
     */
    private CheckpointCoordinator buildMinimalCoordinator(ExecutorService executorService) {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setStorage(new CheckpointStorageConfig());

        TaskLocation taskLocation = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointPlan plan =
                CheckpointPlan.builder()
                        .pipelineId(1)
                        .pipelineSubtasks(Collections.singleton(taskLocation))
                        .startingSubtasks(Collections.singleton(taskLocation))
                        .build();

        CheckpointManager mockManager = mockCheckpointManagerWithWorker();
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

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true"})
    void notificationFailureDoesNotBlockOrCancelRestoredPipeline(boolean restore, boolean reject)
            throws Exception {
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        CheckpointManager manager =
                (CheckpointManager)
                        ReflectionUtils.getField(coordinator, "checkpointManager").get();
        JobMaster master = Mockito.mock(JobMaster.class);
        PhysicalPlan plan = Mockito.mock(PhysicalPlan.class);
        SubPlan pipeline = Mockito.mock(SubPlan.class);
        Mockito.when(pipeline.getPipelineId()).thenReturn(1);
        Mockito.when(plan.getPipelineList()).thenReturn(Collections.singletonList(pipeline));
        Mockito.when(master.getPhysicalPlan()).thenReturn(plan);
        Mockito.when(master.getExecutorService()).thenReturn(executor);
        CompletableFuture<Boolean> callbackHeldCoordinator = new CompletableFuture<>();
        Mockito.doAnswer(
                        call -> {
                            callbackHeldCoordinator.complete(Thread.holdsLock(coordinator));
                            return null;
                        })
                .when(master)
                .handleCheckpointError(1, false);
        if (reject) {
            Mockito.doThrow(new RejectedExecutionException("coordinator pool full"))
                    .when(executor)
                    .execute(Mockito.any());
        }
        ReflectionUtils.setField(manager, "jobMaster", master);
        Mockito.when(manager.getCheckpointCoordinator(1)).thenReturn(coordinator);
        Mockito.doCallRealMethod().when(manager).handleCheckpointError(1, false);
        Mockito.when(manager.sendOperationToMemberNode(Mockito.any()))
                .thenThrow(new IllegalStateException("worker left"));
        coordinator.registerDeployment(new TaskGroupLocation(1L, 1, 1), 1L);

        // Notification fails under the coordinator monitor. Restore takes the pipeline
        // monitor first, so acquiring it inline here would invert the lock order.
        coordinator.completePendingCheckpoint(newCompletedCheckpoint(1L));
        if (!reject) {
            Mockito.verify(master, Mockito.never()).handleCheckpointError(1, false);
            ArgumentCaptor<Runnable> callback = ArgumentCaptor.forClass(Runnable.class);
            Mockito.verify(executor).execute(callback.capture());
            if (restore) {
                coordinator.restoreCoordinator(false);
            }
            callback.getValue().run();
        }
        if (restore) {
            Mockito.verify(master, Mockito.never()).handleCheckpointError(1, false);
        } else {
            Assertions.assertFalse(callbackHeldCoordinator.get(5, TimeUnit.SECONDS));
            Mockito.verify(master).handleCheckpointError(1, false);
        }
        coordinator.cancelCheckpoint();
    }

    @Test
    void cancelDoesNotWaitForFailedPipelineCallback() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        CheckpointManager manager =
                (CheckpointManager)
                        ReflectionUtils.getField(coordinator, "checkpointManager").get();
        CountDownLatch notifyingPipeline = new CountDownLatch(1);
        CountDownLatch releasePipeline = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            notifyingPipeline.countDown();
                            releasePipeline.await();
                            return null;
                        })
                .when(manager)
                .handleCheckpointError(1, false);
        try {
            Future<?> failed =
                    executor.submit(
                            () -> {
                                // A failed worker notification can arrive inside synchronized
                                // completion.
                                synchronized (coordinator) {
                                    coordinator.reportCheckpointErrorFromTask(
                                            "failed notification");
                                }
                            });
            Assertions.assertTrue(notifyingPipeline.await(10, TimeUnit.SECONDS));
            // A pipeline holding its monitor must be able to observe the failed future
            // before the coordinator can finish notifying that pipeline.
            Future<Boolean> cancelled =
                    executor.submit(() -> coordinator.cancelCheckpoint().isDone());
            Assertions.assertTrue(cancelled.get(5, TimeUnit.SECONDS));
            releasePipeline.countDown();
            failed.get(10, TimeUnit.SECONDS);
        } finally {
            releasePipeline.countDown();
            executor.shutdownNow();
        }
    }

    private ScheduledExecutorService captureScheduler(CheckpointCoordinator coordinator)
            throws Exception {
        Field schedulerField = CheckpointCoordinator.class.getDeclaredField("scheduler");
        schedulerField.setAccessible(true);
        ((ScheduledExecutorService) schedulerField.get(coordinator)).shutdownNow();
        ScheduledExecutorService scheduler = Mockito.mock(ScheduledExecutorService.class);
        schedulerField.set(coordinator, scheduler);
        return scheduler;
    }

    @Test
    void timeoutRejectsFinalAcknowledgementBeforePipelineCleanup() throws Exception {
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        Mockito.doAnswer(
                        call -> {
                            ((Runnable) call.getArgument(0)).run();
                            return null;
                        })
                .when(executor)
                .execute(Mockito.any());
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        ScheduledExecutorService scheduler = captureScheduler(coordinator);
        CheckpointManager manager =
                (CheckpointManager)
                        ReflectionUtils.getField(coordinator, "checkpointManager").get();
        CheckpointStorage storage =
                (CheckpointStorage)
                        ReflectionUtils.getField(coordinator, "checkpointStorage").get();
        TaskLocation task = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointType type = CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE;
        Mockito.when(coordinator.getCheckpointIdCounter().getAndIncrement()).thenReturn(1L);
        coordinator.registerDeployment(task.getTaskGroupLocation(), 1L);

        // Deliver the last ACK while the pipeline is handling failure and the pending
        // checkpoint still exists. Run the completion continuation inline before cleanup.
        Mockito.doAnswer(
                        call -> {
                            coordinator.acknowledgeTask(
                                    new TaskAcknowledgeOperation(
                                            task,
                                            new CheckpointBarrier(
                                                    1L, System.currentTimeMillis(), type),
                                            Collections.emptyList()));
                            return null;
                        })
                .when(manager)
                .handleCheckpointError(1, false);

        coordinator.tryTriggerPendingCheckpoint(type);
        ArgumentCaptor<Runnable> timeout = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(scheduler)
                .schedule(timeout.capture(), Mockito.anyLong(), Mockito.eq(TimeUnit.MILLISECONDS));
        timeout.getValue().run();

        Mockito.verify(manager).handleCheckpointError(1, false);
        Mockito.verifyNoInteractions(storage);
        Mockito.verify(manager)
                .sendOperationToMemberNode(Mockito.any(CheckpointBarrierTriggerOperation.class));
        Mockito.verify(manager).sendOperationToMemberNode(Mockito.any());
        Assertions.assertEquals(
                CheckpointCoordinatorStatus.FAILED,
                coordinator.cancelCheckpoint().join().getCheckpointCoordinatorStatus());
        Mockito.verify(scheduler).shutdownNow();
    }

    @Test
    void scheduledRetryCannotStartCheckpointOnReplacement() throws Exception {
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        ScheduledExecutorService scheduler = captureScheduler(coordinator);
        try {
            coordinator.scheduleTriggerPendingCheckpoint(
                    CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE, 500L);
            ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
            Mockito.verify(scheduler)
                    .schedule(retry.capture(), Mockito.eq(500L), Mockito.eq(TimeUnit.MILLISECONDS));
            coordinator.restoreCoordinator(false);
            retry.getValue().run();
            Mockito.verifyNoInteractions(executor);
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
        } finally {
            coordinator.cancelCheckpoint();
        }
    }

    private enum DelayedCheckpointStage {
        REGISTRATION,
        DISPATCH,
        COMPLETION
    }

    @ParameterizedTest
    @EnumSource(DelayedCheckpointStage.class)
    void delayedCheckpointCannotAffectRestoredPipeline(DelayedCheckpointStage stage)
            throws Exception {
        ExecutorService executor = Mockito.mock(ExecutorService.class);
        CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
        TaskLocation task = new TaskLocation(new TaskGroupLocation(1L, 1, 1), 1, 1);
        CheckpointManager manager =
                (CheckpointManager)
                        ReflectionUtils.getField(coordinator, "checkpointManager").get();
        CheckpointStorage storage =
                (CheckpointStorage)
                        ReflectionUtils.getField(coordinator, "checkpointStorage").get();
        Map<?, ?> pending =
                (Map<?, ?>) ReflectionUtils.getField(coordinator, "pendingCheckpoints").get();
        AtomicInteger pendingCounter =
                (AtomicInteger) ReflectionUtils.getField(coordinator, "pendingCounter").get();
        AtomicReference<Runnable> first = new AtomicReference<>();
        AtomicBoolean reset = new AtomicBoolean();
        AtomicBoolean acknowledged = new AtomicBoolean();
        AtomicLong nextId = new AtomicLong(1L);
        Mockito.when(coordinator.getCheckpointIdCounter().getAndIncrement())
                .thenAnswer(call -> nextId.getAndIncrement());
        // Hold ID allocation until the trigger returns. Run subsequent continuations inline,
        // resetting immediately before the selected continuation runs.
        Mockito.doAnswer(
                        call -> {
                            Runnable work = call.getArgument(0);
                            if (first.compareAndSet(null, work)) {
                                return null;
                            }
                            boolean due =
                                    stage == DelayedCheckpointStage.REGISTRATION
                                            || (stage == DelayedCheckpointStage.DISPATCH
                                                    && pending.containsKey(1L))
                                            || acknowledged.get();
                            if (due && reset.compareAndSet(false, true)) {
                                coordinator.restoreCoordinator(false);
                                coordinator.registerDeployment(task.getTaskGroupLocation(), 2L);
                                coordinator.tryTriggerPendingCheckpoint(
                                        CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE);
                            }
                            work.run();
                            return null;
                        })
                .when(executor)
                .execute(Mockito.any());
        try {
            coordinator.registerDeployment(task.getTaskGroupLocation(), 1L);
            coordinator.tryTriggerPendingCheckpoint(CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE);
            first.get().run();
            if (stage == DelayedCheckpointStage.COMPLETION) {
                acknowledged.set(true);
                coordinator.acknowledgeTask(
                        new TaskAcknowledgeOperation(
                                task,
                                new CheckpointBarrier(
                                        1L,
                                        System.currentTimeMillis(),
                                        CheckpointType.SCHEMA_CHANGE_BEFORE_POINT_TYPE),
                                Collections.emptyList()));
            }
            Assertions.assertTrue(reset.get());
            Assertions.assertEquals(Collections.singleton(2L), pending.keySet());
            Mockito.verify(
                            manager,
                            Mockito.times(stage == DelayedCheckpointStage.COMPLETION ? 2 : 1))
                    .sendOperationToMemberNode(
                            Mockito.any(CheckpointBarrierTriggerOperation.class));
            Mockito.verifyNoInteractions(storage);
            Assertions.assertEquals(1, pendingCounter.get());
            Assertions.assertFalse(coordinator.waitCheckpointCoordinatorComplete().isDone());
        } finally {
            coordinator.cancelCheckpoint();
        }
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
    void cancelReleasesAdoptionLookup() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        CompletableFuture<Long> pending = new CompletableFuture<>();
        CountDownLatch lookupStarted = new CountDownLatch(1);
        try {
            CheckpointCoordinator coordinator = buildMinimalCoordinator(executor);
            CheckpointManager manager =
                    (CheckpointManager)
                            ReflectionUtils.getField(coordinator, "checkpointManager").get();
            Mockito.doAnswer(
                            invocation -> {
                                lookupStarted.countDown();
                                return pending;
                            })
                    .when(manager)
                    .getRunningExecutionId(Mockito.any());
            Future<?> restoring = executor.submit(() -> coordinator.restoreCoordinator(true));
            Assertions.assertTrue(lookupStarted.await(10, TimeUnit.SECONDS));
            Future<CheckpointCoordinatorState> cancellation =
                    executor.submit(() -> coordinator.cancelCheckpoint().join());
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.CANCELED,
                    cancellation.get(3, TimeUnit.SECONDS).getCheckpointCoordinatorStatus());
            restoring.get(3, TimeUnit.SECONDS);
            Assertions.assertTrue(coordinator.getPipelineTaskStatus().isEmpty());
        } finally {
            pending.complete(21L);
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @Test
    void adoptionFailureCanRetryWithAFreshWorker() {
        ExecutorService executor = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator coordinator = Mockito.spy(buildMinimalCoordinator(executor));
            CheckpointManager manager =
                    (CheckpointManager)
                            ReflectionUtils.getField(coordinator, "checkpointManager").get();
            CompletableFuture<Long> failed = new CompletableFuture<>();
            failed.completeExceptionally(new IllegalStateException("Worker left"));
            Mockito.when(manager.getRunningExecutionId(Mockito.any()))
                    .thenReturn(failed, CompletableFuture.completedFuture(22L));
            Mockito.doNothing()
                    .when(coordinator)
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));

            coordinator.restoreCoordinator(true);
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.FAILED,
                    coordinator
                            .waitCheckpointCoordinatorComplete()
                            .join()
                            .getCheckpointCoordinatorStatus());
            Mockito.verify(manager).handleCheckpointError(1, false);
            Mockito.verify(coordinator, Mockito.never())
                    .tryTriggerPendingCheckpoint(Mockito.any(CheckpointType.class));
            coordinator.restoreCoordinator(true);
            Mockito.verify(coordinator).tryTriggerPendingCheckpoint(CheckpointType.CHECKPOINT_TYPE);
        } finally {
            executor.shutdownNow();
        }
    }

    private static <T> T roundTrip(T operation) {
        com.hazelcast.internal.serialization.InternalSerializationService service =
                (com.hazelcast.internal.serialization.InternalSerializationService)
                        new DefaultSerializationServiceBuilder().build();
        try {
            return service.toObject(service.toData(operation));
        } finally {
            service.dispose();
        }
    }

    @Test
    void delayedMasterCannotNotifyReplacementAtTheSameLocation() throws Exception {
        ExecutorService executor = Executors.newCachedThreadPool();
        try {
            TaskGroupLocation group = new TaskGroupLocation(1L, 1, 1);
            TaskLocation location = new TaskLocation(group, 1, 1);
            CheckpointCoordinator oldOwner = buildMinimalCoordinator(executor);
            CheckpointCoordinator newOwner = buildMinimalCoordinator(executor);
            oldOwner.registerDeployment(group, 10L);
            newOwner.registerDeployment(group, 20L);
            TaskReportStatusOperation staleReport =
                    roundTrip(
                            new TaskReportStatusOperation(
                                    location, SeaTunnelTaskState.READY_START, 10L));
            Assertions.assertEquals(Long.valueOf(10L), staleReport.getExecutionId());
            newOwner.reportedTask(staleReport);
            Assertions.assertTrue(newOwner.getPipelineTaskStatus().isEmpty());

            SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
            TaskExecutionService worker = Mockito.mock(TaskExecutionService.class);
            TaskGroup replacement = Mockito.mock(TaskGroup.class);
            Task task = Mockito.mock(Task.class);
            TaskGroupContext context = new TaskGroupContext(20L, replacement, null, null);
            NodeEngine engine = Mockito.mock(NodeEngine.class);
            Address master = new Address("127.0.0.1", 5701);
            Address retired = new Address("127.0.0.1", 5702);
            Mockito.when(engine.getMasterAddress()).thenReturn(master);
            Mockito.when(server.getTaskExecutionService()).thenReturn(worker);
            Mockito.when(worker.getExecutionContext(group)).thenReturn(context);
            Mockito.when(worker.getActiveExecutionContext(group)).thenReturn(context);
            Mockito.when(replacement.getTask(location.getTaskID())).thenReturn(task);

            // The first send by the old owner happens after the successor has deployed its task.
            for (CheckpointCoordinator owner : Arrays.asList(oldOwner, newOwner)) {
                CheckpointManager manager =
                        (CheckpointManager)
                                ReflectionUtils.getField(owner, "checkpointManager").get();
                owner.notifyCheckpointCompleted(newCompletedCheckpoint(5L));
                ArgumentCaptor<TaskOperation> sent = ArgumentCaptor.forClass(TaskOperation.class);
                Mockito.verify(manager).sendOperationToMemberNode(sent.capture());
                TaskOperation message = roundTrip(sent.getValue());
                message.setService(server);
                message.setNodeEngine(engine);
                // Same current master address exercises the deployment fence independently.
                OperationAccessor.setCallerAddress(message, master);
                if (owner == oldOwner) {
                    Assertions.assertThrows(Exception.class, message::runInternal);
                    Mockito.verifyNoInteractions(task);
                } else {
                    message.runInternal();
                    Mockito.verify(task).notifyCheckpointComplete(5L);
                }
            }

            for (DeploymentCheckpointOperation original :
                    Arrays.asList(
                            new CheckpointBarrierTriggerOperation(
                                    new CheckpointBarrier(5L, 1L, CheckpointType.CHECKPOINT_TYPE),
                                    location),
                            new NotifyTaskStartOperation(location),
                            new NotifyTaskRestoreOperation(location, Collections.emptyList()),
                            new CheckpointEndOperation(location, 5L, true))) {
                DeploymentCheckpointOperation message = roundTrip(original.forExecution(10L));
                message.setService(server);
                message.setNodeEngine(engine);
                OperationAccessor.setCallerAddress(message, master);
                Assertions.assertThrows(Exception.class, message::runInternal);
            }
            Mockito.verifyNoMoreInteractions(task);
            GetTaskExecutionIdOperation adopt = new GetTaskExecutionIdOperation(location);
            adopt.setService(server);
            adopt.setNodeEngine(engine);
            OperationAccessor.setCallerAddress(adopt, retired);
            Assertions.assertThrows(IllegalStateException.class, adopt::runInternal);
            OperationAccessor.setCallerAddress(adopt, master);
            adopt.runInternal();
            Assertions.assertEquals(20L, adopt.getResponse());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * A completion notification waits for its workers while it holds the coordinator monitor.
     * Cancelling the coordinator must end that wait instead of queueing behind it: a worker that
     * left the cluster only answers once the invocation retries are exhausted.
     */
    @Test
    void testCancelReleasesCompletionNotificationWaitingForWorker() throws Exception {
        ExecutorService executorService = Executors.newCachedThreadPool();
        InvocationFuture<?> workerReply = Mockito.mock(InvocationFuture.class);
        Mockito.doCallRealMethod().when(workerReply).obtrudeValue(null);
        try {
            CheckpointCoordinator spy = Mockito.spy(buildMinimalCoordinator(executorService));
            CountDownLatch notificationSent = new CountDownLatch(1);
            // Keep the worker silent until the assertion finishes, including the failure path.
            Mockito.doAnswer(
                            invocation -> {
                                notificationSent.countDown();
                                return new InvocationFuture<?>[] {workerReply};
                            })
                    .when(spy)
                    .notifyCheckpointCompleted(Mockito.any());
            AtomicInteger pendingCounter =
                    (AtomicInteger)
                            ReflectionUtils.getField(spy, "pendingCounter")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "pendingCounter field not found"));
            pendingCounter.set(1);

            Future<?> completion =
                    executorService.submit(
                            () -> spy.completePendingCheckpoint(newCompletedCheckpoint(1L)));
            Assertions.assertTrue(
                    notificationSent.await(10, TimeUnit.SECONDS),
                    "the completion notification was never sent");

            Future<CheckpointCoordinatorState> cancellation =
                    executorService.submit(() -> spy.cancelCheckpoint().join());
            CheckpointCoordinatorState state;
            try {
                state = cancellation.get(10, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError(
                        "cancelCheckpoint is blocked behind the completion notification", e);
            }
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.CANCELED, state.getCheckpointCoordinatorStatus());

            completion.get(10, TimeUnit.SECONDS);
            Assertions.assertEquals(
                    0,
                    pendingCounter.get(),
                    "a cancelled notification must not run the completion bookkeeping");
        } finally {
            workerReply.obtrudeValue(null);
            executorService.shutdownNow();
            Assertions.assertTrue(executorService.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    /**
     * A notification failure that surfaces after the coordinator was cancelled and restored belongs
     * to the cancelled run and must not fail the restored coordinator.
     */
    @Test
    void testNotificationFailureAfterCancelDoesNotFailRestoredCoordinator() {
        ExecutorService executorService = Executors.newCachedThreadPool();
        try {
            CheckpointCoordinator spy = Mockito.spy(buildMinimalCoordinator(executorService));
            CheckpointManager manager =
                    (CheckpointManager)
                            ReflectionUtils.getField(spy, "checkpointManager")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "checkpointManager field not found"));
            Mockito.doAnswer(
                            invocation -> {
                                spy.cancelCheckpoint().join();
                                spy.restoreCoordinator(false);
                                throw new IllegalStateException("the target worker left");
                            })
                    .when(spy)
                    .notifyCheckpointCompleted(Mockito.any());

            spy.completePendingCheckpoint(newCompletedCheckpoint(1L));

            Assertions.assertFalse(
                    spy.waitCheckpointCoordinatorComplete().isDone(),
                    "the restored coordinator must not be completed by the cancelled run");
            Mockito.verify(manager, Mockito.never())
                    .handleCheckpointError(Mockito.anyInt(), Mockito.anyBoolean());
        } finally {
            executorService.shutdownNow();
        }
    }

    private static CompletedCheckpoint newCompletedCheckpoint(long checkpointId) {
        return new CompletedCheckpoint(
                1L,
                1,
                checkpointId,
                System.currentTimeMillis(),
                CheckpointType.CHECKPOINT_TYPE,
                System.currentTimeMillis(),
                new HashMap<>(),
                new HashMap<>());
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
                    .notifyCompleted(Mockito.any());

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
            Mockito.doReturn(false).when(spy).notifyCompleted(Mockito.any());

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
            ReflectionUtils.invoke(
                    spy, "allTaskReady", ReflectionUtils.getField(spy, "notifyAbortFuture").get());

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
            Mockito.doReturn(false).when(spy).notifyCompleted(Mockito.any());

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
        CheckpointManager mockManager = mockCheckpointManagerWithWorker();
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

        ReflectionUtils.invoke(
                coordinator,
                "restoreTaskState",
                new Class<?>[] {TaskLocation.class, long.class},
                new Object[] {coordinatorTask, 1L});
        for (TaskLocation subtask : subtasks) {
            ReflectionUtils.invoke(
                    coordinator,
                    "restoreTaskState",
                    new Class<?>[] {TaskLocation.class, long.class},
                    new Object[] {subtask, 1L});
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
