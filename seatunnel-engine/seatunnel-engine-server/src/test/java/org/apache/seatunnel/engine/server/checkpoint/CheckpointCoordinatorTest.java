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
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.checkpoint.operation.NotifyTaskRestoreOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskReportStatusOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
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

        CheckpointManager mockManager = Mockito.mock(CheckpointManager.class);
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

    private static final ActionStateKey SINK_WRITER_KEY =
            new ActionStateKey("ActionStateKey - sink");
    private static final ActionStateKey SINK_COMMIT_INFO_KEY =
            new ActionStateKey("ActionStateKey - sink - commit info");
    private static final Set<ActionStateKey> WRITER_ONLY = Collections.singleton(SINK_WRITER_KEY);
    private static final Set<ActionStateKey> WRITER_AND_COMMIT_INFO =
            new HashSet<>(Arrays.asList(SINK_WRITER_KEY, SINK_COMMIT_INFO_KEY));
    private static final TaskLocation COMMIT_INFO_SINK =
            new TaskLocation(new TaskGroupLocation(1L, 1, 20), 0, 0);
    private static final String RESTORE_RUN_KEY = "checkpoint_state_1_1_restore_run";

    /**
     * {@code -r} from checkpoint 5: the first deployment, a pipeline restore and a new master that
     * takes over after the store of checkpoint 6 failed all restore 5 without replaying its commit
     * info.
     */
    @Test
    void testRestoreRunNeverReplaysItsBaseline() throws Exception {
        Assertions.assertTrue(CommitInfoStateKeys.isCommitInfoKey(SINK_COMMIT_INFO_KEY));
        Assertions.assertFalse(CommitInfoStateKeys.isCommitInfoKey(SINK_WRITER_KEY));
        IMap<Object, Object> jobState = newJobStateMap();
        Map<Long, PipelineState> storedStates = new ConcurrentHashMap<>();
        CheckpointStorage storage = capturingStorage(storedStates, 6L);
        RestoreRunRecord record;
        try (CommitInfoRestoreProbe run =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true)) {
            Assertions.assertEquals(RESTORE_RUN_KEY, run.coordinator.getRestoreRunImapKey());
            // Written when the coordinator is created, before any task asks for its state.
            record = (RestoreRunRecord) jobState.get(RESTORE_RUN_KEY);
            Assertions.assertEquals(5L, record.getBaselineCheckpointId());
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(false));
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(true));
            Assertions.assertThrows(IllegalStateException.class, () -> run.complete(6L));
        }
        Assertions.assertTrue(storedStates.isEmpty());
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), true, true)) {
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(false));
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(true));
            // The new master keeps the record of the run instead of starting a new one.
            Assertions.assertEquals(record, jobState.get(RESTORE_RUN_KEY));
        }
        // Without its record a new master starts a new token and replays nothing stored before.
        jobState.remove(RESTORE_RUN_KEY);
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), true, true)) {
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(false));
            Assertions.assertNotEquals(
                    record.getRunToken(),
                    ((RestoreRunRecord) jobState.get(RESTORE_RUN_KEY)).getRunToken());
        }
    }

    /**
     * {@code -r} from checkpoint 5, then the run stores checkpoint 6 with its token: a pipeline
     * restore and a new master replay the commit info of 6, never the one of 5.
     */
    @Test
    void testRestoreRunReplaysOnlyCheckpointsItStored() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        Map<Long, PipelineState> storedStates = new ConcurrentHashMap<>();
        CheckpointStorage storage = capturingStorage(storedStates, -1L);
        try (CommitInfoRestoreProbe run =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true)) {
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(false));
            run.complete(6L);
            Assertions.assertEquals(
                    ((RestoreRunRecord) jobState.get(RESTORE_RUN_KEY)).getRunToken(),
                    restoreRunToken(storedStates.get(6L)));
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, run.restoredKeys(true));
        }
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, storedStates.get(6L), true, true)) {
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(false));
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(true));
        }
        // A master that restores 5 again still does not replay it.
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), true, true)) {
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(false));
        }
    }

    /**
     * The master is lost while it stores checkpoint 7: the new master restores the latest stored
     * checkpoint 6, which the run stored, and replays its commit info.
     */
    @Test
    void testCheckpointNotStoredKeepsTheStoredOneReplayable() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        Map<Long, PipelineState> storedStates = new ConcurrentHashMap<>();
        CheckpointStorage storage = capturingStorage(storedStates, 7L);
        try (CommitInfoRestoreProbe run =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true)) {
            run.complete(6L);
            Assertions.assertThrows(IllegalStateException.class, () -> run.complete(7L));
        }
        Assertions.assertFalse(storedStates.containsKey(7L));
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, storedStates.get(6L), true, true)) {
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(false));
        }
    }

    /**
     * A run started with {@code -r} from 5 stores 6 and ends. The user starts the job from 5 again,
     * and the new run reuses id 6. The master is lost before the new run stored its own 6, so the
     * new master restores the earlier run's 6: its commit info is not replayed. Once the new run
     * stored its own 6, a restore from it replays.
     */
    @Test
    void testCheckpointOfAnEarlierRunAtAReusedIdIsNotReplayed() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        Map<Long, PipelineState> storedStates = new ConcurrentHashMap<>();
        CheckpointStorage storage = capturingStorage(storedStates, -1L);
        try (CommitInfoRestoreProbe firstRun =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true)) {
            firstRun.complete(6L);
        }
        PipelineState earlierRunsCheckpoint6 = storedStates.remove(6L);
        try (CommitInfoRestoreProbe secondRun =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true)) {
            Assertions.assertEquals(WRITER_ONLY, secondRun.restoredKeys(false));
        }
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, earlierRunsCheckpoint6, true, true)) {
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(false));
            newMaster.complete(6L);
        }
        Assertions.assertNotEquals(
                restoreRunToken(earlierRunsCheckpoint6), restoreRunToken(storedStates.get(6L)));
        try (CommitInfoRestoreProbe nextMaster =
                new CommitInfoRestoreProbe(jobState, storage, storedStates.get(6L), true, true)) {
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, nextMaster.restoredKeys(false));
        }
    }

    /**
     * The token keeps the stored format: a checkpoint stored before it existed reads back with no
     * token, and a checkpoint with a token reads back in the previous class shape.
     */
    @Test
    void testRestoreRunTokenKeepsTheStoredCheckpointFormat() {
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        CompletedCheckpoint current = checkpointWithCommitInfo(6L);
        current.setRestoreRunToken("run-1");
        LegacyCompletedCheckpoint legacy = new LegacyCompletedCheckpoint(current);

        CompletedCheckpoint fromLegacy =
                serializer.deserialize(serializer.serialize(legacy), CompletedCheckpoint.class);
        Assertions.assertNull(fromLegacy.getRestoreRunToken());
        Assertions.assertEquals(6L, fromLegacy.getCheckpointId());
        Assertions.assertEquals(2L, fromLegacy.getCompletedTimestamp());
        Assertions.assertEquals(
                current.getTaskStates().keySet(), fromLegacy.getTaskStates().keySet());

        LegacyCompletedCheckpoint fromCurrent =
                serializer.deserialize(
                        serializer.serialize(current), LegacyCompletedCheckpoint.class);
        Assertions.assertEquals(6L, fromCurrent.checkpointId);
        Assertions.assertEquals(2L, fromCurrent.completedTimestamp);
        Assertions.assertEquals(current.getTaskStates().keySet(), fromCurrent.taskStates.keySet());
    }

    /**
     * A checkpoint stored before this change, in the previous class shape and without the commit
     * info key, restores only the writer state, on an automatic recovery and on a {@code -r} run.
     */
    @Test
    void testCheckpointStoredBeforeTheCommitInfoRestoresAsBefore() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(
                        jobState, storage, storedBeforeTheCommitInfo(5L), true, false)) {
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(false));
            Assertions.assertEquals(WRITER_ONLY, newMaster.restoredKeys(true));
        }
        try (CommitInfoRestoreProbe run =
                new CommitInfoRestoreProbe(
                        jobState, storage, storedBeforeTheCommitInfo(5L), false, true)) {
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(false));
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(true));
        }
    }

    /**
     * A {@code -r} run whose sink has no restorable committer keeps no record: its checkpoints hold
     * no commit info, so nothing changes for it.
     */
    @Test
    void testRestoreRunWithoutRestorableSinkKeepsNoRecord() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        try (CommitInfoRestoreProbe run =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), false, true, false)) {
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(false));
            run.complete(6L);
            Assertions.assertEquals(WRITER_ONLY, run.restoredKeys(true));
        }
        Assertions.assertFalse(jobState.containsKey(RESTORE_RUN_KEY));
    }

    /**
     * A job not started with {@code -r} replays on every automatic recovery and keeps no record.
     */
    @Test
    void testRunWithoutRestoreReplaysOnAutomaticRecovery() throws Exception {
        IMap<Object, Object> jobState = newJobStateMap();
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        try (CommitInfoRestoreProbe newMaster =
                new CommitInfoRestoreProbe(jobState, storage, stored(5L), true, false)) {
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(false));
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(true));
            newMaster.complete(6L);
            Assertions.assertEquals(WRITER_AND_COMMIT_INFO, newMaster.restoredKeys(true));
        }
        Assertions.assertFalse(jobState.containsKey(RESTORE_RUN_KEY));
    }

    /**
     * Storage that keeps each stored checkpoint by id and fails the store of {@code failingId},
     * like a master lost while storing it.
     */
    private static CheckpointStorage capturingStorage(
            Map<Long, PipelineState> storedStates, long failingId) throws Exception {
        CheckpointStorage storage = Mockito.mock(CheckpointStorage.class);
        Mockito.when(storage.storeCheckPoint(Mockito.any()))
                .thenAnswer(
                        invocation -> {
                            PipelineState state = invocation.getArgument(0);
                            if (state.getCheckpointId() == failingId) {
                                throw new IllegalStateException(
                                        "master lost while storing " + failingId);
                            }
                            storedStates.put(state.getCheckpointId(), state);
                            return "stored";
                        });
        return storage;
    }

    private static String restoreRunToken(PipelineState state) {
        return new ProtoStuffSerializer()
                .deserialize(state.getStates(), CompletedCheckpoint.class)
                .getRestoreRunToken();
    }

    /** The fields of {@link CompletedCheckpoint} before the restore run token, in their order. */
    private static final class LegacyCompletedCheckpoint {
        private long jobId;
        private int pipelineId;
        private long checkpointId;
        private long triggerTimestamp;
        private CheckpointType checkpointType;
        private long completedTimestamp;
        private Map<ActionStateKey, ActionState> taskStates;
        private Map<Long, TaskStatistics> taskStatistics;
        private volatile boolean isRestored;

        LegacyCompletedCheckpoint(CompletedCheckpoint checkpoint) {
            this.jobId = checkpoint.getJobId();
            this.pipelineId = checkpoint.getPipelineId();
            this.checkpointId = checkpoint.getCheckpointId();
            this.triggerTimestamp = checkpoint.getCheckpointTimestamp();
            this.checkpointType = checkpoint.getCheckpointType();
            this.completedTimestamp = checkpoint.getCompletedTimestamp();
            this.taskStates = checkpoint.getTaskStates();
            this.taskStatistics = checkpoint.getTaskStatistics();
            this.isRestored = checkpoint.isRestored();
        }
    }

    private IMap<Object, Object> newJobStateMap() {
        return nodeEngine.getHazelcastInstance().getMap("commit-info-restore-" + UUID.randomUUID());
    }

    /** A checkpoint of pipeline 1 of job 1 holding a sink's writer state and commit info. */
    private static CompletedCheckpoint checkpointWithCommitInfo(long checkpointId) {
        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        for (ActionStateKey key : Arrays.asList(SINK_WRITER_KEY, SINK_COMMIT_INFO_KEY)) {
            ActionState actionState = new ActionState(key, 1);
            actionState.reportState(
                    0,
                    new ActionSubtaskState(
                            key,
                            0,
                            Collections.singletonList(
                                    key.getName().getBytes(StandardCharsets.UTF_8))));
            taskStates.put(key, actionState);
        }
        return new CompletedCheckpoint(
                1L,
                1,
                checkpointId,
                1L,
                CheckpointType.CHECKPOINT_TYPE,
                2L,
                taskStates,
                Collections.emptyMap());
    }

    private static PipelineState storedBeforeTheCommitInfo(long checkpointId) {
        CompletedCheckpoint checkpoint = checkpointWithCommitInfo(checkpointId);
        checkpoint.getTaskStates().remove(SINK_COMMIT_INFO_KEY);
        return PipelineState.builder()
                .jobId("1")
                .pipelineId(1)
                .checkpointId(checkpointId)
                .states(
                        new ProtoStuffSerializer()
                                .serialize(new LegacyCompletedCheckpoint(checkpoint)))
                .build();
    }

    private static PipelineState stored(long checkpointId) {
        return PipelineState.builder()
                .jobId("1")
                .pipelineId(1)
                .checkpointId(checkpointId)
                .states(
                        new ProtoStuffSerializer()
                                .serialize(checkpointWithCommitInfo(checkpointId)))
                .build();
    }

    /**
     * A real coordinator of a one-sink pipeline, restored from a stored checkpoint, whose task
     * restores are captured instead of being sent to a worker.
     */
    private static final class CommitInfoRestoreProbe implements AutoCloseable {
        private final List<NotifyTaskRestoreOperation> sent =
                Collections.synchronizedList(new ArrayList<>());
        private final ExecutorService executor = Executors.newCachedThreadPool();
        private final CheckpointCoordinator coordinator;

        CommitInfoRestoreProbe(
                IMap<Object, Object> jobState,
                CheckpointStorage storage,
                PipelineState restoredFrom,
                boolean masterFailoverRestore,
                boolean explicitRestoreRun) {
            this(jobState, storage, restoredFrom, masterFailoverRestore, explicitRestoreRun, true);
        }

        /**
         * @param restorableSink false for a sink without a restorable committer (no commit info
         *     key)
         */
        CommitInfoRestoreProbe(
                IMap<Object, Object> jobState,
                CheckpointStorage storage,
                PipelineState restoredFrom,
                boolean masterFailoverRestore,
                boolean explicitRestoreRun,
                boolean restorableSink) {
            Map<ActionStateKey, Integer> pipelineActions = new HashMap<>();
            pipelineActions.put(SINK_WRITER_KEY, 1);
            Set<Tuple2<ActionStateKey, Integer>> sinkActions = new HashSet<>();
            sinkActions.add(Tuple2.tuple2(SINK_WRITER_KEY, 0));
            if (restorableSink) {
                pipelineActions.put(SINK_COMMIT_INFO_KEY, 1);
                sinkActions.add(Tuple2.tuple2(SINK_COMMIT_INFO_KEY, 0));
            }
            Map<TaskLocation, Set<Tuple2<ActionStateKey, Integer>>> subtaskActions =
                    new HashMap<>();
            subtaskActions.put(COMMIT_INFO_SINK, sinkActions);
            CheckpointPlan plan =
                    CheckpointPlan.builder()
                            .pipelineId(1)
                            .pipelineSubtasks(Collections.singleton(COMMIT_INFO_SINK))
                            .startingSubtasks(Collections.emptySet())
                            .pipelineActions(pipelineActions)
                            .subtaskActions(subtaskActions)
                            .build();
            CheckpointConfig config = new CheckpointConfig();
            config.setStorage(new CheckpointStorageConfig());
            config.setCheckpointInterval(60000);
            CheckpointManager manager = Mockito.mock(CheckpointManager.class);
            Mockito.when(manager.sendOperationToMemberNode(Mockito.any()))
                    .thenAnswer(
                            invocation -> {
                                if (invocation.getArgument(0)
                                        instanceof NotifyTaskRestoreOperation) {
                                    sent.add(invocation.getArgument(0));
                                }
                                return Mockito.mock(InvocationFuture.class);
                            });
            coordinator =
                    Mockito.spy(
                            new CheckpointCoordinator(
                                    manager,
                                    storage,
                                    config,
                                    1L,
                                    plan,
                                    Mockito.mock(CheckpointIDCounter.class),
                                    restoredFrom,
                                    executor,
                                    jobState,
                                    true,
                                    masterFailoverRestore,
                                    explicitRestoreRun,
                                    null));
            Mockito.doNothing().when(coordinator).tryTriggerPendingCheckpoint(Mockito.any());
            Mockito.doReturn(true).when(coordinator).notifyCompleted(Mockito.any());
        }

        /**
         * The state keys of the next restore of the sink task, after a pipeline restore if asked.
         */
        Set<ActionStateKey> restoredKeys(boolean pipelineRestore) throws Exception {
            int before = sent.size();
            if (pipelineRestore) {
                coordinator.restoreCoordinator(false);
            }
            coordinator.reportedTask(
                    new TaskReportStatusOperation(
                            COMMIT_INFO_SINK, SeaTunnelTaskState.WAITING_RESTORE));
            long deadline = System.currentTimeMillis() + 10000;
            while (sent.size() <= before && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            Assertions.assertEquals(before + 1, sent.size());
            List<ActionSubtaskState> states =
                    (List<ActionSubtaskState>)
                            ReflectionUtils.getField(sent.get(before), "restoredState").get();
            return states.stream().map(ActionSubtaskState::getStateKey).collect(Collectors.toSet());
        }

        void complete(long checkpointId) {
            coordinator.completePendingCheckpoint(checkpointWithCommitInfo(checkpointId));
        }

        @Override
        public void close() {
            coordinator.cleanPendingCheckpoint(CheckpointCloseReason.CHECKPOINT_COORDINATOR_RESET);
            executor.shutdownNow();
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
