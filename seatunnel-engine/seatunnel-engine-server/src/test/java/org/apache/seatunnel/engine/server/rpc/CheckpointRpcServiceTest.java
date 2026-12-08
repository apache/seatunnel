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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroup;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.task.SinkAggregatedCommitterTask;
import org.apache.seatunnel.engine.server.task.statemachine.SeaTunnelTaskState;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

class CheckpointRpcServiceTest {

    private InMemoryRpcDispatcher dispatcher;
    private SeaTunnelServer server;
    private JobMaster jobMaster;
    private CheckpointManager checkpointManager;

    @BeforeEach
    void setUp() {
        dispatcher = new InMemoryRpcDispatcher();
        server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = Mockito.mock(CoordinatorService.class);
        jobMaster = Mockito.mock(JobMaster.class);
        checkpointManager = Mockito.mock(CheckpointManager.class);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
        Mockito.when(coordinatorService.getJobMaster(7L)).thenReturn(jobMaster);
        Mockito.when(jobMaster.getCheckpointManager()).thenReturn(checkpointManager);
    }

    @Test
    void registersEveryCheckpointMethod() {
        CheckpointRpcService.register(dispatcher, server);

        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.CLOSE_IDLE_READER).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.LAST_CHECKPOINT_NOTIFY).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.SCHEMA_CHANGE_BEFORE).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.SCHEMA_CHANGE_AFTER).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.CHECKPOINT_END).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.CHECKPOINT_FINISHED).isPresent());
        Assertions.assertTrue(
                dispatcher.handler(CheckpointRpc.CHECKPOINT_ERROR_REPORT).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.TASK_ACKNOWLEDGE).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.TRIGGER_BARRIER).isPresent());
        Assertions.assertTrue(dispatcher.handler(CheckpointRpc.SINK_PREPARE_COMMIT).isPresent());
    }

    @Test
    void taskAcknowledgeRoundTripsBarrierAndStates() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        Set<TaskLocation> prepareClose = new HashSet<>();
        prepareClose.add(new TaskLocation(new TaskGroupLocation(7L, 3, 43L), 6L, 1));
        Set<TaskLocation> closed = new HashSet<>();
        closed.add(new TaskLocation(new TaskGroupLocation(7L, 3, 44L), 7L, 0));
        CheckpointBarrier barrier =
                new CheckpointBarrier(
                        11L, 1234L, CheckpointType.SAVEPOINT_TYPE, prepareClose, closed);
        List<ActionSubtaskState> states =
                Collections.singletonList(
                        new ActionSubtaskState(
                                new ActionStateKey("state-key"),
                                3,
                                Arrays.asList(new byte[] {1, 2}, new byte[0])));

        CheckpointRpc.TaskAcknowledgeRequest decoded =
                CheckpointRpc.decodeTaskAcknowledgeRequest(
                        CheckpointRpc.encodeTaskAcknowledgeRequest(location, barrier, states));

        Assertions.assertEquals(location, decoded.getTaskLocation());
        Assertions.assertEquals(11L, decoded.getBarrier().getId());
        Assertions.assertEquals(1234L, decoded.getBarrier().getTimestamp());
        Assertions.assertEquals(
                CheckpointType.SAVEPOINT_TYPE, decoded.getBarrier().getCheckpointType());
        Assertions.assertEquals(prepareClose, decoded.getBarrier().getPrepareCloseTasks());
        Assertions.assertEquals(closed, decoded.getBarrier().getClosedTasks());
        Assertions.assertEquals(1, decoded.getStates().size());
        ActionSubtaskState state = decoded.getStates().get(0);
        Assertions.assertEquals("state-key", state.getStateKey().getName());
        Assertions.assertEquals(3, state.getIndex());
        Assertions.assertArrayEquals(new byte[] {1, 2}, state.getState().get(0));
        Assertions.assertArrayEquals(new byte[0], state.getState().get(1));
    }

    @Test
    void taskAcknowledgeReachesTheCheckpointManager() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        CheckpointBarrier barrier =
                new CheckpointBarrier(11L, 1234L, CheckpointType.CHECKPOINT_TYPE);
        List<ActionSubtaskState> states = Collections.emptyList();

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.TASK_ACKNOWLEDGE,
                        CheckpointRpc.encodeTaskAcknowledgeRequest(location, barrier, states)));

        Mockito.verify(checkpointManager)
                .acknowledgeTask(Mockito.eq(location), Mockito.eq(barrier), Mockito.eq(states));
    }

    @Test
    void taskBarrierRoundTripsBarrierAndTask() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        CheckpointBarrier barrier =
                new CheckpointBarrier(11L, 1234L, CheckpointType.CHECKPOINT_TYPE);

        CheckpointRpc.TaskBarrierRequest decoded =
                CheckpointRpc.decodeTaskBarrierRequest(
                        CheckpointRpc.encodeTaskBarrierRequest(location, barrier));

        Assertions.assertEquals(location, decoded.getTaskLocation());
        Assertions.assertEquals(11L, decoded.getBarrier().getId());
        Assertions.assertEquals(1234L, decoded.getBarrier().getTimestamp());
        Assertions.assertEquals(
                CheckpointType.CHECKPOINT_TYPE, decoded.getBarrier().getCheckpointType());
    }

    @Test
    void triggerBarrierDeliversTheBarrierToTheTask() throws Exception {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        Task task = Mockito.mock(Task.class);
        TaskExecutionService taskExecutionService = mockRunningTask(location, task);
        TaskExecutionContext taskContext = Mockito.mock(TaskExecutionContext.class);
        Mockito.when(task.getExecutionContext()).thenReturn(taskContext);
        Mockito.when(taskContext.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.doAnswer(
                        invocation -> {
                            invocation.getArgument(1, Runnable.class).run();
                            return null;
                        })
                .when(taskExecutionService)
                .asyncExecuteFunction(
                        Mockito.eq(location.getTaskGroupLocation()), Mockito.any(Runnable.class));
        CheckpointBarrier barrier =
                new CheckpointBarrier(11L, 1234L, CheckpointType.CHECKPOINT_TYPE);
        CheckpointRpcService.register(dispatcher, server);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.TRIGGER_BARRIER,
                        CheckpointRpc.encodeTaskBarrierRequest(location, barrier)));

        Mockito.verify(task).triggerBarrier(Mockito.eq(barrier));
    }

    @Test
    void sinkPrepareCommitRoundTripsBarrierAndCommitInfos() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        CheckpointBarrier barrier =
                new CheckpointBarrier(11L, 1234L, CheckpointType.CHECKPOINT_TYPE);

        CheckpointRpc.SinkPrepareCommitRequest decoded =
                CheckpointRpc.decodeSinkPrepareCommitRequest(
                        CheckpointRpc.encodeSinkPrepareCommitRequest(
                                location, barrier, new byte[] {9, 8, 7}));

        Assertions.assertEquals(location, decoded.getTaskLocation());
        Assertions.assertEquals(11L, decoded.getBarrier().getId());
        Assertions.assertArrayEquals(new byte[] {9, 8, 7}, decoded.getCommitInfos());
    }

    @SuppressWarnings("unchecked")
    @Test
    void sinkPrepareCommitReachesTheCommitterTask() throws Exception {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        SinkAggregatedCommitterTask committerTask = Mockito.mock(SinkAggregatedCommitterTask.class);
        Serializer<Object> serializer = Mockito.mock(Serializer.class);
        Object commitInfo = new Object();
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.when(taskExecutionService.getTask(location)).thenReturn((Task) committerTask);
        Mockito.when(taskExecutionService.getExecutionContext(location.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(committerTask.getTaskID()).thenReturn(5L);
        Mockito.when(groupContext.getClassLoader(5L)).thenReturn(getClass().getClassLoader());
        Mockito.when(committerTask.getCommitInfoSerializer()).thenReturn(serializer);
        Mockito.when(serializer.deserialize(Mockito.any())).thenReturn(commitInfo);
        CheckpointBarrier barrier =
                new CheckpointBarrier(11L, 1234L, CheckpointType.CHECKPOINT_TYPE);
        CheckpointRpcService.register(dispatcher, server);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.SINK_PREPARE_COMMIT,
                        CheckpointRpc.encodeSinkPrepareCommitRequest(
                                location, barrier, new byte[] {9})));

        Mockito.verify(committerTask).receivedWriterCommitInfo(11L, commitInfo);
        Mockito.verify(committerTask).triggerBarrier(barrier);
    }

    @Test
    void taskLocationRoundTripsIdentityFields() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        TaskLocation decoded =
                CheckpointRpc.decodeTaskLocationRequest(
                        CheckpointRpc.encodeTaskLocationRequest(location));

        Assertions.assertEquals(location.getTaskID(), decoded.getTaskID());
        Assertions.assertEquals(2, decoded.getTaskIndex());
        Assertions.assertEquals(7L, decoded.getTaskGroupLocation().getJobId());
        Assertions.assertEquals(3, decoded.getTaskGroupLocation().getPipelineId());
        Assertions.assertEquals(42L, decoded.getTaskGroupLocation().getTaskGroupId());
    }

    private TaskExecutionService mockRunningTask(TaskLocation location, Task task) {
        TaskExecutionService taskExecutionService = Mockito.mock(TaskExecutionService.class);
        TaskGroupContext groupContext = Mockito.mock(TaskGroupContext.class);
        TaskGroup taskGroup = Mockito.mock(TaskGroup.class);
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
        Mockito.when(taskExecutionService.getExecutionContext(location.getTaskGroupLocation()))
                .thenReturn(groupContext);
        Mockito.when(groupContext.getTaskGroup()).thenReturn(taskGroup);
        Mockito.when(taskGroup.getTask(location.getTaskID())).thenReturn(task);
        Mockito.when(groupContext.getClassLoader(location.getTaskID()))
                .thenReturn(getClass().getClassLoader());
        return taskExecutionService;
    }

    @Test
    void closeIdleReaderAndLastCheckpointNotifyReachTheCheckpointManager() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CLOSE_IDLE_READER,
                        CheckpointRpc.encodeJobTaskRequest(7L, location)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.LAST_CHECKPOINT_NOTIFY,
                        CheckpointRpc.encodeJobTaskRequest(7L, location)));

        Mockito.verify(checkpointManager).readyToCloseIdleTask(Mockito.eq(location));
        Mockito.verify(checkpointManager).readyToClose(Mockito.eq(location));
    }

    @Test
    void checkpointNotificationsReachTheTask() throws Exception {
        Task task = Mockito.mock(Task.class);
        mockRunningTask(new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2), task);
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CHECKPOINT_END,
                        CheckpointRpc.encodeTaskCheckpointRequest(location, 11L, true)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CHECKPOINT_FINISHED,
                        CheckpointRpc.encodeTaskCheckpointRequest(location, 11L, true)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CHECKPOINT_FINISHED,
                        CheckpointRpc.encodeTaskCheckpointRequest(location, 12L, false)));

        Mockito.verify(task).notifyCheckpointEnd(11L);
        Mockito.verify(task).notifyCheckpointComplete(11L);
        Mockito.verify(task).notifyCheckpointAborted(12L);
    }

    @Test
    void taskStatusReportRoundTripsAndReachesTheCheckpointManager() {
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.TaskStatusRequest decoded =
                CheckpointRpc.decodeTaskStatusRequest(
                        CheckpointRpc.encodeTaskStatusRequest(
                                location, SeaTunnelTaskState.READY_START));
        Assertions.assertEquals(location.getTaskID(), decoded.getTaskLocation().getTaskID());
        Assertions.assertEquals(SeaTunnelTaskState.READY_START, decoded.getStatus());

        CheckpointRpcService.register(dispatcher, server);
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.TASK_REPORT_STATUS,
                        CheckpointRpc.encodeTaskStatusRequest(
                                location, SeaTunnelTaskState.READY_START)));

        Mockito.verify(checkpointManager)
                .reportedTask(Mockito.eq(location), Mockito.eq(SeaTunnelTaskState.READY_START));
    }

    @Test
    void checkpointErrorReportReachesTheCheckpointManager() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.CHECKPOINT_ERROR_REPORT,
                        CheckpointRpc.encodeCheckpointErrorRequest(location, "boom")));

        Mockito.verify(checkpointManager).reportCheckpointErrorFromTask(location, "boom");
    }

    @Test
    void schemaChangeMethodsReachTheCheckpointManagerOfTheTaskJob() {
        CheckpointRpcService.register(dispatcher, server);
        TaskLocation location = new TaskLocation(new TaskGroupLocation(7L, 3, 42L), 5L, 2);

        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.SCHEMA_CHANGE_BEFORE,
                        CheckpointRpc.encodeTaskLocationRequest(location)));
        CheckpointRpc.decodeEmptyResponse(
                dispatcher.invoke(
                        CheckpointRpc.SCHEMA_CHANGE_AFTER,
                        CheckpointRpc.encodeTaskLocationRequest(location)));

        Mockito.verify(checkpointManager).triggerSchemaChangeBeforeCheckpoint(Mockito.eq(location));
        Mockito.verify(checkpointManager).triggerSchemaChangeAfterCheckpoint(Mockito.eq(location));
    }
}
