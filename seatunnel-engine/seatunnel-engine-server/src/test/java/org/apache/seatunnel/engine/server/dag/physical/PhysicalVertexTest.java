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

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.dag.physical.flow.PhysicalExecutionFlow;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies which task groups are recoverable during a running-pipeline master restore, and how a
 * new master checks whether a restored task group still runs on its worker.
 */
class PhysicalVertexTest extends AbstractSeaTunnelServerTest<PhysicalVertexTest> {

    @Test
    void shouldTreatFinishedUnboundedSourceTaskGroupAsRecoverable() {
        SourceSeaTunnelTask<?, ?> sourceTask = mock(SourceSeaTunnelTask.class);
        when(sourceTask.getTaskID()).thenReturn(11L);
        when(sourceTask.isUnboundedSourceTask()).thenReturn(true);
        Task transformTask = mock(Task.class);
        when(transformTask.getTaskID()).thenReturn(12L);

        PhysicalVertex physicalVertex =
                newPhysicalVertex(
                        ExecutionState.FINISHED, "idle-source", sourceTask, transformTask);

        Assertions.assertTrue(
                physicalVertex.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED));
    }

    @Test
    void shouldRejectFinishedBoundedSourceTaskGroupAsRecoverable() {
        SourceSeaTunnelTask<?, ?> sourceTask = mock(SourceSeaTunnelTask.class);
        when(sourceTask.getTaskID()).thenReturn(21L);
        when(sourceTask.isUnboundedSourceTask()).thenReturn(false);

        PhysicalVertex physicalVertex =
                newPhysicalVertex(ExecutionState.FINISHED, "bounded-source", sourceTask);

        Assertions.assertFalse(
                physicalVertex.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED));
    }

    @Test
    void shouldRejectFinishedNonSourceTaskGroupAsRecoverable() {
        Task transformTask = mock(Task.class);
        when(transformTask.getTaskID()).thenReturn(31L);

        PhysicalVertex physicalVertex =
                newPhysicalVertex(ExecutionState.FINISHED, "transform", transformTask);

        Assertions.assertFalse(
                physicalVertex.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.FINISHED));
    }

    @Test
    void shouldRejectRunningSourceTaskGroupAsRecoverable() {
        SourceSeaTunnelTask<?, ?> sourceTask = mock(SourceSeaTunnelTask.class);
        when(sourceTask.getTaskID()).thenReturn(41L);
        when(sourceTask.isUnboundedSourceTask()).thenReturn(true);

        PhysicalVertex physicalVertex =
                newPhysicalVertex(ExecutionState.RUNNING, "running-source", sourceTask);

        Assertions.assertFalse(
                physicalVertex.isRecoverableFinishedStateForRunningPipelineRestore(
                        ExecutionState.RUNNING));
    }

    @Test
    void shouldRejectEmptyAndMixedBoundedSourceGroups() {
        Assertions.assertFalse(
                newPhysicalVertex(ExecutionState.FINISHED, "empty")
                        .isRecoverableFinishedStateForRunningPipelineRestore(
                                ExecutionState.FINISHED));
        SourceSeaTunnelTask<?, ?> unbounded = mock(SourceSeaTunnelTask.class);
        when(unbounded.getTaskID()).thenReturn(51L);
        when(unbounded.isUnboundedSourceTask()).thenReturn(true);
        SourceSeaTunnelTask<?, ?> bounded = mock(SourceSeaTunnelTask.class);
        when(bounded.getTaskID()).thenReturn(52L);
        for (Task[] tasks : new Task[][] {{unbounded, bounded}, {bounded, unbounded}}) {
            Assertions.assertFalse(
                    newPhysicalVertex(ExecutionState.FINISHED, "mixed", tasks)
                            .isRecoverableFinishedStateForRunningPipelineRestore(
                                    ExecutionState.FINISHED));
        }
    }

    @Test
    void shouldClassifyRealSourceMetadataAndRejectUnknownMetadata() {
        SeaTunnelSource<?, ?, ?> source = mock(SeaTunnelSource.class);
        SourceAction<?, ?, ?> action = mock(SourceAction.class);
        when(action.getSource()).thenReturn((SeaTunnelSource) source);
        PhysicalExecutionFlow flow = new PhysicalExecutionFlow(action);
        SourceSeaTunnelTask<?, ?> task = newSourceTask(flow);
        when(source.getBoundedness()).thenReturn(Boundedness.UNBOUNDED);
        Assertions.assertTrue(task.isUnboundedSourceTask());
        when(source.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        Assertions.assertFalse(task.isUnboundedSourceTask());
        when(source.getBoundedness()).thenReturn(null);
        Assertions.assertFalse(task.isUnboundedSourceTask());
        when(action.getSource()).thenReturn(null);
        Assertions.assertFalse(task.isUnboundedSourceTask());
        Assertions.assertFalse(
                newSourceTask(new PhysicalExecutionFlow(null)).isUnboundedSourceTask());
        Assertions.assertFalse(newSourceTask(null).isUnboundedSourceTask());
    }

    @ParameterizedTest
    @EnumSource(
            value = ExecutionState.class,
            names = {"RUNNING", "DEPLOYING"})
    void shouldKeepRestoredTaskWhenCheckSucceedsAfterFailure(ExecutionState state)
            throws Exception {
        PhysicalVertex vertex = newRestoredVertex(state, nodeEngine);
        doReturn(failedCheck(), CompletableFuture.completedFuture(true))
                .when(vertex)
                .invokeTaskGroupCheck(any(), any());

        vertex.initStateFuture();

        Assertions.assertEquals(state, vertex.getExecutionState());
        verify(vertex, times(2)).invokeTaskGroupCheck(any(), any());
        verify(vertex, times(1)).waitBeforeRestoreCheckRetry(anyLong());
    }

    @Test
    void shouldFailRestoredTaskAtOnceWhenWorkerDeniesIt() throws Exception {
        PhysicalVertex vertex = newRestoredVertex(ExecutionState.RUNNING, nodeEngine);
        doReturn(CompletableFuture.completedFuture(false))
                .when(vertex)
                .invokeTaskGroupCheck(any(), any());

        vertex.initStateFuture();

        Assertions.assertEquals(ExecutionState.FAILING, vertex.getExecutionState());
        verify(vertex, times(1)).invokeTaskGroupCheck(any(), any());
        verify(vertex, never()).waitBeforeRestoreCheckRetry(anyLong());
    }

    @Test
    void shouldFailRestoredTaskWhenNoAttemptGetsAnAnswer() throws Exception {
        PhysicalVertex vertex = newRestoredVertex(ExecutionState.RUNNING, nodeEngine);
        doReturn(failedCheck()).when(vertex).invokeTaskGroupCheck(any(), any());

        vertex.initStateFuture();

        Assertions.assertEquals(ExecutionState.FAILING, vertex.getExecutionState());
        verify(vertex, times(PhysicalVertex.RESTORE_CHECK_ATTEMPTS))
                .invokeTaskGroupCheck(any(), any());
        // No wait after the last attempt.
        verify(vertex, times(PhysicalVertex.RESTORE_CHECK_ATTEMPTS - 1))
                .waitBeforeRestoreCheckRetry(anyLong());
    }

    @Test
    void shouldFailRestoredTaskWhenWorkerLeavesBetweenAttempts() throws Exception {
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getMembers())
                .thenReturn(nodeEngine.getClusterService().getMembers())
                .thenReturn(Collections.emptySet());
        NodeEngine nodeEngineWithLeavingWorker = mock(NodeEngine.class);
        when(nodeEngineWithLeavingWorker.getHazelcastInstance())
                .thenReturn(nodeEngine.getHazelcastInstance());
        when(nodeEngineWithLeavingWorker.getClusterService()).thenReturn(clusterService);
        PhysicalVertex vertex =
                newRestoredVertex(ExecutionState.RUNNING, nodeEngineWithLeavingWorker);
        doReturn(failedCheck()).when(vertex).invokeTaskGroupCheck(any(), any());

        vertex.initStateFuture();

        Assertions.assertEquals(ExecutionState.FAILING, vertex.getExecutionState());
        verify(vertex, times(1)).invokeTaskGroupCheck(any(), any());
    }

    @Test
    void shouldKeepRestoredTaskStateWhenCheckIsInterrupted() throws Exception {
        PhysicalVertex vertex = newRestoredVertex(ExecutionState.RUNNING, nodeEngine);
        doReturn(new CompletableFuture<>()).when(vertex).invokeTaskGroupCheck(any(), any());

        Thread.currentThread().interrupt();
        boolean interrupted;
        try {
            vertex.initStateFuture();
        } finally {
            interrupted = Thread.interrupted();
        }

        Assertions.assertTrue(interrupted, "The interrupt must stay visible to the caller");
        Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
        verify(vertex, times(1)).invokeTaskGroupCheck(any(), any());
        verify(vertex, never()).updateTaskState(any());
    }

    @Test
    void shouldStopCheckingRestoredTaskAtTheDeadline() throws Exception {
        PhysicalVertex vertex = newRestoredVertex(ExecutionState.RUNNING, nodeEngine);
        doReturn(new CompletableFuture<>()).when(vertex).invokeTaskGroupCheck(any(), any());

        Assertions.assertFalse(vertex.checkRestoredTaskGroupIsExecuting(10));

        verify(vertex, times(1)).invokeTaskGroupCheck(any(), any());
        verify(vertex, never()).waitBeforeRestoreCheckRetry(anyLong());
    }

    @Test
    void shouldCheckOnlyOnceWhenTaskIsCanceled() throws Exception {
        PhysicalVertex vertex = newRestoredVertex(ExecutionState.RUNNING, nodeEngine);
        doReturn(CompletableFuture.completedFuture(true), failedCheck())
                .when(vertex)
                .invokeTaskGroupCheck(any(), any());
        vertex.initStateFuture();
        vertex.startPhysicalVertex();

        vertex.cancel();

        Assertions.assertEquals(ExecutionState.CANCELED, vertex.getExecutionState());
        verify(vertex, times(2)).invokeTaskGroupCheck(any(), any());
        verify(vertex, never()).waitBeforeRestoreCheckRetry(anyLong());
    }

    private static CompletableFuture<Object> failedCheck() {
        CompletableFuture<Object> check = new CompletableFuture<>();
        check.completeExceptionally(new IllegalStateException("temporary failure"));
        return check;
    }

    /** Creates a vertex in the given state that owns a slot on the local member. */
    private PhysicalVertex newRestoredVertex(ExecutionState state, NodeEngine vertexNodeEngine)
            throws Exception {
        PhysicalVertex vertex =
                spy(newPhysicalVertex(state, "restored-" + UUID.randomUUID(), vertexNodeEngine));
        doNothing().when(vertex).waitBeforeRestoreCheckRetry(anyLong());
        TaskGroupLocation location = vertex.getTaskGroupLocation();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        Map<TaskGroupLocation, SlotProfile> slotProfiles = new HashMap<>();
        slotProfiles.put(
                location,
                new SlotProfile(nodeEngine.getThisAddress(), 1, new ResourceProfile(), ""));
        ownedSlotProfiles.put(location.getPipelineLocation(), slotProfiles);
        return vertex;
    }

    private SourceSeaTunnelTask<?, ?> newSourceTask(PhysicalExecutionFlow flow) {
        return new SourceSeaTunnelTask<>(
                1L,
                new TaskLocation(new TaskGroupLocation(1L, 1, 1), 0, 0),
                0,
                flow,
                Collections.emptyMap());
    }

    private PhysicalVertex newPhysicalVertex(
            ExecutionState executionState, String taskGroupName, Task... tasks) {
        return newPhysicalVertex(executionState, taskGroupName, nodeEngine, tasks);
    }

    private PhysicalVertex newPhysicalVertex(
            ExecutionState executionState,
            String taskGroupName,
            NodeEngine vertexNodeEngine,
            Task... tasks) {
        TaskGroupLocation taskGroupLocation =
                new TaskGroupLocation(1L, 1, taskGroupName.hashCode() & Integer.MAX_VALUE);
        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(taskGroupLocation, taskGroupName, Arrays.asList(tasks));

        IMap<Object, Object> runningJobStateIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("physical-vertex-test-running-state-" + UUID.randomUUID());
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine
                        .getHazelcastInstance()
                        .getMap("physical-vertex-test-state-timestamps-" + UUID.randomUUID());
        runningJobStateIMap.put(taskGroupLocation, executionState);
        runningJobStateTimestampsIMap.put(
                taskGroupLocation, new Long[ExecutionState.values().length]);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("test");
        JobImmutableInformation jobImmutableInformation = mock(JobImmutableInformation.class);
        when(jobImmutableInformation.getJobId()).thenReturn(1L);
        when(jobImmutableInformation.getJobConfig()).thenReturn(jobConfig);

        FlakeIdGenerator flakeIdGenerator =
                nodeEngine
                        .getHazelcastInstance()
                        .getFlakeIdGenerator("physical-vertex-test-" + UUID.randomUUID());

        return new PhysicalVertex(
                0,
                1,
                taskGroup,
                flakeIdGenerator,
                1,
                1,
                Collections.emptyList(),
                Collections.emptyList(),
                jobImmutableInformation,
                System.currentTimeMillis(),
                vertexNodeEngine,
                runningJobStateIMap,
                runningJobStateTimestampsIMap);
    }
}
