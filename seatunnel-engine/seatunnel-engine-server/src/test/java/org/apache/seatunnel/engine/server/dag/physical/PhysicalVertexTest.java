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
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.dag.physical.flow.PhysicalExecutionFlow;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies that only intentionally closed unbounded source task groups are recoverable during a
 * running-pipeline master restore.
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

    private SourceSeaTunnelTask<?, ?> newSourceTask(PhysicalExecutionFlow flow) {
        return new SourceSeaTunnelTask<>(
                1L,
                new TaskLocation(new TaskGroupLocation(1L, 1, 1), 0, 0),
                0,
                flow,
                Collections.emptyMap());
    }

    @Test
    void losingOwnershipBeforeLocalDispatchMustNotStartOrFailTheVertex() throws Exception {
        NodeEngine node = mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        when(node.getThisAddress()).thenReturn(nodeEngine.getThisAddress());
        var server = mock(SeaTunnelServer.class, Mockito.RETURNS_DEEP_STUBS);
        when(node.getService(SeaTunnelServer.SERVICE_NAME)).thenReturn(server);
        var master = mock(JobMaster.class);
        var active = new java.util.concurrent.atomic.AtomicBoolean(true);
        when(master.isActive()).thenAnswer(call -> active.get());
        var vertex = newPhysicalVertex(node, 84L, ExecutionState.DEPLOYING, "retired-owner");
        var slot = new SlotProfile(nodeEngine.getThisAddress(), 1, null, "original-grant");
        when(master.getOwnedSlotProfiles(vertex.getTaskGroupLocation())).thenReturn(slot);
        var context = server.getSlotService().getSlotContext(slot);
        var tasks = context.getTaskExecutionService();
        when(context.getTaskExecutionService())
                .thenAnswer(
                        call -> {
                            active.set(false);
                            return tasks;
                        });
        when(tasks.deployAllocated(
                        Mockito.any(TaskGroupImmutableInformation.class), Mockito.anyString()))
                .thenReturn(TaskDeployState.success());
        vertex.setJobMaster(master);
        vertex.startPhysicalVertex();
        vertex.stateProcess();
        Assertions.assertFalse(active.get());
        Mockito.verify(tasks, Mockito.never())
                .deployAllocated(
                        Mockito.any(TaskGroupImmutableInformation.class), Mockito.anyString());
        Assertions.assertEquals(ExecutionState.DEPLOYING, vertex.getExecutionState());
    }

    @Test
    void uncertainDeploymentProbesOriginalAttemptWithoutSubmittingAgain() throws Exception {
        NodeEngine node = mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        when(node.getThisAddress()).thenReturn(nodeEngine.getThisAddress());
        when(node.getClusterService()).thenReturn(nodeEngine.getClusterService());
        var server = mock(SeaTunnelServer.class, Mockito.RETURNS_DEEP_STUBS);
        when(node.getService(SeaTunnelServer.SERVICE_NAME)).thenReturn(server);
        var master = mock(JobMaster.class);
        when(master.isActive()).thenReturn(true);
        var vertex = newPhysicalVertex(node, 85L, ExecutionState.DEPLOYING, "delayed-deploy");
        var group = vertex.getTaskGroupLocation();
        var slot =
                new SlotProfile(
                        nodeEngine.getThisAddress(),
                        1,
                        null,
                        SlotProfile.newAllocationSequence(nodeEngine.getLocalMember().getUuid()));
        when(master.getOwnedSlotProfiles(group)).thenReturn(slot);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> slots =
                node.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        when(slots.get(group.getPipelineLocation())).thenReturn(Map.of(group, slot));
        var tasks = server.getSlotService().getSlotContext(slot).getTaskExecutionService();
        when(tasks.deployAllocated(
                        Mockito.any(TaskGroupImmutableInformation.class), Mockito.anyString()))
                .thenReturn(TaskDeployState.pending());
        InvocationBuilder request = mock(InvocationBuilder.class);
        InvocationFuture<Object> response = mock(InvocationFuture.class);
        Mockito.doReturn(response).when(request).invoke();
        when(node.getOperationService()
                        .createInvocationBuilder(
                                Mockito.anyString(),
                                Mockito.any(CheckTaskGroupIsExecutingOperation.class),
                                Mockito.eq(nodeEngine.getThisAddress())))
                .thenReturn(request);
        when(response.get()).thenReturn(85L, Boolean.TRUE);
        vertex.setJobMaster(master);
        vertex.startPhysicalVertex();
        vertex.stateProcess();
        Assertions.assertEquals(ExecutionState.DEPLOYING, vertex.getExecutionState());
        Mockito.verify(request, Mockito.timeout(10000).times(2)).invoke();
        org.awaitility.Awaitility.await()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        ExecutionState.RUNNING, vertex.getExecutionState()));
        Assertions.assertEquals(85L, vertex.currentDeploymentId());
        Mockito.verify(tasks)
                .deployAllocated(
                        Mockito.any(TaskGroupImmutableInformation.class), Mockito.anyString());
    }

    @Test
    void firstDeploymentRejectsReplayedTerminalFromPreviousRun() {
        var previous = newPhysicalVertex(ExecutionState.RUNNING, "reused-location");
        var report =
                new TaskExecutionState(
                        previous.getTaskGroupLocation(), ExecutionState.FINISHED, 201L);
        // Legacy running tasks can reattach without a persisted execution ID.
        previous.restoreExecutionState();
        Assertions.assertTrue(previous.updateStateByExecutionService(report));
        Assertions.assertEquals(ExecutionState.FINISHED, previous.getExecutionState());

        var replacement = newPhysicalVertex(ExecutionState.CREATED, "reused-location");
        var completion = replacement.initStateFuture();
        Assertions.assertEquals(
                previous.getTaskGroupLocation(), replacement.getTaskGroupLocation());
        Assertions.assertFalse(replacement.updateStateByExecutionService(report));
        Assertions.assertEquals(ExecutionState.CREATED, replacement.getExecutionState());
        Assertions.assertFalse(completion.isDone());
    }

    @Test
    void takeoverWaitsOnlyForTheMatchingProcessReceipt() throws Exception {
        NodeEngine master = mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        when(master.getClusterService()).thenReturn(nodeEngine.getClusterService());
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> slots =
                master.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
        InvocationBuilder request = mock(InvocationBuilder.class);
        InvocationFuture<Object> response = mock(InvocationFuture.class);
        Mockito.doReturn(response).when(request).invoke();
        when(master.getOperationService()
                        .createInvocationBuilder(
                                Mockito.anyString(),
                                Mockito.any(CheckTaskGroupIsExecutingOperation.class),
                                Mockito.eq(nodeEngine.getThisAddress())))
                .thenReturn(request);
        when(response.get()).thenReturn(201L, 200L, Boolean.FALSE, Boolean.TRUE);

        for (String scenario :
                Arrays.asList(
                        "pending",
                        "superseded",
                        "missing",
                        "active",
                        "previous-member",
                        "unknown-member")) {
            PhysicalVertex vertex =
                    newPhysicalVertex(master, 201L, ExecutionState.RUNNING, scenario);
            TaskGroupLocation group = vertex.getTaskGroupLocation();
            UUID worker =
                    scenario.equals("previous-member")
                            ? UUID.randomUUID()
                            : nodeEngine.getLocalMember().getUuid();
            String allocation =
                    scenario.equals("unknown-member")
                            ? "worker"
                            : SlotProfile.newAllocationSequence(worker);
            SlotProfile slot = new SlotProfile(nodeEngine.getThisAddress(), 1, null, allocation);
            when(slots.get(group.getPipelineLocation())).thenReturn(Map.of(group, slot));
            var completion = vertex.initStateFuture();
            vertex.restoreExecutionState();
            if (!scenario.equals("pending") && !scenario.equals("active")) {
                Assertions.assertEquals(
                        ExecutionState.FAILED, vertex.getExecutionState(), scenario);
                continue;
            }
            Assertions.assertEquals(ExecutionState.RUNNING, vertex.getExecutionState(), scenario);
            Assertions.assertFalse(completion.isDone());
            vertex.updateStateByExecutionService(
                    new TaskExecutionState(group, ExecutionState.FINISHED, 201L));
            Assertions.assertTrue(completion.isDone());
            Assertions.assertEquals(ExecutionState.FINISHED, completion.get().getExecutionState());
        }
        // Neither a previous incarnation nor an unknown member can be probed by address alone.
        Mockito.verify(request, Mockito.times(4)).invoke();
    }

    private PhysicalVertex newPhysicalVertex(
            ExecutionState executionState, String taskGroupName, Task... tasks) {
        return newPhysicalVertex(nodeEngine, null, executionState, taskGroupName, tasks);
    }

    private PhysicalVertex newPhysicalVertex(
            NodeEngine master,
            Long executionId,
            ExecutionState executionState,
            String taskGroupName,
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
        if (executionId != null) {
            runningJobStateIMap.put(PhysicalVertex.executionIdKey(taskGroupLocation), executionId);
        }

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
                master,
                runningJobStateIMap,
                runningJobStateTimestampsIMap);
    }
}
