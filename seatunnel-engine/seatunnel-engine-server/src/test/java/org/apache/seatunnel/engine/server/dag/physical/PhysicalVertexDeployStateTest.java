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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.ResolveTaskGroupExecutionOperation;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import com.hazelcast.cluster.Address;
import com.hazelcast.core.OperationTimeoutException;
import com.hazelcast.flakeidgen.FlakeIdGenerator;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PhysicalVertexDeployStateTest {

    @Test
    void failedDeploymentMustNotMarkTaskRunning() {
        PhysicalVertex vertex = mock(PhysicalVertex.class, CALLS_REAL_METHODS);
        doNothing().when(vertex).updateTaskState(ExecutionState.RUNNING);

        vertex.finishDeployment(TaskDeployState.failed(new RuntimeException("deploy failed")));

        verify(vertex, never()).updateTaskState(ExecutionState.RUNNING);
    }

    @Test
    void successfulDeploymentMarksTaskRunning() {
        PhysicalVertex vertex = mock(PhysicalVertex.class, CALLS_REAL_METHODS);
        doNothing().when(vertex).updateTaskState(ExecutionState.RUNNING);

        vertex.finishDeployment(TaskDeployState.success());

        verify(vertex).updateTaskState(ExecutionState.RUNNING);
    }

    @Test
    void deploymentIdentitySurvivesRecoveryUntilReset() throws Exception {
        Deployment deployment = new Deployment();
        PhysicalVertex original = deployment.vertex();
        original.makeTaskGroupDeploy();
        original.makeTaskGroupDeploy();
        InOrder writes = inOrder(deployment.states);
        writes.verify(deployment.states).set(deployment.key, 111L);
        writes.verify(deployment.states).set(deployment.location, ExecutionState.DEPLOYING);
        assertEquals(111L, original.getTaskGroupImmutableInformation().getExecutionId());
        assertEquals(111L, original.getTaskGroupImmutableInformation().getExecutionId());

        deployment.reply(CheckTaskGroupIsExecutingOperation.class, true);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();
        assertEquals(ExecutionState.RUNNING, recovered.getExecutionState());
        recovered.makeTaskGroupDeploy();
        assertEquals(ExecutionState.RUNNING, recovered.getExecutionState());
        assertEquals(111L, recovered.getTaskGroupImmutableInformation().getExecutionId());
        verify(deployment.ids).newId();
        TaskExecutionState legacy =
                new TaskExecutionState(deployment.location, ExecutionState.FINISHED);
        TaskExecutionState first = legacy.withExecutionId(111L);
        assertTrue(recovered.tryUpdateStateByExecutionService(first));
        assertFalse(recovered.tryUpdateStateByExecutionService(first));
        assertEquals(111L, recovered.currentDeploymentId());

        recovered.reset();
        assertNull(recovered.currentDeploymentId());
        assertNull(deployment.records.get(deployment.key));
        assertFalse(recovered.tryUpdateStateByExecutionService(first));
        assertFalse(recovered.tryUpdateStateByExecutionService(legacy));
        recovered.makeTaskGroupDeploy();
        assertEquals(222L, recovered.currentDeploymentId());
        assertFalse(recovered.tryUpdateStateByExecutionService(first));
        assertFalse(recovered.tryUpdateStateByExecutionService(legacy));
        assertTrue(recovered.tryUpdateStateByExecutionService(legacy.withExecutionId(222L)));
    }

    @Test
    void lostReplyConfirmsTheOriginalDeploymentWithoutResubmission() throws Exception {
        Deployment deployment = new Deployment();
        deployment.loseDeploymentReply();
        deployment.reply(CheckTaskGroupIsExecutingOperation.class, true);
        PhysicalVertex vertex = deployment.vertex();
        vertex.startPhysicalVertex();
        vertex.makeTaskGroupDeploy();

        assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
        assertEquals(111L, vertex.currentDeploymentId());
        verify(deployment.ids).newId();
        verify(deployment.node.getOperationService())
                .createInvocationBuilder(
                        anyString(),
                        isA(DeployTaskOperation.class),
                        eq(deployment.slot.getWorker()));
        verify(deployment.node.getOperationService(), never())
                .createInvocationBuilder(
                        anyString(), isA(CancelTaskOperation.class), any(Address.class));
    }

    @Test
    void lostReplyWithdrawsAnUnpublishedDeploymentBeforeFailure() throws Exception {
        Deployment deployment = new Deployment();
        deployment.loseDeploymentReply();
        deployment.reply(CheckTaskGroupIsExecutingOperation.class, false);
        deployment.reply(CancelTaskOperation.class, false);
        PhysicalVertex vertex = deployment.vertex();
        vertex.startPhysicalVertex();
        vertex.makeTaskGroupDeploy();

        assertEquals(ExecutionState.FAILED, vertex.getExecutionState());
        deployment.verifyCancellation(111L);
        verify(deployment.ids).newId();
    }

    @Test
    void lostReplyWaitsForTheOriginalExecutionToStopBeforeRetry() throws Exception {
        Deployment deployment = new Deployment();
        deployment.loseDeploymentReply();
        deployment.reply(CheckTaskGroupIsExecutingOperation.class, false);
        deployment.reply(CancelTaskOperation.class, true);
        PhysicalVertex vertex = deployment.vertex();
        CompletableFuture<TaskExecutionState> result = vertex.initStateFuture();
        vertex.startPhysicalVertex();
        vertex.makeTaskGroupDeploy();

        // The worker still owns preparation. A retry at this location would conflict with it.
        assertFalse(result.isDone());
        assertEquals(ExecutionState.FAILING, vertex.getExecutionState());
        TaskExecutionState stopped =
                new TaskExecutionState(deployment.location, ExecutionState.CANCELED);
        assertFalse(vertex.tryUpdateStateByExecutionService(stopped.withExecutionId(222L)));
        assertFalse(result.isDone());
        assertTrue(vertex.tryUpdateStateByExecutionService(stopped.withExecutionId(111L)));
        TaskExecutionState failure = result.get(5, TimeUnit.SECONDS);
        assertEquals(ExecutionState.FAILED, failure.getExecutionState());
        assertTrue(failure.getThrowableMsg().contains("OperationTimeoutException"));
        assertFalse(vertex.tryUpdateStateByExecutionService(stopped.withExecutionId(111L)));
        deployment.verifyCancellation(111L);
    }

    @Test
    void recoveryResumesWithdrawalInsteadOfRedeployingTheTimedOutTask() throws Exception {
        Deployment deployment = new Deployment();
        deployment.records.put(deployment.location, ExecutionState.FAILING);
        deployment.records.put(deployment.key, 111L);
        deployment.reply(CancelTaskOperation.class, true);
        PhysicalVertex recovered = deployment.vertex();
        CompletableFuture<TaskExecutionState> result = recovered.initStateFuture();
        deployment.reassignSlot();
        recovered.restoreExecutionState();
        recovered.cancel();

        deployment.verifyCancellation(111L);
        assertFalse(result.isDone());
        assertTrue(
                recovered.tryUpdateStateByExecutionService(
                        new TaskExecutionState(deployment.location, ExecutionState.CANCELED)
                                .withExecutionId(111L)));
        assertEquals(ExecutionState.FAILED, result.get(5, TimeUnit.SECONDS).getExecutionState());
        verify(deployment.ids, never()).newId();
    }

    @Test
    void recoveryTimeoutDoesNotAuthorizeAReplacementDeployment() throws Exception {
        Deployment deployment = new Deployment();
        deployment.vertex().makeTaskGroupDeploy();
        InvocationFuture<Object> reply =
                deployment.reply(CheckTaskGroupIsExecutingOperation.class, true);
        when(reply.get())
                .thenThrow(new ExecutionException(new OperationTimeoutException()))
                .thenReturn(true);
        PhysicalVertex recovered = deployment.vertex();

        recovered.initStateFuture();
        assertEquals(ExecutionState.RUNNING, deployment.records.get(deployment.location));
        assertEquals(111L, deployment.records.get(deployment.key));
        verify(deployment.ids).newId();
    }

    @Test
    void unpublishedDeploymentIsCanceledByIdOnRecovery() throws Exception {
        Deployment deployment = new Deployment();
        deployment.vertex().makeTaskGroupDeploy();
        deployment.reply(CheckTaskGroupIsExecutingOperation.class, false);
        deployment.reply(CancelTaskOperation.class, true);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();
        recovered.restoreExecutionState();

        assertEquals(ExecutionState.CANCELING, recovered.getExecutionState());
        verify(deployment.node.getOperationService())
                .createInvocationBuilder(
                        anyString(),
                        isA(CancelTaskOperation.class),
                        eq(deployment.slot.getWorker()));
        assertTrue(
                recovered.tryUpdateStateByExecutionService(
                        new TaskExecutionState(deployment.location, ExecutionState.CANCELED)
                                .withExecutionId(111L)));
        assertEquals(ExecutionState.CANCELED, recovered.getExecutionState());
    }

    @Test
    void legacyRunningVertexAdoptsOnlyTheWorkersConfirmedExecution() throws Exception {
        Deployment deployment = new Deployment();
        deployment.records.put(deployment.location, ExecutionState.RUNNING);
        deployment.reply(ResolveTaskGroupExecutionOperation.class, 777L);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();

        assertEquals(777L, recovered.currentDeploymentId());
        assertEquals(777L, deployment.records.get(deployment.key));
        verify(deployment.ids, never()).newId();
        TaskExecutionState report =
                new TaskExecutionState(deployment.location, ExecutionState.FINISHED);
        assertFalse(recovered.tryUpdateStateByExecutionService(report));
        assertTrue(recovered.tryUpdateStateByExecutionService(report.withExecutionId(777L)));
    }

    @Test
    void legacyCancellationResolvesTheOriginalAllocationBeforeSending() throws Exception {
        Deployment deployment = new Deployment();
        deployment.records.put(deployment.location, ExecutionState.CANCELING);
        deployment.reply(ResolveTaskGroupExecutionOperation.class, 777L);
        deployment.reply(CancelTaskOperation.class, true);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();

        assertEquals(777L, recovered.currentDeploymentId());
        assertEquals(777L, deployment.records.get(deployment.key));
        deployment.reassignSlot();
        recovered.restoreExecutionState();

        deployment.verifyCancellation(777L);
        assertEquals(ExecutionState.CANCELING, recovered.getExecutionState());
        TaskExecutionState report =
                new TaskExecutionState(deployment.location, ExecutionState.CANCELED);
        assertFalse(recovered.tryUpdateStateByExecutionService(report));
        assertTrue(recovered.tryUpdateStateByExecutionService(report.withExecutionId(777L)));
        verify(deployment.ids, never()).newId();
    }

    @Test
    void expiredLegacyCancellationCannotTargetAReplacementByLocation() throws Exception {
        Deployment deployment = new Deployment();
        deployment.records.put(deployment.location, ExecutionState.CANCELING);
        deployment.reply(ResolveTaskGroupExecutionOperation.class, null);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();
        recovered.restoreExecutionState();

        assertEquals(ExecutionState.CANCELED, recovered.getExecutionState());
        assertNull(recovered.currentDeploymentId());
        verify(deployment.node.getOperationService(), never())
                .createInvocationBuilder(
                        anyString(), isA(CancelTaskOperation.class), any(Address.class));
        verify(deployment.ids, never()).newId();
    }

    @Test
    void legacyDeploymentCannotAdoptAnUnconfirmedSlot() throws Exception {
        Deployment deployment = new Deployment();
        deployment.records.put(deployment.location, ExecutionState.DEPLOYING);
        deployment.reply(ResolveTaskGroupExecutionOperation.class, null);
        PhysicalVertex recovered = deployment.vertex();
        recovered.initStateFuture();

        assertEquals(ExecutionState.FAILING, recovered.getExecutionState());
        assertNull(recovered.currentDeploymentId());
        assertNull(deployment.records.get(deployment.key));
        verify(deployment.ids, never()).newId();
    }

    @Test
    void pendingDeploymentWaitsForPublicationWithoutResubmission() throws Exception {
        Deployment deployment = new Deployment();
        CountDownLatch published = new CountDownLatch(1);
        CountDownLatch confirmed = new CountDownLatch(1);
        InvocationFuture<Object> reply =
                deployment.reply(CheckTaskGroupIsExecutingOperation.class, true);
        when(reply.get()).thenAnswer(ignored -> published.await(10, TimeUnit.SECONDS));
        SubPlan pipeline = mock(SubPlan.class);
        doAnswer(
                        ignored -> {
                            confirmed.countDown();
                            return null;
                        })
                .when(pipeline)
                .confirmDeployment();
        when(pipeline.getPipelineLocation()).thenReturn(deployment.location.getPipelineLocation());
        when(deployment.master.getPhysicalPlan().getPipelineList())
                .thenReturn(Collections.singletonList(pipeline));
        PhysicalVertex vertex = deployment.pendingVertex();
        try {
            vertex.stateProcess();
            assertTrue(vertex.deploy(deployment.slot).isPending());
            assertEquals(ExecutionState.DEPLOYING, vertex.getExecutionState());
            published.countDown();
            assertTrue(confirmed.await(10, TimeUnit.SECONDS));
            assertEquals(ExecutionState.RUNNING, vertex.getExecutionState());
            verify(deployment.master).getOwnedSlotProfiles(deployment.location);
            verify(deployment.ids).newId();
        } finally {
            published.countDown();
            vertex.stopPhysicalVertex();
        }
    }

    @Test
    void pendingDeploymentCanBeCanceledBeforeTheWorkerPublishesIt() throws Exception {
        Deployment deployment = new Deployment();
        deployment.reply(CancelTaskOperation.class, false);
        PhysicalVertex vertex = deployment.pendingVertex();
        deployment.reassignSlot();
        vertex.cancel();

        assertEquals(ExecutionState.CANCELED, vertex.getExecutionState());
        deployment.verifyCancellation(111L);
        verify(deployment.node.getOperationService(), never())
                .createInvocationBuilder(
                        anyString(),
                        isA(CheckTaskGroupIsExecutingOperation.class),
                        eq(deployment.slot.getWorker()));
        assertFalse(
                vertex.tryUpdateStateByExecutionService(
                        new TaskExecutionState(deployment.location, ExecutionState.FINISHED)
                                .withExecutionId(111L)));
    }

    /** Simulates a replacement master over the same persisted state and worker assignment. */
    @SuppressWarnings("unchecked")
    private static final class Deployment {
        private final TaskGroupLocation location = new TaskGroupLocation(42L, 1, 9L);
        private final String key = PhysicalVertex.executionIdKey(location);
        private final Map<Object, Object> records = new ConcurrentHashMap<>();
        private final IMap<Object, Object> states = mock(IMap.class);
        private final IMap<Object, Long[]> timestamps = mock(IMap.class);
        private final FlakeIdGenerator ids = mock(FlakeIdGenerator.class);
        private final NodeEngine node = mock(NodeEngine.class, RETURNS_DEEP_STUBS);
        private final JobMaster master = mock(JobMaster.class, RETURNS_DEEP_STUBS);
        private final SlotProfile slot;

        private Deployment() throws Exception {
            records.put(location, ExecutionState.CREATED);
            when(states.get(any())).thenAnswer(call -> records.get(call.getArgument(0)));
            when(states.putIfAbsent(any(), any()))
                    .thenAnswer(
                            call -> records.putIfAbsent(call.getArgument(0), call.getArgument(1)));
            doAnswer(call -> records.put(call.getArgument(0), call.getArgument(1)))
                    .when(states)
                    .set(any(), any());
            doAnswer(call -> records.remove(call.getArgument(0))).when(states).delete(any());
            when(timestamps.get(any())).thenReturn(new Long[ExecutionState.values().length]);
            when(ids.newId()).thenReturn(111L, 222L);
            slot = new SlotProfile(new Address("127.0.0.1", 5801), 1, null, "slot-1");
            slot.assign(location.getJobId());
            when(master.getOwnedSlotProfiles(location)).thenReturn(slot);
        }

        private void reassignSlot() {
            SlotProfile replacement =
                    new SlotProfile(slot.getWorker(), slot.getSlotID(), null, "replacement");
            replacement.assign(location.getJobId());
            when(master.getOwnedSlotProfiles(location)).thenReturn(replacement);
        }

        private void verifyCancellation(long expectedId) {
            ArgumentCaptor<Operation> command = ArgumentCaptor.forClass(Operation.class);
            verify(node.getOperationService(), atLeastOnce())
                    .createInvocationBuilder(anyString(), command.capture(), eq(slot.getWorker()));
            Operation cancel = command.getValue();
            assertTrue(cancel instanceof CancelTaskOperation);
            assertEquals(expectedId, ReflectionUtils.getField(cancel, "executionId").orElseThrow());
            assertEquals(slot, ReflectionUtils.getField(cancel, "slotProfile").orElseThrow());
        }

        private PhysicalVertex vertex() {
            PhysicalVertex vertex =
                    new PhysicalVertex(
                            0,
                            1,
                            new TaskGroupDefaultImpl(location, "test", Collections.emptyList()),
                            ids,
                            1,
                            1,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            mock(JobImmutableInformation.class),
                            0L,
                            node,
                            states,
                            timestamps);
            vertex.setJobMaster(master);
            return vertex;
        }

        private PhysicalVertex pendingVertex() {
            PhysicalVertex vertex = vertex();
            vertex.makeTaskGroupDeploy();
            vertex.startPhysicalVertex();
            vertex.finishDeployment(TaskDeployState.pending());
            return vertex;
        }

        private void loseDeploymentReply() throws Exception {
            when(node.getSerializationService().toData(any())).thenReturn(mock(Data.class));
            InvocationFuture<Object> response = reply(DeployTaskOperation.class, null);
            when(response.get()).thenThrow(new ExecutionException(new OperationTimeoutException()));
        }

        private InvocationFuture<Object> reply(Class<? extends Operation> operation, Object result)
                throws Exception {
            InvocationFuture<Object> future = mock(InvocationFuture.class);
            when(future.get()).thenReturn(result);
            InvocationBuilder builder = mock(InvocationBuilder.class);
            when(builder.setAsync()).thenReturn(builder);
            when(builder.invoke()).thenReturn(future);
            when(node.getOperationService()
                            .createInvocationBuilder(
                                    anyString(), isA(operation), eq(slot.getWorker())))
                    .thenReturn(builder);
            return future;
        }
    }
}
