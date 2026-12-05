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

package org.apache.seatunnel.engine.server.rpc.hazelcast;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.compat.hazelcast.WireTaskProgress;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.MemberCommandGateway;
import org.apache.seatunnel.engine.server.task.Progress;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.OperationService;

import java.io.ObjectStreamClass;
import java.util.Collections;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class HazelcastWorkerTaskGatewayTest {
    @Test
    void choosesOneWirePerRecipientEvenIfTheReplyIsLost() {
        MemberCommandGateway current = mock(MemberCommandGateway.class);
        WorkerTaskGateway legacy = mock(WorkerTaskGateway.class);
        MemberEndpoint upgraded = new MemberEndpoint("worker-a", 5801);
        MemberEndpoint old = new MemberEndpoint("worker-b", 5801);
        TaskLocation task = mock(TaskLocation.class);
        when(current.assignSplits(task, Collections.emptyList(), upgraded))
                .thenReturn(
                        CompletableFuture.failedFuture(new IllegalStateException("lost reply")));
        WorkerTaskGateway selected =
                NegotiatedWorkerGateways.workerTasks(current, legacy, () -> old, upgraded::equals);
        assertThrows(
                CompletionException.class,
                () ->
                        selected.assignSplits(task, Collections.emptyList(), upgraded)
                                .toCompletableFuture()
                                .join());
        verifyNoInteractions(legacy);
        selected.assignSplits(task, Collections.emptyList(), old);
        verify(legacy).assignSplits(task, Collections.emptyList(), old);
    }

    @Test
    void schemaChangeBarriersFollowTheCoordinatorSelectedForEachCall() {
        MemberCommandGateway current = mock(MemberCommandGateway.class);
        WorkerTaskGateway legacy = mock(WorkerTaskGateway.class);
        MemberEndpoint upgraded = new MemberEndpoint("new", 5801);
        MemberEndpoint old = new MemberEndpoint("released", 5801);
        AtomicReference<MemberEndpoint> coordinator = new AtomicReference<>(old);
        WorkerTaskGateway selected =
                NegotiatedWorkerGateways.workerTasks(
                        current, legacy, coordinator::get, upgraded::equals);
        TaskLocation task = mock(TaskLocation.class);

        MemberCommandGateway pinned = mock(MemberCommandGateway.class);
        when(current.forCoordinator(upgraded)).thenReturn(pinned);
        selected.schemaChangeBeforeCheckpoint(task);
        verify(legacy).schemaChangeBeforeCheckpoint(task);
        coordinator.set(upgraded);
        selected.schemaChangeAfterCheckpoint(task);
        verify(current).forCoordinator(upgraded);
        verify(pinned).schemaChangeAfterCheckpoint(task);
        verifyNoMoreInteractions(legacy, current, pinned);
    }

    @Test
    void reusesTheTransportCreatedByTheMembersConfiguredBinding() {
        WorkerTaskGateway gateway = mock(WorkerTaskGateway.class);
        TaskExecutionContext context = new TaskExecutionContext(null, null, null, gateway);
        assertSame(gateway, context.taskGateway());
        assertSame(gateway, context.taskGateway());
    }

    @Test
    void keepsIpv6ZoneWhenSendingBackToTheReader() throws Exception {
        Address address = new Address("fe80::11", 5801);
        address.setScopeId("eth3");
        MemberEndpoint endpoint = HazelcastMemberEndpoints.toEndpoint(address);
        assertEquals("fe80::11%eth3", endpoint.getHost());
        Address restored = HazelcastMemberEndpoints.toAddress(endpoint);
        assertEquals(address, restored);
        assertEquals("eth3", restored.getScopeId());
    }

    @Test
    void splitAssignmentPropagatesAmbiguousFailureWithoutReissuingTheMutation() {
        NodeEngine node = mock(NodeEngine.class);
        OperationService operations = mock(OperationService.class);
        InvocationBuilder invocation = mock(InvocationBuilder.class);
        when(node.getOperationService()).thenReturn(operations);
        HazelcastWorkerTaskGateway gateway = new HazelcastWorkerTaskGateway(node);
        Address address = Address.createUnresolvedAddress("registered-worker", 5801);
        RuntimeException failed = new IllegalStateException("caller disconnected after send");
        when(operations.createInvocationBuilder(
                        eq(Constant.SEATUNNEL_SERVICE_NAME),
                        any(AssignSplitOperation.class),
                        eq(address)))
                .thenReturn(invocation);
        when(invocation.setAsync()).thenReturn(invocation);
        when(invocation.invoke()).thenThrow(failed);
        TaskLocation reader = mock(TaskLocation.class);
        assertSame(
                failed,
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                gateway.assignSplits(
                                        reader,
                                        Collections.emptyList(),
                                        HazelcastMemberEndpoints.toEndpoint(address))));
        verify(invocation).setAsync();
        verify(invocation).invoke();
        verifyNoMoreInteractions(invocation);
    }

    @Test
    void preservesProgressFieldsAndJavaSerialVersionUsedByDeployedTasks() throws Exception {
        WireTaskProgress progress = new WireTaskProgress();
        assertEquals(
                3797895521101992221L,
                ObjectStreamClass.lookup(Progress.class).getSerialVersionUID());
        assertEquals(10, progress.getClassId());
        progress.makeProgress();
        ObjectDataOutput out = mock(ObjectDataOutput.class);
        progress.writeData(out);
        InOrder order = inOrder(out);
        order.verify(out).writeBoolean(false);
        order.verify(out).writeBoolean(true);
        order.verifyNoMoreInteractions();
        ObjectDataInput in = mock(ObjectDataInput.class);
        when(in.readBoolean()).thenReturn(true, false);
        progress.readData(in);
        assertEquals(ProgressState.WAS_ALREADY_DONE, progress.toState());
    }
}
