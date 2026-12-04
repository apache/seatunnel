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
import org.apache.seatunnel.engine.server.MemberBindings;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.task.Progress;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;

import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.io.ObjectStreamClass;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class HazelcastWorkerTaskGatewayTest {
    @Test
    void reusesTheTransportCreatedByTheMembersConfiguredBinding() {
        MemberBindings bindings = mock(MemberBindings.class);
        WorkerTaskGateway gateway = mock(WorkerTaskGateway.class);
        SeaTunnelEngineContext engine = mock(SeaTunnelEngineContext.class);
        when(engine.getMemberBindings()).thenReturn(bindings);
        when(bindings.workerTaskGateway(any())).thenReturn(gateway);
        TaskExecutionContext context =
                new TaskExecutionContext(null, (NodeEngineImpl) null, engine, null);
        assertSame(gateway, context.taskGateway());
        assertSame(gateway, context.taskGateway());
        verify(bindings).workerTaskGateway(context);
        verifyNoMoreInteractions(bindings);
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
        TaskExecutionContext context = mock(TaskExecutionContext.class);
        HazelcastWorkerTaskGateway gateway = new HazelcastWorkerTaskGateway(context);
        Address address = Address.createUnresolvedAddress("registered-worker", 5801);
        RuntimeException failed = new IllegalStateException("caller disconnected after send");
        when(context.sendToMember(any(AssignSplitOperation.class), eq(address))).thenThrow(failed);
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
        verify(context).sendToMember(any(AssignSplitOperation.class), eq(address));
        verifyNoMoreInteractions(context);
    }

    @Test
    void preservesProgressFieldsAndJavaSerialVersionUsedByDeployedTasks() throws Exception {
        Progress progress = new Progress();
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
