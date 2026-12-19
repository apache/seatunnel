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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.EndpointQualifier;
import com.hazelcast.internal.server.ServerConnectionManager;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.lang.reflect.Method;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.when;

/**
 * Verifies that a heartbeat is sent to the exact master its codec was negotiated for.
 *
 * <p>The compact fixed-slot payload must only reach the member that advertised it. The send is
 * bound to the captured master address, so an active-master switch between the codec check and the
 * invocation cannot deliver the compact payload to a different member that never advertised it.
 */
class DefaultSlotServiceHeartbeatDestinationTest {

    private static Address address(String host, int port) {
        try {
            return new Address(host, port);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void sendsToTheCapturedMasterEvenWhenTheActiveMasterChanges() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        Address captured = address("127.0.0.1", 5801);
        Address switched = address("127.0.0.1", 5901);
        // The active master moves to another member after the codec was selected for `captured`.
        when(nodeEngine.getMasterAddress()).thenReturn(switched);
        DefaultSlotService slotService = new DefaultSlotService(nodeEngine, null, null);
        WorkerHeartbeatOperation operation = mock(WorkerHeartbeatOperation.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);

        try (MockedStatic<NodeEngineUtil> util = Mockito.mockStatic(NodeEngineUtil.class)) {
            util.when(
                            () ->
                                    NodeEngineUtil.sendOperationToMemberNode(
                                            eq(nodeEngine), any(), eq(captured)))
                    .thenReturn(future);

            InvocationFuture<Object> result = invokeSend(slotService, operation, captured);

            Assertions.assertSame(future, result);
            util.verify(
                    () ->
                            NodeEngineUtil.sendOperationToMemberNode(
                                    nodeEngine, operation, captured));
            util.verify(() -> NodeEngineUtil.sendOperationToMasterNode(any(), any()), never());
        }
    }

    @Test
    void bindsCompactHeartbeatToTheConnectionUsedByTheInvocation() throws Exception {
        NodeEngineImpl engine = mock(NodeEngineImpl.class, Mockito.RETURNS_DEEP_STUBS);
        Address master = address("127.0.0.1", 5801);
        WorkerHeartbeatOperation heartbeat = new WorkerHeartbeatOperation(null, UUID.randomUUID());
        ServerConnectionManager connections = mock(ServerConnectionManager.class);
        when(engine.getNode().getServer().getConnectionManager(EndpointQualifier.MEMBER))
                .thenReturn(connections);
        InvocationBuilder builder = mock(InvocationBuilder.class, Mockito.RETURNS_SELF);
        when(engine.getOperationService()
                        .createInvocationBuilder(SeaTunnelServer.SERVICE_NAME, heartbeat, master))
                .thenReturn(builder);

        invokeSend(new DefaultSlotService(engine, null, null), heartbeat, master);

        ArgumentCaptor<ServerConnectionManager> bound =
                ArgumentCaptor.forClass(ServerConnectionManager.class);
        Mockito.verify(builder).setConnectionManager(bound.capture());
        Mockito.verify(builder).invoke();
        Assertions.assertEquals(
                ResourceDataSerializerHook.FIXED_SLOT_HEARTBEAT_TYPE, heartbeat.getClassId());
        bound.getValue().getOrConnect(master, 0);
        Mockito.verify(connections).getOrConnect(master, 0);
        Assertions.assertEquals(
                ResourceDataSerializerHook.WORKER_HEARTBEAT_TYPE, heartbeat.getClassId());
    }

    @Test
    void usesTheMasterNodeSendWhenTheMasterIsNotKnownYet() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        DefaultSlotService slotService = new DefaultSlotService(nodeEngine, null, null);
        WorkerHeartbeatOperation operation = mock(WorkerHeartbeatOperation.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);

        try (MockedStatic<NodeEngineUtil> util = Mockito.mockStatic(NodeEngineUtil.class)) {
            util.when(() -> NodeEngineUtil.sendOperationToMasterNode(eq(nodeEngine), any()))
                    .thenReturn(future);

            InvocationFuture<Object> result = invokeSend(slotService, operation, null);

            Assertions.assertSame(future, result);
            util.verify(() -> NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation));
            util.verify(
                    () -> NodeEngineUtil.sendOperationToMemberNode(any(), any(), any()), never());
        }
    }

    @SuppressWarnings("unchecked")
    private InvocationFuture<Object> invokeSend(
            DefaultSlotService slotService, WorkerHeartbeatOperation operation, Address master)
            throws Exception {
        Method method =
                DefaultSlotService.class.getDeclaredMethod(
                        "sendHeartbeatToMaster", WorkerHeartbeatOperation.class, Address.class);
        method.setAccessible(true);
        return (InvocationFuture<Object>) method.invoke(slotService, operation, master);
    }
}
