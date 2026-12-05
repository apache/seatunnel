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

package org.apache.seatunnel.engine.hazelcast.compat;

import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.hazelcast.HazelcastMemberEndpoints;
import org.apache.seatunnel.engine.cluster.hazelcast.MemberRpcCapabilities;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rpc.hazelcast.HazelcastMemberRpcTransport;
import org.apache.seatunnel.engine.server.serializable.ClientToServerOperationDataSerializerHook;

import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.config.Config;
import com.hazelcast.config.ConfigAccessor;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.ServiceConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.instance.impl.HazelcastInstanceProxy;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.util.executor.ManagedExecutorService;
import com.hazelcast.jet.impl.LiveOperationRegistry;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.executionservice.ExecutionService;
import com.hazelcast.spi.impl.operationservice.ExceptionAction;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.io.EOFException;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyInt;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class HazelcastMemberRpcOperationTest {
    @Test
    void roundTripsFramesBetweenTwoHazelcastMembers() throws Exception {
        String cluster = "member-rpc-" + UUID.randomUUID();
        SeaTunnelServer receiver = mock(SeaTunnelServer.class);
        when(receiver.getLiveOperationRegistry()).thenReturn(new LiveOperationRegistry());
        HazelcastInstanceProxy first = start(cluster, null, mock(SeaTunnelServer.class));
        try {
            MemberEndpoint local =
                    HazelcastMemberEndpoints.toEndpoint(
                            first.getCluster().getLocalMember().getAddress());
            when(receiver.handleMemberRpc(any(byte[].class)))
                    .thenAnswer(
                            call -> {
                                MemberRpcCaller.require(local, null);
                                assertEquals(MDCContext.of(73L, 4L, 9L), MDCContext.current());
                                byte[] request = call.getArgument(0);
                                return CompletableFuture.completedFuture(
                                        new byte[] {request[1], request[0]});
                            });
            HazelcastInstanceProxy second = start(cluster, local, receiver);
            try {
                MemberEndpoint remote =
                        HazelcastMemberEndpoints.toEndpoint(
                                second.getCluster().getLocalMember().getAddress());
                await().atMost(20, TimeUnit.SECONDS)
                        .until(() -> first.getCluster().getMembers().size() == 2);
                try (MemberRpcTransport sender =
                                new HazelcastMemberRpcTransport(
                                        first.getOriginal().node.getNodeEngine(), 10_000);
                        MDCContext ignored = MDCContext.of(73L, 4L, 9L).activate()) {
                    assertArrayEquals(
                            new byte[] {2, 4},
                            sender.request(remote, new byte[] {4, 2}).get(15, TimeUnit.SECONDS));
                }
                verify(receiver).handleMemberRpc(any(byte[].class));
            } finally {
                second.getLifecycleService().terminate();
            }
        } finally {
            first.getLifecycleService().terminate();
        }
    }

    @Test
    void concurrentHandlersCanWaitForNestedRequestsToTheSameMember() throws Exception {
        SeaTunnelServer service = mock(SeaTunnelServer.class);
        when(service.getLiveOperationRegistry()).thenReturn(new LiveOperationRegistry());
        HazelcastInstanceProxy node =
                start("nested-member-rpc-" + UUID.randomUUID(), null, service);
        MemberEndpoint local =
                HazelcastMemberEndpoints.toEndpoint(
                        node.getCluster().getLocalMember().getAddress());
        CountDownLatch bothHandlers = new CountDownLatch(2);
        try (MemberRpcTransport transport =
                new HazelcastMemberRpcTransport(node.getOriginal().node.getNodeEngine(), 10_000)) {
            when(service.handleMemberRpc(any(byte[].class)))
                    .thenAnswer(
                            call -> {
                                MemberRpcCaller.require(local, null);
                                byte[] frame = call.getArgument(0);
                                if (frame.length == 1) {
                                    return CompletableFuture.completedFuture(frame);
                                }
                                // Hold as many outer handlers as there are Hazelcast generic
                                // operation threads.
                                bothHandlers.countDown();
                                assertTrue(bothHandlers.await(5, TimeUnit.SECONDS));
                                byte[] nested =
                                        transport
                                                .request(local, new byte[] {frame[1]})
                                                .get(5, TimeUnit.SECONDS);
                                return CompletableFuture.completedFuture(nested);
                            });
            CompletableFuture<byte[]> first = transport.request(local, new byte[] {0, 1});
            CompletableFuture<byte[]> second = transport.request(local, new byte[] {0, 2});
            assertArrayEquals(new byte[] {1}, first.get(10, TimeUnit.SECONDS));
            assertArrayEquals(new byte[] {2}, second.get(10, TimeUnit.SECONDS));
        } finally {
            node.getLifecycleService().terminate();
        }
    }

    private static HazelcastInstanceProxy start(
            String cluster, MemberEndpoint seed, SeaTunnelServer service) {
        Config config = new Config().setClusterName(cluster);
        config.setProperty("hazelcast.wait.seconds.before.join", "0");
        config.setProperty("hazelcast.operation.thread.count", "2");
        config.setProperty("hazelcast.operation.generic.thread.count", "2");
        config.setProperty("hazelcast.io.thread.count", "1");
        config.getNetworkConfig()
                .setPort(0)
                .getInterfaces()
                .setEnabled(true)
                .addInterface("127.0.0.1");
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        if (seed != null) {
            join.getTcpIpConfig().addMember(seed.getHost() + ":" + seed.getPort());
        }
        MemberRpcCapabilities.advertise(config);
        ConfigAccessor.getServicesConfig(config)
                .addServiceConfig(
                        new ServiceConfig()
                                .setEnabled(true)
                                .setName(EngineMember.SERVICE_NAME)
                                .setImplementation(service));
        HazelcastInstanceProxy node =
                (HazelcastInstanceProxy) Hazelcast.newHazelcastInstance(config);
        // These tests install a mock ManagedService, so register the dispatcher as init would.
        HazelcastMemberRpcOperation.registerExecutor(node.getOriginal().node.getNodeEngine());
        return node;
    }

    @Test
    void repliesAsynchronouslyWithTheEnginePayload() throws Exception {
        UUID uuid = UUID.randomUUID();
        byte[] frame = {4, 2};
        HazelcastMemberRpcOperation op = new HazelcastMemberRpcOperation(uuid, frame);
        NodeEngine node = mock(NodeEngine.class);
        Member local = mock(Member.class);
        when(node.getLocalMember()).thenReturn(local);
        when(local.getUuid()).thenReturn(uuid);
        when(local.getAttribute(anyString())).thenReturn("1");
        op.setNodeEngine(node);
        EngineMember engine = mock(EngineMember.class);
        assertThrows(IllegalStateException.class, op::doRun);
        verifyNoInteractions(engine);
        Address caller = Address.createUnresolvedAddress("127.0.0.1", 5801);
        UUID callerId = UUID.randomUUID();
        OperationAccessor.setCallerAddress(op, caller);
        op.setCallerUuid(callerId);
        ClusterService cluster = mock(ClusterService.class);
        when(node.getClusterService()).thenReturn(cluster);
        assertThrows(IllegalStateException.class, op::doRun);
        verifyNoInteractions(engine);
        when(cluster.getMember(caller, callerId)).thenReturn(mock(MemberImpl.class));
        CompletableFuture<byte[]> engineReply = new CompletableFuture<>();
        when(engine.handleMemberRpc(frame)).thenReturn(engineReply);
        op.setService(engine);
        ExecutionService execution = mock(ExecutionService.class);
        ManagedExecutorService workers = mock(ManagedExecutorService.class);
        when(node.getExecutionService()).thenReturn(execution);
        when(execution.getExecutor(anyString())).thenReturn(workers);
        AtomicReference<Runnable> submitted = new AtomicReference<>();
        doAnswer(
                        call -> {
                            submitted.set(call.getArgument(0));
                            return null;
                        })
                .when(workers)
                .execute(any(Runnable.class));
        CompletableFuture<byte[]> pending = op.doRun();
        verifyNoInteractions(engine);
        submitted.get().run();
        byte[] reply = {11, 9};
        engineReply.complete(reply);
        assertArrayEquals(reply, pending.get());

        CompletableFuture<byte[]> stale = op.doRun();
        when(cluster.getMember(caller, callerId)).thenReturn(null);
        submitted.get().run();
        assertInstanceOf(
                IllegalStateException.class,
                assertThrows(ExecutionException.class, stale::get).getCause());
        verify(engine).handleMemberRpc(frame);

        when(cluster.getMember(caller, callerId)).thenReturn(mock(MemberImpl.class));
        doThrow(new RejectedExecutionException("node stopping"))
                .when(workers)
                .execute(any(Runnable.class));
        assertThrows(RejectedExecutionException.class, op::doRun);
    }

    @Test
    void rejectsReusedAddressAndNeverReplaysAnInvocation() {
        HazelcastMemberRpcOperation op =
                new HazelcastMemberRpcOperation(UUID.randomUUID(), new byte[] {1});
        NodeEngine node = mock(NodeEngine.class);
        Member local = mock(Member.class);
        when(node.getLocalMember()).thenReturn(local);
        when(local.getUuid()).thenReturn(UUID.randomUUID());
        op.setNodeEngine(node);
        EngineMember engine = mock(EngineMember.class);
        op.setService(engine);
        assertThrows(IllegalStateException.class, op::doRun);
        verifyNoInteractions(engine);
        assertEquals(
                ExceptionAction.THROW_EXCEPTION,
                op.onInvocationException(new IOException("reply lost")));
    }

    @Test
    void truncatedFrameCannotAllocateItsDeclaredSize() throws Exception {
        HazelcastMemberRpcOperation op = new HazelcastMemberRpcOperation();
        BufferObjectDataInput buffer = mock(BufferObjectDataInput.class);
        when(buffer.readString()).thenReturn(MDCContext.current().toString());
        when(buffer.readInt()).thenReturn(MemberRpcTransport.MAX_FRAME_BYTES);
        when(buffer.read(anyInt())).thenReturn(-1);
        assertThrows(EOFException.class, () -> op.readInternal(buffer));

        ObjectDataInput stream = mock(ObjectDataInput.class);
        when(stream.readString()).thenReturn(MDCContext.current().toString());
        when(stream.readInt()).thenReturn(MemberRpcTransport.MAX_FRAME_BYTES);
        doThrow(new EOFException()).when(stream).readFully(any(byte[].class), anyInt(), anyInt());
        assertThrows(EOFException.class, () -> op.readInternal(stream));
    }

    @Test
    void appendedFactoryTypeRejectsOversizedFramesBeforeAllocation() throws Exception {
        HazelcastMemberRpcOperation op =
                (HazelcastMemberRpcOperation)
                        new ClientToServerOperationDataSerializerHook().createFactory().create(18);
        assertEquals(18, op.getClassId());
        ObjectDataInput in = mock(ObjectDataInput.class);
        when(in.readString()).thenReturn(MDCContext.current().toString());
        when(in.readInt()).thenReturn(MemberRpcTransport.MAX_FRAME_BYTES + 1, -1);
        assertThrows(IOException.class, () -> op.readInternal(in));
        assertThrows(IOException.class, () -> op.readInternal(in));
    }
}
