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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.protocol.MemberReplyProtocol;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.SchedulingProtocol;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;
import org.apache.seatunnel.engine.serializer.java.JavaDeploymentPayloadCodec;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.WorkerSlots;
import org.apache.seatunnel.engine.server.task.TaskGroupDeployment;

import org.junit.jupiter.api.Test;

import java.io.UncheckedIOException;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class MemberRpcServicesTest {
    @Test
    void memberFramesNeverConsultTheStorageOrLegacyDeploymentCodec() {
        EngineMember member = mock(EngineMember.class);
        try (MemberRpcServices services =
                new MemberRpcServices(
                        member, mock(MemberRpcTransport.class), Function.identity())) {
            DeploymentPayloadCodec codec = services.payloadCodec();
            assertSame(JavaDeploymentPayloadCodec.INSTANCE, codec);
            assertSame(codec, services.scheduling().payloadCodec());
            assertThrows(
                    UncheckedIOException.class,
                    () -> codec.decode(new byte[8], TaskGroupDeployment.class, null));
            verify(member, never()).getMemberBindings();
        }
    }

    @Test
    void rejectsAnUnrecognizedDescriptorBeforeTheWorkerInstallsTasks() throws Exception {
        EngineMember member = mock(EngineMember.class);
        WorkerTaskExecutor worker = mock(WorkerTaskExecutor.class);
        WorkerSlots slots = mock(WorkerSlots.class);
        when(member.getSlotService()).thenReturn(slots);
        when(slots.getSlotContext(any())).thenReturn(new SlotContext(1, worker));
        when(worker.deployTask(any(byte[].class), same(JavaDeploymentPayloadCodec.INSTANCE)))
                .thenCallRealMethod();
        SlotAllocation slot =
                SlotAllocation.create(
                        new MemberEndpoint("localhost", 5130),
                        1,
                        new ResourceProfile(CPU.of(1), Memory.of(1024)),
                        "slot-1");
        byte[] frame =
                MemberRpcFrame.encode(
                        SchedulingProtocol.MAGIC,
                        SchedulingProtocol.Command.DEPLOY.id(),
                        out -> {
                            SchedulingProtocol.writeSlot(out, slot);
                            MemberRpcFrame.writeBytes(out, new byte[8]);
                        });
        try (MemberRpcServices services =
                new MemberRpcServices(
                        member, mock(MemberRpcTransport.class), Function.identity())) {
            byte[] unauthorized = services.handle(frame).toCompletableFuture().get();
            assertThrows(SecurityException.class, () -> MemberReplyProtocol.decode(unauthorized));
            verifyNoInteractions(worker);
            ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
            when(member.getClusterBackend()).thenReturn(cluster);
            MemberEndpoint sender = new MemberEndpoint("master", 5810);
            when(cluster.containsMember(sender.getHost(), sender.getPort())).thenReturn(true);
            when(cluster.coordinatorEndpoint()).thenReturn(sender);
            MemberEndpoint other = new MemberEndpoint("worker", 5811);
            when(cluster.containsMember(other.getHost(), other.getPort())).thenReturn(true);
            byte[] wrongLeader =
                    MemberRpcCaller.fromMember(other, services::handle, frame)
                            .toCompletableFuture()
                            .get();
            assertThrows(SecurityException.class, () -> MemberReplyProtocol.decode(wrongLeader));
            verifyNoInteractions(worker);
            byte[] response =
                    MemberRpcCaller.fromMember(sender, services::handle, frame)
                            .toCompletableFuture()
                            .get();
            assertThrows(
                    EngineOperationException.class, () -> MemberReplyProtocol.decode(response));
            verify(worker).deployTask(any(byte[].class), same(JavaDeploymentPayloadCodec.INSTANCE));
            verify(worker, never()).deployTask(any(TaskGroupDeployment.class), any());
            verify(member, never()).getMemberBindings();
        }
    }
}
