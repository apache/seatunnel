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

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.checkpoint.JobCheckpointManager;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobController;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.InvalidClassException;
import java.net.ProtocolException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class MemberCommandGatewayTest {
    @Test
    void waitsForTheCoordinatorWithoutResolvingANullListener() {
        EngineMember member = mock(EngineMember.class);
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        when(member.getClusterBackend()).thenReturn(cluster);
        RuntimeException election = new IllegalStateException("election in progress");
        when(cluster.coordinatorUnavailable(any())).thenReturn(election);
        MemberRpcTransport transport = mock(MemberRpcTransport.class);
        MemberCommandGateway gateway =
                new MemberCommandGateway(
                        member,
                        transport,
                        peer -> {
                            throw new AssertionError("Listener lookup before coordinator election");
                        });
        ExecutionException failure =
                assertThrows(
                        ExecutionException.class,
                        () -> gateway.reportMetrics(Collections.emptyMap()).get());
        assertSame(election, failure.getCause());
        verifyNoInteractions(transport);
    }

    @Test
    void dispatchesTheSameCompleteFrameToTheSelectedCoordinator() throws Exception {
        EngineMember receiver = mock(EngineMember.class);
        JobDispatcher dispatcher = mock(JobDispatcher.class);
        JobController controller = mock(JobController.class);
        JobCheckpointManager checkpoints = mock(JobCheckpointManager.class);
        when(receiver.getCoordinatorService()).thenReturn(dispatcher);
        when(dispatcher.getJobMaster(7L)).thenReturn(controller);
        when(controller.getCheckpointManager()).thenReturn(checkpoints);
        MemberRpcTransport transport = mock(MemberRpcTransport.class);
        MemberCommandGateway receiving =
                new MemberCommandGateway(receiver, transport, endpoint -> endpoint);
        MemberEndpoint logical = new MemberEndpoint("coordinator", 5801);
        MemberEndpoint rpc = new MemberEndpoint("coordinator", 8401);
        when(transport.request(eq(rpc), any()))
                .thenAnswer(inv -> receiving.handle(inv.getArgument(1)).toCompletableFuture());
        EngineMember sender = mock(EngineMember.class);
        ZetaClusterBackend cluster = mock(ZetaClusterBackend.class);
        when(sender.getClusterBackend()).thenReturn(cluster);
        when(cluster.coordinatorEndpoint()).thenReturn(logical);
        MemberCommandGateway sending =
                new MemberCommandGateway(
                        sender,
                        transport,
                        endpoint -> {
                            assertEquals(logical, endpoint);
                            return rpc;
                        });
        TaskLocation task = new TaskLocation(new TaskGroupLocation(7, 8, 9), 1, 2);
        sending.notifyLastCheckpoint(7, task).toCompletableFuture().get();
        verify(checkpoints).readyToClose(task);
        byte[] malformed =
                MemberRpcFrame.encode(
                        WorkerCommandProtocol.MAGIC,
                        WorkerCommandProtocol.Command.LAST_CHECKPOINT.id,
                        out -> {
                            WorkerCommandProtocol.writeTask(out, task);
                            out.writeLong(7);
                            out.writeByte(42);
                        });
        assertThrows(ProtocolException.class, () -> receiving.handle(malformed));
        verifyNoMoreInteractions(checkpoints);
    }

    @Test
    void restrictsEventMaterializationToTheDeployedEventType() throws Exception {
        ClassLoader loader = getClass().getClassLoader();
        Event original =
                new Event(
                        Arrays.asList(
                                TablePath.of("catalog.reader"), TablePath.of("catalog.writer")));
        Event copy =
                (Event)
                        SourceEventPayload.read(
                                Event.class.getName(),
                                SerializationUtils.serialize(original),
                                loader);
        assertEquals(original.keys, copy.keys);
        byte[] other = SerializationUtils.serialize(new File("unrelated"));
        assertThrows(
                InvalidClassException.class,
                () -> SourceEventPayload.read(Event.class.getName(), other, loader));
        assertThrows(
                InvalidClassException.class,
                () -> SourceEventPayload.read(File.class.getName(), other, loader));
    }

    private static final class Event implements SourceEvent {
        private static final long serialVersionUID = 1L;
        private final List<TablePath> keys;

        Event(List<TablePath> keys) {
            this.keys = keys;
        }
    }
}
