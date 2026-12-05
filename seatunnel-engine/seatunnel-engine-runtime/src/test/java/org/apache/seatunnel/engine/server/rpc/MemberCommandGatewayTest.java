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
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;
import org.apache.seatunnel.engine.rpc.WorkerTaskGateway;
import org.apache.seatunnel.engine.server.EngineMember;
import org.apache.seatunnel.engine.server.JobDispatcher;
import org.apache.seatunnel.engine.server.WorkerTaskExecutor;
import org.apache.seatunnel.engine.server.checkpoint.JobCheckpointManager;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobController;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.InvalidClassException;
import java.net.ProtocolException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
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
    void followsTheElectedCounterOwnerWithoutReplayingAdditions() throws Exception {
        MemberEndpoint first = new MemberEndpoint("first", 1001);
        MemberEndpoint next = new MemberEndpoint("next", 1002);
        EngineMember sender = mock(EngineMember.class, RETURNS_DEEP_STUBS);
        ZetaClusterBackend membership = sender.getClusterBackend();
        when(membership.coordinatorEndpoint())
                .thenReturn(first, first, next, next, next, next, first);
        EngineMember firstOwner = mock(EngineMember.class, RETURNS_DEEP_STUBS);
        EngineMember nextOwner = mock(EngineMember.class, RETURNS_DEEP_STUBS);
        when(firstOwner.getClusterBackend().isLocalCoordinator()).thenReturn(true, true, false);
        when(firstOwner.getClusterBackend().coordinatorUnavailable(any()))
                .thenReturn(new IllegalStateException("not elected"));
        when(nextOwner.getClusterBackend().isLocalCoordinator()).thenReturn(true);

        CounterStateStore<String> oldCounters =
                firstOwner
                        .getEngineContext()
                        .getStateStores()
                        .authoritative()
                        .errorHandlerCounterStore();
        CounterStateStore<String> newCounters =
                nextOwner
                        .getEngineContext()
                        .getStateStores()
                        .authoritative()
                        .errorHandlerCounterStore();
        when(oldCounters.initializeIfAbsent("records", 7L)).thenReturn(true);
        when(oldCounters.addAndGet("records", 2L)).thenReturn(9L);
        when(newCounters.get("records")).thenReturn(null);
        MemberRpcTransport transport = mock(MemberRpcTransport.class);
        when(transport.request(any(), any()))
                .thenAnswer(
                        request -> {
                            MemberEndpoint target = request.getArgument(0);
                            EngineMember owner = first.equals(target) ? firstOwner : nextOwner;
                            return CompletableFuture.completedFuture(
                                    new WorkerCommandService(owner)
                                            .execute(request.getArgument(1)));
                        });
        MemberCommandGateway sending =
                new MemberCommandGateway(sender, transport, endpoint -> endpoint);
        CounterStateStore<String> worker = sending.workerErrorCounters();
        assertTrue(worker.initializeIfAbsent("records", 7L));
        assertEquals(9L, worker.addAndGet("records", 2L));
        assertNull(worker.get("records"));
        worker.set("records", 13L);
        worker.remove("records");
        TaskGroupLocation group = new TaskGroupLocation(1L, 2, 3);
        when(nextOwner.getEngineContext().getStateStores().jobStateStore().get(group))
                .thenReturn(ExecutionState.FINISHED);
        assertTrue(sending.coordinatorTaskIsEnded(group));
        assertThrows(CompletionException.class, () -> worker.incrementAndGet("records"));
        verify(oldCounters, never()).addAndGet("records", 1L);
        verify(newCounters).set("records", 13L);
        verify(newCounters).remove("records");

        byte[] invalid =
                MemberRpcFrame.encode(
                        WorkerCommandProtocol.MAGIC,
                        WorkerCommandProtocol.Command.ERROR_COUNTER_ADD.id,
                        out -> {
                            MemberRpcFrame.writeBytes(out, new byte[0]);
                            out.writeLong(1);
                            out.writeByte(1);
                        });
        assertThrows(
                ProtocolException.class,
                () -> new WorkerCommandService(nextOwner).execute(invalid));
        verify(newCounters, never()).addAndGet("", 1L);
    }

    @Test
    void independentWorkerRestoresMetricsFromTheCoordinator() {
        WorkerTaskExecutor executor = mock(WorkerTaskExecutor.class, RETURNS_DEEP_STUBS);
        WorkerTaskGateway worker = mock(WorkerTaskGateway.class);
        TaskLocation task = new TaskLocation(new TaskGroupLocation(7, 8, 9), 1, 2);
        SeaTunnelMetricsContext restored = new SeaTunnelMetricsContext();
        when(worker.readCoordinatorTaskMetrics(task)).thenReturn(restored, null);
        TaskExecutionContext context = new TaskExecutionContext(null, null, executor, worker);
        assertSame(restored, context.getOrCreateMetricsContext(task));
        assertNotNull(context.getOrCreateMetricsContext(task));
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
