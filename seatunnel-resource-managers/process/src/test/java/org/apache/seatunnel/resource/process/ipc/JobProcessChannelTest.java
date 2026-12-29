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

package org.apache.seatunnel.resource.process.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandler;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.resource.process.ipc.channel.IpcDuplexHandler;
import org.apache.seatunnel.resource.process.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.resource.process.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.resource.process.ipc.protocol.InboundFrame;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcEnvelope;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcReply;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcRequest;
import org.apache.seatunnel.resource.process.ipc.rpc.IpcBusyException;
import org.apache.seatunnel.resource.process.ipc.rpc.PendingRequests;
import org.apache.seatunnel.resource.process.task.TaskCommands;
import org.apache.seatunnel.resource.process.task.TaskFlowControlHandler;
import org.apache.seatunnel.resource.process.task.message.OperationCall;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobProcessChannelTest {
    private static final IpcCommand<Void, Boolean> READY =
            IpcCommand.signal(IpcMessage.READY, Boolean.class);
    private static final IpcCommand<Void, Boolean> DEPLOY =
            IpcCommand.signal(IpcMessage.DEPLOY, Boolean.class);
    private static final IpcCommand<Void, Void> CANCEL =
            IpcCommand.signal(IpcMessage.CANCEL, Void.class);
    private static final IpcCommand<Long, Long> INVOKE =
            IpcCommand.single(IpcMessage.INVOKE, Long.class, Long.class);
    private static final IpcCommand<Long, Long> MASTER =
            IpcCommand.single(IpcMessage.MASTER, Long.class, Long.class);

    private final InternalSerializationService serializer =
            (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
    private final IpcFrameDecoder decoder = new IpcFrameDecoder(serializer);

    @AfterEach
    void dispose() {
        serializer.dispose();
    }

    private IpcReply<?> read(IpcChannelPipeline pipeline, IpcMessage type) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new IpcFrameHeader(1L, type, 0).writeTo(new DataOutputStream(bytes));
        try (InboundFrame frame = decoder.read(stream(bytes.toByteArray()))) {
            return pipeline.fireChannelRead(frame);
        }
    }

    private DataInputStream stream(byte[] bytes) {
        return new DataInputStream(new ByteArrayInputStream(bytes));
    }

    @Test
    void eventsTravelInOppositeDirectionsAndRepliesResumeAtThePreviousHandler() throws Exception {
        List<String> calls = new ArrayList<>();
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(
                        cause -> {},
                        handlers ->
                                handlers.addLast(
                                                new IpcOutboundHandler<String>() {
                                                    @Override
                                                    public Class<String> outboundType() {
                                                        return String.class;
                                                    }

                                                    @Override
                                                    public void write(
                                                            IpcChannelHandlerContext ctx,
                                                            String message) {
                                                        calls.add("pipe:" + message);
                                                    }
                                                })
                                        .addLast(tracingHandler("first", calls))
                                        .addLast(tracingHandler("second", calls))
                                        .addLast(
                                                (ctx, msg) -> {
                                                    ctx.write("reply");
                                                    return null;
                                                })
                                        .addLast(tracingHandler("last", calls)));
        read(pipeline, IpcMessage.READY);
        pipeline.write("outbound");
        pipeline.fireChannelInactive(new IOException("closed"));
        assertEquals(
                List.of(
                        "first:read",
                        "second:read",
                        "second:write",
                        "first:write",
                        "pipe:reply",
                        "last:write",
                        "second:write",
                        "first:write",
                        "pipe:outbound",
                        "first:inactive",
                        "second:inactive",
                        "last:inactive"),
                calls);
    }

    private IpcChannelHandler tracingHandler(String name, List<String> events) {
        return new IpcDuplexHandler<InboundFrame, String>() {
            @Override
            public Class<InboundFrame> inboundType() {
                return InboundFrame.class;
            }

            @Override
            public Class<String> outboundType() {
                return String.class;
            }

            @Override
            public IpcReply<?> channelRead(IpcChannelHandlerContext ctx, InboundFrame message)
                    throws Exception {
                events.add(name + ":read");
                return ctx.fireChannelRead(message);
            }

            @Override
            public void write(IpcChannelHandlerContext ctx, String message) throws Exception {
                events.add(name + ":write");
                ctx.write(message);
            }

            @Override
            public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                events.add(name + ":inactive");
                ctx.fireChannelInactive(cause);
            }
        };
    }

    @Test
    void guardsRunInOrderAndThePipelineFreezesBeforeDispatch() throws Exception {
        List<String> calls = new ArrayList<>();
        AtomicReference<IpcChannelPipeline> builder = new AtomicReference<>();
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(
                        error -> {},
                        handlers -> {
                            builder.set(handlers);
                            handlers.addLast(
                                            (next, frame) -> {
                                                calls.add("owner");
                                                return next.fireChannelRead(frame);
                                            })
                                    .addLast(
                                            (next, frame) -> {
                                                if (frame.type != IpcMessage.READY) {
                                                    throw new IOException("Stale executor");
                                                }
                                                calls.add("state");
                                                return next.fireChannelRead(frame);
                                            })
                                    .addLast(READY, input -> calls.add("ready"))
                                    .addLast(DEPLOY, input -> calls.add("deploy"));
                        });
        read(pipeline, IpcMessage.READY);
        assertThrows(IOException.class, () -> read(pipeline, IpcMessage.DEPLOY));
        assertEquals(List.of("owner", "state", "ready", "owner"), calls);
        assertThrows(IllegalStateException.class, () -> builder.get().addLast(CANCEL, in -> null));
        assertThrows(
                IllegalStateException.class,
                () ->
                        IpcChannelPipeline.initialize(
                                error -> {},
                                handlers ->
                                        handlers.addLast(DEPLOY, in -> null)
                                                .addLast(DEPLOY, in -> null)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        IpcChannelPipeline.initialize(
                                error -> {},
                                handlers ->
                                        handlers.addLast(
                                                IpcCommand.signal(IpcMessage.RESPONSE, Void.class),
                                                in -> null)));
    }

    @Test
    void aMatchingHandlerShortCircuitsLaterStepsEvenForANullReply() throws Exception {
        List<String> calls = new ArrayList<>();
        IpcChannelPipeline chain =
                IpcChannelPipeline.initialize(
                        error -> {},
                        handlers ->
                                handlers.addLast(
                                                CANCEL,
                                                data -> {
                                                    calls.add("cancel");
                                                    return null;
                                                })
                                        .addLast(
                                                (next, frame) -> {
                                                    calls.add("after-cancel");
                                                    return next.fireChannelRead(frame);
                                                })
                                        .addLast(DEPLOY, data -> calls.add("deploy")));
        read(chain, IpcMessage.CANCEL);
        assertEquals(List.of("cancel"), calls);
        read(chain, IpcMessage.DEPLOY);
        assertEquals(List.of("cancel", "after-cancel", "deploy"), calls);
        assertThrows(IOException.class, () -> read(chain, IpcMessage.MASTER));
    }

    @Test
    void aNestedCallbackCanReplyAndDisconnectFailsOutstandingRequests() throws Exception {
        CountDownLatch deploymentStarted = new CountDownLatch(1);
        CountDownLatch gate = new CountDownLatch(1);
        try (PipedInputStream fromParent = new PipedInputStream();
                PipedInputStream fromChild = new PipedInputStream();
                PipedOutputStream toParent = new PipedOutputStream(fromChild);
                PipedOutputStream toChild = new PipedOutputStream(fromParent);
                JobProcessChannel parent =
                        new JobProcessChannel(serializer, fromChild, toChild, error -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, fromParent, toParent, error -> {})) {
            parent.start(handlers -> handlers.addLast(MASTER, value -> value + 1));
            child.start(
                    handlers ->
                            handlers.addLast(
                                            INVOKE,
                                            value ->
                                                    child.request(MASTER, value)
                                                            .get(5, TimeUnit.SECONDS))
                                    .addLast(TaskCommands.LEASE, in -> true)
                                    .addLast(
                                            DEPLOY,
                                            in -> {
                                                deploymentStarted.countDown();
                                                gate.await(10, TimeUnit.SECONDS);
                                                return true;
                                            }));
            assertThrows(IllegalStateException.class, () -> child.start(handlers -> {}));
            assertThrows(
                    ExecutionException.class,
                    () -> parent.request(CANCEL).get(5, TimeUnit.SECONDS));
            assertEquals(42L, parent.request(INVOKE, 41L).get(5, TimeUnit.SECONDS));
            CompletableFuture<Boolean> pending = parent.request(DEPLOY);
            assertTrue(deploymentStarted.await(5, TimeUnit.SECONDS));
            assertTrue(parent.request(TaskCommands.LEASE).get(5, TimeUnit.SECONDS));
            assertFalse(pending.isDone());
            toParent.close();
            assertThrows(ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
            assertTrue(parent.request(INVOKE, 42L).isCompletedExceptionally());
        } finally {
            gate.countDown();
        }
    }

    @Test
    void blockedTaskAndControlHandlersStillAllowCheckpointCallbacksAndLeaseRenewal()
            throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch controlStarted = new CountDownLatch(1);
        AtomicInteger handled = new AtomicInteger();
        IpcCommand<Long, Long> callback =
                IpcCommand.single(IpcMessage.CHECKPOINT_CALLBACK, Long.class, Long.class);
        try (PipedInputStream fromParent = new PipedInputStream();
                PipedInputStream fromChild = new PipedInputStream();
                PipedOutputStream toParent = new PipedOutputStream(fromChild);
                PipedOutputStream toChild = new PipedOutputStream(fromParent);
                JobProcessChannel parent =
                        new JobProcessChannel(serializer, fromChild, toChild, error -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, fromParent, toParent, error -> {})) {
            parent.start(handlers -> handlers.addLast(MASTER, value -> value + 1));
            child.start(
                    handlers ->
                            handlers.addLast(
                                            INVOKE,
                                            value -> {
                                                handled.incrementAndGet();
                                                release.await(20, TimeUnit.SECONDS);
                                                return value;
                                            })
                                    .addLast(
                                            CANCEL,
                                            ignored -> {
                                                controlStarted.countDown();
                                                release.await(20, TimeUnit.SECONDS);
                                                return null;
                                            })
                                    .addLast(
                                            callback,
                                            value ->
                                                    child.request(MASTER, value)
                                                            .get(5, TimeUnit.SECONDS))
                                    .addLast(TaskCommands.LEASE, ignored -> true));

            // Exceed ordinary dispatch capacity while staying below sender admission limits.
            List<CompletableFuture<Long>> calls = new ArrayList<>();
            for (long id = 0; id < 64; id++) {
                calls.add(parent.request(INVOKE, id));
            }
            ExecutionException rejected =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    CompletableFuture.anyOf(
                                                    calls.toArray(new CompletableFuture<?>[0]))
                                            .get(5, TimeUnit.SECONDS));
            assertTrue(rejected.getCause() instanceof IpcBusyException, rejected.toString());
            CompletableFuture<Void> cancellation = parent.request(CANCEL);
            assertTrue(controlStarted.await(5, TimeUnit.SECONDS));
            assertTrue(parent.request(TaskCommands.LEASE).get(5, TimeUnit.SECONDS));
            assertEquals(42L, parent.request(callback, 41L).get(5, TimeUnit.SECONDS));
            assertFalse(cancellation.isDone());
            release.countDown();
            cancellation.get(5, TimeUnit.SECONDS);

            int accepted = 0;
            for (int index = 0; index < calls.size(); index++) {
                try {
                    assertEquals((long) index, calls.get(index).get(5, TimeUnit.SECONDS));
                    accepted++;
                } catch (ExecutionException busy) {
                    assertTrue(busy.getCause() instanceof IpcBusyException, busy.toString());
                }
            }
            assertTrue(accepted > 0);
            assertEquals(
                    accepted, handled.get(), "BUSY must be returned before invoking a handler");
        } finally {
            release.countDown();
        }
    }

    @Test
    void encodingFailuresReturnAdmissionToTheNextRequest() throws Exception {
        IpcCommand<Long, Long> broken =
                new IpcCommand<>(
                        IpcMessage.INVOKE,
                        (value, out) -> {
                            out.writeObject(value);
                            throw new IOException("injected encoder error");
                        },
                        input -> input.readObject(),
                        Long.class);
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                JobProcessChannel channel =
                        new JobProcessChannel(serializer, input, output, error -> {})) {
            channel.start(handlers -> {});
            for (int i = 0; i < PendingRequests.MAX_PENDING; i++) {
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> channel.request(broken, 42L).get(5, TimeUnit.SECONDS));
                assertEquals("injected encoder error", failure.getCause().getMessage());
            }
            assertEquals(0, output.size(), "a partial frame must never reach the wire");
            CompletableFuture<Long> next = channel.request(INVOKE, 42L);
            assertFalse(next.isDone());
            peer.close();
            assertThrows(ExecutionException.class, () -> next.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void disconnectFailureStillCompletesEveryInflightRequest() throws Exception {
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer,
                                input,
                                OutputStream.nullOutputStream(),
                                failure -> {
                                    throw new IllegalStateException("termination failed");
                                })) {
            channel.start(handlers -> {});
            CompletableFuture<Long> first = channel.request(INVOKE, 41L);
            CompletableFuture<Long> second = channel.request(INVOKE, 42L);
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            assertThrows(IllegalStateException.class, channel::close);
            assertTrue(first.isCompletedExceptionally());
            assertTrue(second.isCompletedExceptionally());
        }
    }

    @Test
    void cancellingTheCallerDoesNotConsumeReservedCheckpointOrControlCapacity() throws Exception {
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer,
                                input,
                                OutputStream.nullOutputStream(),
                                failure -> {})) {
            channel.start(handlers -> {});
            List<CompletableFuture<Long>> ordinary = new ArrayList<>();
            for (int i = 0; i < PendingRequests.MAX_PENDING; i++) {
                CompletableFuture<Long> call = channel.request(INVOKE, 42L);
                if (call.isCompletedExceptionally()) {
                    break;
                }
                ordinary.add(call);
            }
            assertFalse(ordinary.isEmpty());
            assertTrue(ordinary.size() < PendingRequests.MAX_PENDING);
            assertTrue(ordinary.get(0).cancel(false));
            assertTrue(channel.request(INVOKE, 42L).isCompletedExceptionally());
            CompletableFuture<Void> checkpoint =
                    channel.request(IpcCommand.signal(IpcMessage.CHECKPOINT_CALLBACK, Void.class));
            CompletableFuture<Boolean> lease = channel.request(TaskCommands.LEASE);
            assertFalse(checkpoint.isDone());
            assertFalse(lease.isDone());
            peer.close();
            assertThrows(ExecutionException.class, () -> checkpoint.get(5, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> lease.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void mismatchedPayloadNeverReachesTheHandlerOrPoisonsTheNextRequest() throws Exception {
        IpcCommand<String, Long> wrongType =
                IpcCommand.single(IpcMessage.INVOKE, String.class, Long.class);
        IpcCommand<Long, Long> trailingField =
                new IpcCommand<>(
                        IpcMessage.INVOKE,
                        (value, output) -> {
                            output.writeObject(value);
                            output.writeObject("unexpected");
                        },
                        input -> input.readObject(),
                        Long.class);
        List<Long> received = new ArrayList<>();
        try (PipedInputStream fromParent = new PipedInputStream();
                PipedInputStream fromChild = new PipedInputStream();
                PipedOutputStream toParent = new PipedOutputStream(fromChild);
                PipedOutputStream toChild = new PipedOutputStream(fromParent);
                JobProcessChannel parent =
                        new JobProcessChannel(serializer, fromChild, toChild, error -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, fromParent, toParent, error -> {})) {
            parent.start(handlers -> {});
            child.start(
                    handlers ->
                            handlers.addLast(
                                    INVOKE,
                                    value -> {
                                        received.add(value);
                                        return value;
                                    }));
            assertThrows(
                    ExecutionException.class,
                    () -> parent.request(wrongType, "bad").get(5, TimeUnit.SECONDS));
            assertThrows(
                    ExecutionException.class,
                    () -> parent.request(trailingField, 11L).get(5, TimeUnit.SECONDS));
            assertEquals(12L, parent.request(INVOKE, 12L).get(5, TimeUnit.SECONDS));
            assertEquals(List.of(12L), received);
        }
    }

    @Test
    void smallHeapBoundsBarrierFanOutWithoutHoldingBackLeases() throws Exception {
        IpcOutboundHandler<?> transport = Mockito.mock(IpcOutboundHandler.class);
        Mockito.doReturn(IpcEnvelope.class).when(transport).outboundType();
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(
                        cause -> {},
                        handlers ->
                                handlers.addLast(transport)
                                        .addLast(new TaskFlowControlHandler(192L * 1024 * 1024)));
        OperationCall barrier = new OperationCall(new BarrierFlowOperation(), null);
        IpcRequest<OperationCall, Object> first = new IpcRequest<>(1, TaskCommands.INVOKE, barrier);
        IpcRequest<OperationCall, Object> second =
                new IpcRequest<>(2, TaskCommands.MEMBER, barrier);
        pipeline.write(first);
        CompletableFuture<Void> sent = new CompletableFuture<>();
        Thread reader =
                new Thread(
                        () -> {
                            try {
                                pipeline.write(second);
                                sent.complete(null);
                            } catch (Exception failure) {
                                sent.completeExceptionally(failure);
                            }
                        });
        reader.start();
        try {
            Awaitility.await()
                    .atMost(5, TimeUnit.SECONDS)
                    .until(() -> reader.getState() == Thread.State.WAITING || sent.isDone());
            assertFalse(sent.isDone());
            pipeline.write(new IpcRequest<>(3, TaskCommands.LEASE, null));
            first.completion().complete(null);
            sent.get(5, TimeUnit.SECONDS);
        } finally {
            first.completion().complete(null);
            reader.interrupt();
            reader.join(5000);
        }
    }

    @Test
    void wireHeaderHasFixedCodesAndNetworkByteOrder() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream output = new DataOutputStream(bytes);
        new IpcFrameHeader(0x0102030405060708L, IpcMessage.DEPLOY, 2).writeTo(output);
        byte[] expected = {0x53, 0x54, 0x49, 0x50, 1, 0x10, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 2};
        assertArrayEquals(expected, bytes.toByteArray());
        output.writeShort(77);
        new IpcFrameHeader(7, IpcMessage.LEASE, 0).writeTo(output);
        DataInputStream stream = stream(bytes.toByteArray());
        try (InboundFrame first = decoder.read(stream);
                InboundFrame next = decoder.read(stream)) {
            assertEquals(IpcMessage.DEPLOY, first.type);
            assertEquals(0x0102030405060708L, first.id);
            assertEquals(IpcMessage.LEASE, next.type);
            assertEquals(7, next.id);
            assertEquals(0, stream.available());
        }
        assertEquals(0x80, IpcMessage.RESPONSE.code);
        for (IpcMessage type : IpcMessage.values()) {
            assertEquals(type, IpcMessage.fromCode(type.code));
        }
    }

    @Test
    void malformedHeadersAreRejectedBeforeReadingPayloads() throws Exception {
        for (int offset : new int[] {0, 4, 5, 6, 14}) {
            ByteBuffer header =
                    ByteBuffer.allocate(18)
                            .putInt(0x53544950)
                            .put((byte) 1)
                            .put((byte) 1)
                            .putLong(1)
                            .putInt(1);
            if (offset == 6) {
                header.putLong(offset, 0);
            } else if (offset == 14) {
                header.putInt(offset, IpcFrameHeader.MAX_PAYLOAD + 1);
            } else {
                header.put(offset, (byte) 0xff);
            }
            IOException error =
                    assertThrows(IOException.class, () -> decoder.read(stream(header.array())));
            assertFalse(error instanceof EOFException);
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new IpcFrameHeader(1, IpcMessage.READY, 4).writeTo(new DataOutputStream(bytes));
        assertThrows(EOFException.class, () -> decoder.read(stream(bytes.toByteArray())));
    }
}
