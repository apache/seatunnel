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
import org.apache.seatunnel.resource.process.ipc.channel.IpcChannelInitializer;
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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
import java.util.Arrays;
import java.util.List;
import java.util.Random;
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

    /** Hold both directions inside a large transfer before submitting either renewal. */
    @Test
    void renewalsAndTaskFailuresPassLargeTransfersInBothDirections() throws Exception {
        CountDownLatch writing = new CountDownLatch(2);
        CountDownLatch fail = new CountDownLatch(1);
        String diagnostic =
                "injected task failure " + "\uD83D\uDE80".repeat(IpcFrameHeader.SEGMENT_BYTES);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger received = new AtomicInteger();
        byte[] state = new byte[4 * 1024 * 1024 + 17];
        new Random(42).nextBytes(state);
        IpcCommand<byte[], Boolean> checkpoint =
                IpcCommand.single(IpcMessage.CHECKPOINT_CALLBACK, byte[].class, Boolean.class);
        IpcChannelInitializer endpoint =
                handlers ->
                        handlers.addLast(TaskCommands.LEASE, ignored -> true)
                                .addLast(
                                        INVOKE,
                                        value -> {
                                            fail.await(10, TimeUnit.SECONDS);
                                            throw new IOException(diagnostic);
                                        })
                                .addLast(
                                        checkpoint,
                                        bytes -> {
                                            received.incrementAndGet();
                                            return Arrays.equals(state, bytes);
                                        });
        try (PipedInputStream fromParent = new PipedInputStream(128 * 1024);
                PipedInputStream fromChild = new PipedInputStream(128 * 1024);
                PipedOutputStream toParent = slowPipe(fromChild, writing, resume);
                PipedOutputStream toChild = slowPipe(fromParent, writing, resume);
                JobProcessChannel parent =
                        new JobProcessChannel(serializer, fromChild, toChild, error -> {});
                JobProcessChannel child =
                        new JobProcessChannel(serializer, fromParent, toParent, error -> {})) {
            parent.start(endpoint);
            child.start(endpoint);
            CompletableFuture<Long> task = parent.request(INVOKE, 1L);
            CompletableFuture<Boolean> upload = child.request(checkpoint, state);
            CompletableFuture<Boolean> download = parent.request(checkpoint, state);
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            CompletableFuture<Boolean> up = child.request(TaskCommands.LEASE);
            CompletableFuture<Boolean> down = parent.request(TaskCommands.LEASE);
            fail.countDown();
            assertTrue(up.get(5, TimeUnit.SECONDS));
            assertTrue(down.get(5, TimeUnit.SECONDS));
            ExecutionException error =
                    assertThrows(ExecutionException.class, () -> task.get(5, TimeUnit.SECONDS));
            String failure = error.getCause().getMessage();
            assertTrue(failure.startsWith("java.io.IOException: injected task failure"));
            assertTrue(failure.endsWith("..."));
            assertFalse(Character.isHighSurrogate(failure.charAt(failure.length() - 4)));
            assertEquals(0, received.get());
            resume.countDown();
            assertTrue(upload.get(5, TimeUnit.SECONDS));
            assertTrue(download.get(5, TimeUnit.SECONDS));
            assertEquals(2, received.get());
        } finally {
            fail.countDown();
            resume.countDown();
        }
    }

    /** Limit the simulated pipe bandwidth until the renewals complete. */
    private static PipedOutputStream slowPipe(
            PipedInputStream peer, CountDownLatch writing, CountDownLatch resume)
            throws IOException {
        return new PipedOutputStream(peer) {
            private boolean started;

            @Override
            public void write(byte[] data, int offset, int length) throws IOException {
                while (length > 0) {
                    int count = Math.min(length, 64 * 1024);
                    super.write(data, offset, count);
                    if (count == 64 * 1024) {
                        if (!started) {
                            started = true;
                            writing.countDown();
                        }
                        try {
                            resume.await(30, TimeUnit.MILLISECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IOException(interrupted);
                        }
                    }
                    length -= count;
                    offset += count;
                }
            }
        };
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aBlockedReplyCallbackCannotStopRenewalOrNestedCalls(boolean fail) throws Exception {
        CountDownLatch respond = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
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
                            handlers.addLast(TaskCommands.LEASE, ignored -> true)
                                    .addLast(
                                            INVOKE,
                                            value -> {
                                                respond.await(10, TimeUnit.SECONDS);
                                                if (fail && value == 1L) {
                                                    throw new IOException("injected task failure");
                                                }
                                                return child.request(MASTER, value)
                                                        .get(5, TimeUnit.SECONDS);
                                            }));
            CompletableFuture<Long> blocked =
                    parent.request(INVOKE, 1L)
                            .whenComplete((value, error) -> blockCallback(entered, release));
            respond.countDown();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertTrue(parent.request(TaskCommands.LEASE).get(3, TimeUnit.SECONDS));
            assertEquals(42L, parent.request(INVOKE, 41L).get(3, TimeUnit.SECONDS));
            assertFalse(blocked.isDone());
            release.countDown();
            if (fail) {
                ExecutionException error =
                        assertThrows(
                                ExecutionException.class, () -> blocked.get(5, TimeUnit.SECONDS));
                assertTrue(error.getCause().getMessage().contains("injected task failure"));
            } else {
                assertEquals(2L, blocked.get(5, TimeUnit.SECONDS));
            }
        } finally {
            release.countDown();
        }
    }

    private static void blockCallback(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            release.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    @Timeout(15)
    void queuedRenewalsCannotStarveOrReorderOrdinaryCalls() throws Exception {
        // The first header cannot fit. Queue both kinds of request before unblocking the writer.
        try (PipedInputStream wire = new PipedInputStream(16);
                PipedOutputStream output = new PipedOutputStream(wire);
                PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(serializer, input, output, error -> {})) {
            channel.start(handlers -> {});
            channel.request(READY);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> wire.available() > 0);
            channel.request(INVOKE, 2L);
            channel.request(INVOKE, 3L);
            for (int i = 0; i < 4; i++) {
                channel.request(TaskCommands.LEASE);
            }
            DataInputStream data = new DataInputStream(wire);
            List<Long> order = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                try (InboundFrame frame = decoder.read(data)) {
                    order.add(frame.id);
                }
            }
            assertEquals(List.of(1L, 4L, 2L, 5L, 3L, 6L, 7L), order);
        }
    }

    @Test
    void controlBacklogLeavesRoomForOneRenewalWithoutIncreasingTheLimit() throws Exception {
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer, input, OutputStream.nullOutputStream(), error -> {})) {
            channel.start(handlers -> {});
            for (int i = 0; i < PendingRequests.MAX_PENDING - 1; i++) {
                assertFalse(channel.request(CANCEL).isDone());
            }
            assertTrue(channel.request(CANCEL).isCompletedExceptionally());
            CompletableFuture<Boolean> renewal = channel.request(TaskCommands.LEASE);
            assertFalse(renewal.isDone());
            assertTrue(channel.request(TaskCommands.LEASE).isCompletedExceptionally());
            peer.close();
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> renewal.get(5, TimeUnit.SECONDS));
            assertTrue(failure.getCause() instanceof EOFException);
        }
    }

    @Test
    @Timeout(20)
    void disconnectBetweenSegmentsFailsAllCallsWithoutDeliveringPartialState() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger deliveries = new AtomicInteger();
        AtomicInteger disconnects = new AtomicInteger();
        try (PipedInputStream input = new PipedInputStream();
                DataOutputStream peer = new DataOutputStream(new PipedOutputStream(input));
                JobProcessChannel channel =
                        new JobProcessChannel(
                                serializer,
                                input,
                                OutputStream.nullOutputStream(),
                                error -> disconnects.incrementAndGet())) {
            channel.start(
                    handlers ->
                            handlers.addLast(
                                    (ctx, frame) -> {
                                        deliveries.incrementAndGet();
                                        return null;
                                    }));
            CompletableFuture<Long> ordinary = channel.request(INVOKE, 42L);
            CompletableFuture<Long> blocked =
                    ordinary.whenComplete((value, error) -> blockCallback(entered, release));
            CompletableFuture<Boolean> renewal = channel.request(TaskCommands.LEASE);
            new IpcFrameHeader(1L, IpcMessage.CHECKPOINT_CALLBACK, IpcFrameHeader.SEGMENT_BYTES + 1)
                    .writeTo(peer);
            peer.write(new byte[IpcFrameHeader.SEGMENT_BYTES]);
            peer.close();
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            for (CompletableFuture<?> pending : List.of(ordinary, renewal)) {
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> pending.get(5, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof EOFException, failure.toString());
            }
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> disconnects.get() == 1);
            assertEquals(0, deliveries.get());
            assertFalse(blocked.isDone());
            assertTrue(channel.request(READY).isCompletedExceptionally());
        } finally {
            release.countDown();
        }
        assertEquals(1, disconnects.get());
    }

    @Test
    void invalidSegmentBoundariesNeverDispatchAnotherTaskOrNestedTransfer() throws Exception {
        AtomicInteger dispatched = new AtomicInteger();
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(
                        error -> {},
                        handlers ->
                                handlers.addLast(decoder)
                                        .addLast(
                                                (ctx, frame) -> {
                                                    dispatched.incrementAndGet();
                                                    frame.close();
                                                    return null;
                                                }));
        for (int marker : new int[] {1, 2}) {
            for (IpcMessage type : List.of(IpcMessage.CANCEL, IpcMessage.RESPONSE)) {
                int size = IpcFrameHeader.SEGMENT_BYTES + 1;
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream output = new DataOutputStream(bytes);
                new IpcFrameHeader(1, IpcMessage.INVOKE, size).writeTo(output);
                output.write(new byte[IpcFrameHeader.SEGMENT_BYTES]);
                output.writeByte(marker);
                new IpcFrameHeader(2, type, type.isReply() ? size : 0).writeTo(output);
                IOException error =
                        assertThrows(
                                IOException.class,
                                () -> pipeline.fireChannelRead(stream(bytes.toByteArray())));
                assertFalse(error instanceof EOFException);
            }
        }
        assertEquals(0, dispatched.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, IpcFrameHeader.SEGMENT_BYTES})
    void versionOneReadsMarkersOnlyBetweenSegments(int tailBytes) throws Exception {
        byte[] payload = new byte[IpcFrameHeader.SEGMENT_BYTES + tailBytes];
        new Random(42).nextBytes(payload);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream output = new DataOutputStream(bytes);
        new IpcFrameHeader(1, IpcMessage.DEPLOY, payload.length).writeTo(output);
        output.write(payload, 0, IpcFrameHeader.SEGMENT_BYTES);
        if (tailBytes > 0) {
            output.writeByte(0);
            output.write(payload, IpcFrameHeader.SEGMENT_BYTES, tailBytes);
        }
        new IpcFrameHeader(2, IpcMessage.LEASE, 0).writeTo(output);

        byte[] wire = bytes.toByteArray();
        assertEquals(1, wire[4]);
        DataInputStream input = stream(wire);
        try (InboundFrame frame = decoder.read(input);
                InboundFrame next = decoder.read(input)) {
            byte[] actual = new byte[payload.length];
            frame.data.readFully(actual);
            assertArrayEquals(payload, actual);
            assertEquals(IpcMessage.LEASE, next.type);
            assertEquals(0, input.available());
        }
    }

    @Test
    void rejectsVersionTwoEvenForLargePayloads() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new IpcFrameHeader(1, IpcMessage.DEPLOY, IpcFrameHeader.SEGMENT_BYTES + 1)
                .writeTo(new DataOutputStream(bytes));
        byte[] header = bytes.toByteArray();
        header[4] = 2;
        assertThrows(IOException.class, () -> IpcFrameHeader.readFrom(stream(header)));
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
            assertThrows(ExecutionException.class, () -> first.get(5, TimeUnit.SECONDS));
            assertThrows(ExecutionException.class, () -> second.get(5, TimeUnit.SECONDS));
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
