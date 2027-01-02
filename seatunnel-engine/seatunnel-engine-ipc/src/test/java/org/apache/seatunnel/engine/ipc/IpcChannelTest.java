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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.base.AbstractIpcChannelTest;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.channel.IpcDuplexHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IpcChannelTest extends AbstractIpcChannelTest {
    @Test
    void defaultChannelBuilderTransfersItsStreamsOnlyOnce() throws Exception {
        PipedInputStream input = new PipedInputStream();
        IpcChannel.Builder builder = IpcChannel.builder(input, new PipedOutputStream(input));
        CompletableFuture<Long> received = new CompletableFuture<>();
        try (IpcChannel channel = builder.build()) {
            assertThrows(IllegalStateException.class, builder::build);
            channel.start(onFrame((ctx, frame) -> received.complete(frame.header.id)));
            channel.write(emptyFrame(7, NORMAL));
            assertEquals(7L, await(received));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 15, 16, 17, 32, 63, 64})
    void frameEndsAtItsLastByteEvenOnASegmentBoundary(int size) throws Exception {
        byte[] payload = new byte[size];
        Arrays.fill(payload, (byte) 0xff);
        BlockingQueue<byte[]> received = new ArrayBlockingQueue<>(2);
        try (IpcChannel channel = loopback(cause -> {})) {
            channel.start(onFrame((ctx, frame) -> received.add(frame.payload.readAllBytes())));
            OutboundFrame.PayloadWriter bytewise =
                    out -> {
                        for (byte value : payload) {
                            out.write(value);
                        }
                    };
            channel.write(normalFrame(1, bytewise));
            channel.write(emptyFrame(2, NORMAL));
            assertArrayEquals(payload, received.poll(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[0], received.poll(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aFullNormalQueueStillAdmitsAPriorityFrameAtTheNextBoundary(boolean transfer)
            throws Exception {
        // Hold the first full segment so the writer cannot race ahead of either submission.
        Pause firstSegment = new Pause();
        byte[] large = new byte[64];
        Arrays.fill(large, (byte) 42);
        BlockingQueue<Long> order = new ArrayBlockingQueue<>(3);
        CompletableFuture<byte[]> result = new CompletableFuture<>();
        try (PipedInputStream input = new PipedInputStream()) {
            PipedOutputStream output =
                    new PipedOutputStream(input) {
                        @Override
                        public void write(byte[] bytes, int offset, int length) throws IOException {
                            if (length == SEGMENT) {
                                firstSegment.block();
                            }
                            super.write(bytes, offset, length);
                        }
                    };
            try (IpcChannel channel =
                            new IpcChannel(input, output, SETTINGS, result::completeExceptionally);
                    firstSegment) {
                channel.start(
                        onFrame(
                                (ctx, frame) -> {
                                    order.add(frame.header.id);
                                    if (frame.header.id == 1) {
                                        result.complete(frame.payload.readAllBytes());
                                    } else if (frame.header.id == 5) {
                                        assertEquals(7, frame.payload.read());
                                    }
                                }));
                OutboundFrame.PayloadWriter body =
                        transfer ? IpcPayload.takeOwnership(large) : out -> out.write(large);
                channel.write(normalFrame(1, body));
                firstSegment.awaitBlocked();
                // An empty frame still fits the remaining slot while all bytes are charged.
                assertWriteRejected(
                        channel, Reason.BYTES_EXHAUSTED, normalFrame(2, out -> out.write(1)));
                channel.write(emptyFrame(3, NORMAL));
                assertWriteRejected(channel, Reason.SLOTS_EXHAUSTED, emptyFrame(4, NORMAL));
                OutboundFrame.PayloadWriter control =
                        transfer ? IpcPayload.takeOwnership(new byte[] {7}) : out -> out.write(7);
                channel.write(priorityFrame(5, control));
                firstSegment.resume();
                assertArrayEquals(large, await(result));
                assertEquals(
                        List.of(5L, 1L, 3L), List.of(order.take(), order.take(), order.take()));
            }
        }
    }

    @Test
    void readerExitsWhenAdmissionStopsBeforeTransportShutdown() throws Exception {
        CompletableFuture<Thread> reader = new CompletableFuture<>();
        try (IpcChannel channel = loopback(reader::completeExceptionally)) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> {
                                        pipeline.stopAdmission();
                                        reader.complete(Thread.currentThread());
                                    }));
            channel.write(emptyFrame(1, NORMAL));
            // Leave the transport open until the reader has exited on its own.
            Thread thread = await(reader);
            thread.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse(thread.isAlive());
        }
    }

    @Test
    void closingFromAPriorityHandlerAbandonsTheEnclosingFrame() throws Exception {
        // The stream still serves buffered bytes after close, so a late read is observable.
        ByteArrayInputStream input = interleaved(new byte[0]);
        List<Long> delivered = new ArrayList<>();
        IOException stop = new IOException("endpoint closed during priority delivery");
        CompletableFuture<Thread> reader = new CompletableFuture<>();
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        try (IpcChannel channel =
                new IpcChannel(
                        input, OutputStream.nullOutputStream(), SETTINGS, disconnected::complete)) {
            channel.start(
                    onFrame(
                            (ctx, frame) -> {
                                reader.complete(Thread.currentThread());
                                delivered.add(frame.header.id);
                                if (frame.header.type == PRIORITY) {
                                    ctx.close(stop);
                                }
                            }));
            assertSame(stop, await(disconnected));
            // The disconnect callback runs before control returns to the decoder.
            Thread thread = await(reader);
            thread.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse(thread.isAlive());
            assertEquals(List.of(2L), delivered);
            // Neither the continuation marker nor the final payload byte should be consumed.
            assertEquals(2, input.available());
        }
    }

    @Test
    void writesTravelBackwardsAndReadsResumeAtTheNextHandler() throws Exception {
        AtomicReference<IpcChannelPipeline> pipeline = new AtomicReference<>();
        CompletableFuture<Integer> decoded = new CompletableFuture<>();
        try (IpcChannel channel = loopback(decoded::completeExceptionally)) {
            channel.start(
                    handlers -> {
                        pipeline.set(handlers);
                        // Each codec must skip the message already converted by its neighbor.
                        handlers.addLast(new IntegerCodec()).addLast(new IntegerCodec());
                        handlers.addLast(
                                new IpcInboundHandler<Integer>() {
                                    @Override
                                    public Class<Integer> inboundType() {
                                        return Integer.class;
                                    }

                                    @Override
                                    public void channelRead(
                                            IpcChannelHandlerContext ctx, Integer number) {
                                        decoded.complete(number);
                                    }
                                });
                    });
            assertThrows(
                    IllegalStateException.class, () -> pipeline.get().addLast((ctx, frame) -> {}));
            channel.write(41);
            assertEquals(42, await(decoded));
        }
    }

    private static final class IntegerCodec
            implements IpcDuplexHandler<InboundFrame, Integer>, IpcFrameHandler {
        @Override
        public void channelRead(IpcChannelHandlerContext ctx, InboundFrame frame) throws Exception {
            ctx.fireChannelRead(frame.payload.read());
        }

        @Override
        public Integer matchOutbound(Object message) {
            return IpcOutboundHandler.match(Integer.class, message);
        }

        @Override
        public void write(IpcChannelHandlerContext ctx, Integer number) throws Exception {
            ctx.write(normalFrame(1, out -> out.write(number + 1)));
        }
    }
}
