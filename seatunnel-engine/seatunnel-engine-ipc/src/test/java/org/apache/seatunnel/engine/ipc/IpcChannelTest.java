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
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.channel.IpcDuplexHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.PRIORITY;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SEGMENT;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.assertBudgetRejected;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcChannelTest {
    @Test
    void defaultQueueBudgetFollowsTheMessageLimitUntilExplicitlySet() {
        IpcSettings.Builder builder = IpcSettings.builder();
        IpcSettings defaults = builder.build();
        assertEquals(64 * 1024, defaults.segmentBytes);
        assertEquals(64 * 1024 * 1024, defaults.maxMessageBytes);
        assertEquals(defaults.maxMessageBytes, defaults.maxQueuedBytes);
        assertEquals(4, defaults.maxPending);
        assertEquals(TrafficClass.NORMAL, defaults.trafficClass(PRIORITY));

        // Set the smaller message limit first. Only the final combination needs to be valid.
        IpcSettings small = builder.maxMessageBytes(64).segmentBytes(SEGMENT).build();
        assertEquals(64, small.maxQueuedBytes);
        IpcSettings larger = builder.maxQueuedBytes(256).maxMessageBytes(128).build();
        assertEquals(256, larger.maxQueuedBytes);
        assertEquals(64, small.maxMessageBytes);
    }

    @Test
    void eachBuildSnapshotsThePriorityTypes() {
        AtomicInteger selected = new AtomicInteger(255);
        AtomicInteger evaluations = new AtomicInteger();
        IpcSettings.Builder builder =
                IpcSettings.builder()
                        .priorityTypes(
                                type -> {
                                    evaluations.incrementAndGet();
                                    return type == selected.get();
                                });
        IpcSettings first = builder.build();
        selected.set(0);
        IpcSettings second = builder.build();

        assertEquals(TrafficClass.PRIORITY, first.trafficClass(255));
        assertEquals(TrafficClass.NORMAL, first.trafficClass(0));
        assertEquals(TrafficClass.NORMAL, second.trafficClass(255));
        assertEquals(TrafficClass.PRIORITY, second.trafficClass(0));
        assertEquals(2 * 256, evaluations.get());
    }

    @Test
    void builderRejectsInvalidLimitsAndMissingClassifier() {
        assertThrows(
                IllegalArgumentException.class,
                () -> IpcSettings.builder().segmentBytes(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IpcSettings.builder().maxMessageBytes(1).build());
        assertThrows(
                IllegalArgumentException.class, () -> IpcSettings.builder().maxPending(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IpcSettings.builder().maxQueuedBytes(0).build());
        assertThrows(NullPointerException.class, () -> IpcSettings.builder().priorityTypes(null));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 15, 16, 17, 32, 63, 64})
    void frameEndsAtItsLastByteEvenOnASegmentBoundary(int size) throws Exception {
        byte[] payload = new byte[size];
        Arrays.fill(payload, (byte) 0xff);
        BlockingQueue<byte[]> received = new ArrayBlockingQueue<>(2);
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input, new PipedOutputStream(input), SETTINGS, cause -> {})) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> received.add(frame.payload.readAllBytes())));
            channel.write(
                    new OutboundFrame<>(
                            1,
                            NORMAL,
                            out -> {
                                for (byte value : payload) {
                                    out.write(value);
                                }
                            }));
            channel.write(new OutboundFrame<>(2, NORMAL, out -> {}));
            assertArrayEquals(payload, received.poll(5, TimeUnit.SECONDS));
            assertArrayEquals(new byte[0], received.poll(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aFullNormalQueueStillAdmitsAPriorityFrameAtTheNextBoundary(boolean transfer)
            throws Exception {
        // Hold the first full segment so the writer cannot race ahead of either submission.
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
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
                                entered.countDown();
                                try {
                                    if (!resume.await(5, TimeUnit.SECONDS)) {
                                        throw new IOException("Segment was never released");
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new IOException(e);
                                }
                            }
                            super.write(bytes, offset, length);
                        }
                    };
            try (IpcChannel channel =
                    new IpcChannel(input, output, SETTINGS, result::completeExceptionally)) {
                channel.start(
                        pipeline ->
                                pipeline.addLast(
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
                channel.write(new OutboundFrame<>(1, NORMAL, body));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                try {
                    // The active frame holds every byte. An empty frame still fits one remaining
                    // slot.
                    assertBudgetRejected(
                            Reason.BYTES_EXHAUSTED,
                            () ->
                                    channel.write(
                                            new OutboundFrame<>(2, NORMAL, out -> out.write(1))));
                    channel.write(new OutboundFrame<>(3, NORMAL, out -> {}));
                    assertBudgetRejected(
                            Reason.SLOTS_EXHAUSTED,
                            () -> channel.write(new OutboundFrame<>(4, NORMAL, out -> {})));
                    OutboundFrame.PayloadWriter control =
                            transfer
                                    ? IpcPayload.takeOwnership(new byte[] {7})
                                    : out -> out.write(7);
                    channel.write(new OutboundFrame<>(5, PRIORITY, control));
                } finally {
                    resume.countDown();
                }
                assertArrayEquals(large, result.get(5, TimeUnit.SECONDS));
                assertEquals(
                        List.of(5L, 1L, 3L), List.of(order.take(), order.take(), order.take()));
            }
        }
    }

    @Test
    void closingFromAPriorityHandlerAbandonsTheEnclosingFrame() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream wire = new DataOutputStream(bytes);
        new IpcFramingProfile(SETTINGS).writeTo(wire);
        new IpcFrameHeader(1, NORMAL, SEGMENT + 1).writeTo(wire);
        wire.write(new byte[SEGMENT]);
        wire.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
        new IpcFrameHeader(2, PRIORITY, 0).writeTo(wire);
        wire.writeByte(42);

        // ByteArrayInputStream still serves buffered bytes after close. Leaving the tail readable
        // makes a late delivery deterministic without relying on a race between two threads.
        ByteArrayInputStream input = new ByteArrayInputStream(bytes.toByteArray());
        List<Long> delivered = new ArrayList<>();
        IOException stop = new IOException("endpoint closed during priority delivery");
        CompletableFuture<Thread> reader = new CompletableFuture<>();
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        try (IpcChannel channel =
                new IpcChannel(
                        input, OutputStream.nullOutputStream(), SETTINGS, disconnected::complete)) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> {
                                        reader.complete(Thread.currentThread());
                                        delivered.add(frame.header.id);
                                        if (frame.header.type == PRIORITY) {
                                            ctx.close(stop);
                                        }
                                    }));
            assertSame(stop, disconnected.get(5, TimeUnit.SECONDS));
            // The disconnect callback runs before control returns to the decoder.
            Thread thread = reader.get(5, TimeUnit.SECONDS);
            thread.join(TimeUnit.SECONDS.toMillis(5));
            assertFalse(thread.isAlive());
            assertEquals(List.of(2L), delivered);
            assertEquals(1, input.available());
        }
    }

    @Test
    void writesTravelBackwardsAndReadsResumeAtTheNextHandler() throws Exception {
        AtomicReference<IpcChannelPipeline> pipeline = new AtomicReference<>();
        CompletableFuture<Integer> decoded = new CompletableFuture<>();
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                decoded::completeExceptionally)) {
            channel.start(
                    handlers -> {
                        pipeline.set(handlers);
                        handlers.addLast(
                                new IpcDuplexHandler<InboundFrame, Integer>() {
                                    @Override
                                    public Class<InboundFrame> inboundType() {
                                        return InboundFrame.class;
                                    }

                                    @Override
                                    public void channelRead(
                                            IpcChannelHandlerContext ctx, InboundFrame frame)
                                            throws Exception {
                                        ctx.fireChannelRead(frame.payload.read());
                                    }

                                    @Override
                                    public Class<Integer> outboundType() {
                                        return Integer.class;
                                    }

                                    @Override
                                    public void write(IpcChannelHandlerContext ctx, Integer number)
                                            throws Exception {
                                        ctx.write(
                                                new OutboundFrame<>(
                                                        1, NORMAL, out -> out.write(number + 1)));
                                    }
                                });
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
            assertEquals(42, decoded.get(5, TimeUnit.SECONDS));
        }
    }
}
