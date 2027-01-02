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
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelHandlerContext;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.codec.SchedulableFrame;
import org.apache.seatunnel.engine.ipc.flow.DefaultIpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;
import org.apache.seatunnel.engine.ipc.transport.IpcWriteScheduler;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.PRIORITY;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SEGMENT;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.writerPipeline;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/** Exercise the public scheduler contract through the real codec, writer and segment boundaries. */
@Timeout(15)
class IpcWriteSchedulerTest {
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyAnIndependentKeyMayPassTheActiveTransfer(boolean transfer) throws Exception {
        byte[] body = new byte[SEGMENT * 3];
        OutboundFrame.PayloadWriter payload =
                transfer ? IpcPayload.takeOwnership(body) : out -> out.write(body);
        assertOrder(
                List.of(3L, 1L, 2L),
                new OutboundFrame<>(1, NORMAL, "A", payload),
                new OutboundFrame<>(2, PRIORITY, "A", out -> {}),
                new OutboundFrame<>(3, PRIORITY, "B", IpcPayload.takeOwnership(new byte[] {7})));
    }

    @Test
    void priorityCannotPassAnOlderQueuedFrameWithTheSameKey() throws Exception {
        assertOrder(
                List.of(1L, 2L, 3L),
                new OutboundFrame<>(1, NORMAL, "A", out -> out.write(new byte[SEGMENT + 1])),
                new OutboundFrame<>(2, NORMAL, "B", out -> {}),
                new OutboundFrame<>(3, PRIORITY, "B", out -> {}));
    }

    private static void assertOrder(List<Long> expected, OutboundFrame<?>... frames)
            throws Exception {
        BlockingQueue<Long> received = new ArrayBlockingQueue<>(frames.length);
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                new KeyScheduler(),
                                new DefaultIpcBudgetPolicy(SETTINGS),
                                cause -> {})) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(enqueueOnActivation(frames))
                                    .addLast((ctx, frame) -> received.add(frame.header.id)));
            for (long id : expected) {
                assertEquals(id, received.take());
            }
        }
    }

    @Test
    void incompatibleKeyFailsBeforeSerializationAndNullIsAllowed() throws Exception {
        CompletableFuture<Long> received = new CompletableFuture<>();
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                new KeyScheduler(),
                                new DefaultIpcBudgetPolicy(SETTINGS),
                                received::completeExceptionally)) {
            channel.start(
                    pipeline ->
                            pipeline.addLast((ctx, frame) -> received.complete(frame.header.id)));
            assertThrows(
                    ClassCastException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            1, NORMAL, 42, out -> fail("serializer invoked"))));
            channel.write(new OutboundFrame<>(2, NORMAL, out -> {}));
            assertEquals(2L, received.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void illegalInsertionStopsBeforeTheMarkerAndReleasesBothFrames() throws Exception {
        KeyScheduler scheduler =
                new KeyScheduler() {
                    @Override
                    public SchedulableFrame<String> pollInterleaved(
                            SchedulableFrame<String> current) {
                        return poll();
                    }
                };
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        CompletableFuture<Throwable> stopped = new CompletableFuture<>();
        IpcFramingProfile profile = new IpcFramingProfile(SETTINGS);
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input)) {
            IpcTransport transport = new IpcTransport(input, bytes, profile, scheduler);
            IpcChannelPipeline pipeline = writerPipeline(transport, profile, stopped::complete);
            try {
                OutboundFrame<?> large =
                        new OutboundFrame<>(1, NORMAL, "A", out -> out.write(new byte[64]));
                OutboundFrame<?> empty = new OutboundFrame<>(2, NORMAL, "B", out -> {});
                pipeline.write(large);
                pipeline.write(empty);
                pipeline.fireChannelActive();
                assertInstanceOf(IOException.class, stopped.get(5, TimeUnit.SECONDS));
                DataInputStream wire =
                        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
                profile.verify(wire);
                assertEquals(1, IpcFrameHeader.readFrom(wire, 64).id);
                assertEquals(SEGMENT, wire.available());
                // The disconnected manual pipeline is still open for a full-capacity probe.
                pipeline.write(large);
                pipeline.write(empty);
            } finally {
                transport.close(new IOException("test complete"));
            }
        }
    }

    @Test
    void failedOfferAndFailedPollReturnAllCustomPoolReservations() throws Exception {
        IpcBudget pool = new IpcBudget(2, 64);
        IllegalStateException rejected = new IllegalStateException("offer failed");
        IllegalStateException failed = new IllegalStateException("poll failed");
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        KeyScheduler scheduler =
                new KeyScheduler() {
                    @Override
                    public void offer(SchedulableFrame<String> frame) {
                        if (frame.header().id == 1) {
                            throw rejected;
                        }
                        super.offer(frame);
                    }

                    @Override
                    public SchedulableFrame<String> poll() {
                        throw failed;
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new ByteArrayOutputStream(),
                                SETTINGS,
                                scheduler,
                                type -> pool,
                                disconnected::complete)) {
            IpcPayload body = IpcPayload.takeOwnership(new byte[32]);
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    new IpcChannelHandler() {
                                        @Override
                                        public void channelActive(IpcChannelHandlerContext ctx) {
                                            assertSame(
                                                    rejected,
                                                    assertThrows(
                                                            IllegalStateException.class,
                                                            () ->
                                                                    ctx.write(
                                                                            new OutboundFrame<>(
                                                                                    1, NORMAL,
                                                                                    body))));
                                            assertDoesNotThrow(
                                                    () ->
                                                            ctx.write(
                                                                    new OutboundFrame<>(
                                                                            2, NORMAL, body)));
                                            assertDoesNotThrow(
                                                    () ->
                                                            ctx.write(
                                                                    new OutboundFrame<>(
                                                                            3, NORMAL, body)));
                                        }
                                    }));
            assertSame(failed, disconnected.get(5, TimeUnit.SECONDS));
            // Drain must return both slots and every retained byte before owner notification.
            try (IpcBudget.Reservation first = pool.acquire(64);
                    IpcBudget.Reservation second = pool.acquire()) {
                assertThrows(java.util.concurrent.RejectedExecutionException.class, pool::acquire);
            }
        }
    }

    /** Preload the entire queue before the transport starts its drain thread. */
    private static IpcChannelHandler enqueueOnActivation(OutboundFrame<?>... frames) {
        return new IpcChannelHandler() {
            @Override
            public void channelActive(IpcChannelHandlerContext ctx) {
                for (OutboundFrame<?> frame : frames) {
                    assertDoesNotThrow(() -> ctx.write(frame));
                }
                ctx.fireChannelActive();
            }
        };
    }

    /** FIFO with an exception for independent priority frames at segment boundaries. */
    static class KeyScheduler implements IpcWriteScheduler<String> {
        private final ArrayDeque<SchedulableFrame<String>> frames = new ArrayDeque<>();

        @Override
        public Class<String> orderingKeyType() {
            return String.class;
        }

        @Override
        public void offer(SchedulableFrame<String> frame) {
            frames.addLast(frame);
        }

        @Override
        public SchedulableFrame<String> poll() {
            return frames.pollFirst();
        }

        @Override
        public SchedulableFrame<String> pollInterleaved(SchedulableFrame<String> current) {
            // Only the first frame of each key is eligible, including the active frame.
            Set<String> seen = new HashSet<>();
            seen.add(current.orderingKey());
            var iterator = frames.iterator();
            while (iterator.hasNext()) {
                SchedulableFrame<String> frame = iterator.next();
                if (seen.add(frame.orderingKey()) && frame.isPriority()) {
                    iterator.remove();
                    return frame;
                }
            }
            return null;
        }

        @Override
        public void drain(Consumer<? super SchedulableFrame<String>> discard) {
            frames.forEach(discard);
            frames.clear();
        }
    }
}
