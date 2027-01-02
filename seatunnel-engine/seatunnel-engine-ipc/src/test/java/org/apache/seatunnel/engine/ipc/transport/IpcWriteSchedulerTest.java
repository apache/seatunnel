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

package org.apache.seatunnel.engine.ipc.transport;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.IpcChannel;
import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.base.AbstractIpcChannelTest;
import org.apache.seatunnel.engine.ipc.codec.SchedulableFrame;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/** Exercise the public scheduler contract through the real codec, writer and segment boundaries. */
class IpcWriteSchedulerTest extends AbstractIpcChannelTest {
    private static final IpcFramingProfile TWO_INSERTIONS =
            priorityProfileBuilder().segmentBytes(SEGMENT).maxInterleavedFrames(2).build();

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlyAnIndependentKeyMayPassTheActiveTransfer(boolean transfer) throws Exception {
        byte[] body = new byte[SEGMENT * 3];
        OutboundFrame.PayloadWriter payload =
                transfer ? IpcPayload.takeOwnership(body) : out -> out.write(body);
        assertOrder(
                loopbackBuilder().scheduler(String.class, new KeyScheduler()),
                List.of(3L, 1L, 2L),
                new OutboundFrame<>(1, NORMAL, "A", payload),
                new OutboundFrame<>(2, PRIORITY, "A", out -> {}),
                new OutboundFrame<>(3, PRIORITY, "B", IpcPayload.takeOwnership(new byte[] {7})));
    }

    @Test
    void priorityCannotPassAnOlderQueuedFrameWithTheSameKey() throws Exception {
        assertOrder(
                loopbackBuilder().scheduler(String.class, new KeyScheduler()),
                List.of(1L, 2L, 3L),
                new OutboundFrame<>(1, NORMAL, "A", out -> out.write(new byte[SEGMENT + 1])),
                new OutboundFrame<>(2, NORMAL, "B", out -> {}),
                new OutboundFrame<>(3, PRIORITY, "B", out -> {}));
    }

    @Test
    void twoIndependentFramesCanInterruptEachTransfer() throws Exception {
        // Unkeyed 4 and 5 can pass unkeyed 1. Frame 6 waits for the next boundary.
        // Frame 3 stays behind 2 both while 2 is queued and while it is being written.
        KeyScheduler scheduler =
                new KeyScheduler() {
                    @Override
                    boolean mayInterleave(SchedulableFrame<String> frame) {
                        return frame.header().length <= SEGMENT;
                    }
                };
        assertOrder(
                schedulingLoopback(TWO_INSERTIONS).scheduler(String.class, scheduler),
                List.of(4L, 5L, 1L, 6L, 2L, 3L),
                normalFrame(1, out -> out.write(new byte[SEGMENT + 1])),
                new OutboundFrame<>(2, NORMAL, "A", out -> out.write(new byte[SEGMENT + 1])),
                new OutboundFrame<>(3, PRIORITY, "A", out -> {}),
                normalFrame(4, out -> out.write(new byte[SEGMENT])),
                priorityFrame(5, out -> out.write(7)),
                new OutboundFrame<>(6, PRIORITY, "B", out -> {}));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void defaultInsertionsPreserveTheNextPriorityTurnAndNormalFifo(boolean allowTwo)
            throws Exception {
        IpcFramingProfile profile = SETTINGS.framingProfile();
        List<Long> expected = List.of(4L, 5L, 1L, 6L, 7L, 2L, 3L);
        if (allowTwo) {
            profile = TWO_INSERTIONS;
            // Inserting 5 and 6 leaves 7 its turn after 1. Small normal 3 cannot interrupt 2.
            expected = List.of(4L, 5L, 6L, 1L, 7L, 2L, 3L);
        }
        assertOrder(
                schedulingLoopback(profile),
                expected,
                normalFrame(1, out -> out.write(new byte[SEGMENT + 1])),
                normalFrame(2, out -> out.write(new byte[SEGMENT + 1])),
                normalFrame(3, out -> out.write(7)),
                emptyFrame(4, PRIORITY),
                emptyFrame(5, PRIORITY),
                emptyFrame(6, PRIORITY),
                emptyFrame(7, PRIORITY));
    }

    private static IpcChannel.Builder schedulingLoopback(IpcFramingProfile profile)
            throws IOException {
        return loopbackBuilder().settings(IpcSettings.builder().framingProfile(profile).build());
    }

    private static void assertOrder(
            IpcChannel.Builder builder, List<Long> expected, OutboundFrame<?>... frames)
            throws Exception {
        BlockingQueue<Long> received = new ArrayBlockingQueue<>(frames.length);
        try (IpcChannel channel = builder.build()) {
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
        try (IpcChannel channel =
                loopbackBuilder()
                        .scheduler(String.class, new KeyScheduler())
                        .disconnected(received::completeExceptionally)
                        .build()) {
            channel.start(onFrame((ctx, frame) -> received.complete(frame.header.id)));
            OutboundFrame<Integer> wrongKey =
                    new OutboundFrame<>(1, NORMAL, 42, out -> fail("serializer invoked"));
            assertThrows(ClassCastException.class, () -> channel.write(wrongKey));
            channel.write(emptyFrame(2, NORMAL));
            assertEquals(2L, await(received));
        }
    }

    @Test
    void repeatedWriterCloseDrainsTheSchedulerOnlyOnce() {
        KeyScheduler scheduler = new KeyScheduler();
        IpcWriter<String> writer =
                new IpcWriter<>(
                        OutputStream.nullOutputStream(),
                        SETTINGS.framingProfile(),
                        String.class,
                        scheduler);
        writer.close();
        writer.close();
        assertEquals(1, scheduler.drains);
    }

    @Test
    void failedDrainIsSuppressedBeforeNotifyingTheOwner() throws IOException {
        IllegalStateException failure = new IllegalStateException("drain failed");
        KeyScheduler scheduler =
                new KeyScheduler() {
                    @Override
                    public void drain(Consumer<? super SchedulableFrame<String>> discard) {
                        super.drain(discard);
                        throw failure;
                    }
                };
        CompletableFuture<Throwable[]> suppressed = new CompletableFuture<>();
        try (IpcChannel channel =
                loopbackBuilder()
                        .scheduler(String.class, scheduler)
                        .disconnected(cause -> suppressed.complete(cause.getSuppressed()))
                        .build()) {
            channel.close();
        }
        assertEquals(List.of(failure), List.of(await(suppressed)));
        assertEquals(1, scheduler.drains);
    }

    @Test
    void writerProtectsTypedQueueWhenACustomPipelineSkipsEncoderValidation() throws Exception {
        try (WriterFixture writer =
                new WriterFixture(
                        OutputStream.nullOutputStream(), String.class, new KeyScheduler())) {
            OutboundFrame<Integer> wrongKey = new OutboundFrame<>(1, NORMAL, 42, out -> {});
            assertThrows(ClassCastException.class, () -> writer.pipeline.write(wrongKey));
            writer.pipeline.write(emptyFrame(2, NORMAL));
            writer.pipeline.write(emptyFrame(3, NORMAL));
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
        try (WriterFixture writer = new WriterFixture(bytes, String.class, scheduler)) {
            OutboundFrame<?> large =
                    new OutboundFrame<>(1, NORMAL, "A", out -> out.write(new byte[2 * SEGMENT]));
            OutboundFrame<?> oversized =
                    new OutboundFrame<>(2, NORMAL, "B", out -> out.write(new byte[2 * SEGMENT]));
            writer.pipeline.write(large);
            writer.pipeline.write(oversized);
            writer.pipeline.fireChannelActive();
            assertInstanceOf(IOException.class, await(writer.disconnected));
            DataInputStream wire =
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            writer.profile.verify(wire);
            assertEquals(1, IpcFrameHeader.readFrom(wire, 64).id);
            assertEquals(SEGMENT, wire.available());
            // The disconnected manual pipeline is still open for a full-capacity probe.
            writer.pipeline.write(large);
            writer.pipeline.write(oversized);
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
        try (IpcChannel channel =
                loopbackBuilder()
                        .scheduler(String.class, scheduler)
                        .budgetPolicy(type -> pool)
                        .disconnected(disconnected::complete)
                        .build()) {
            IpcPayload body = IpcPayload.takeOwnership(new byte[32]);
            OnActive submit =
                    ctx -> {
                        assertSame(
                                rejected,
                                assertThrows(
                                        IllegalStateException.class,
                                        () -> ctx.write(normalFrame(1, body))));
                        assertDoesNotThrow(() -> ctx.write(normalFrame(2, body)));
                        assertDoesNotThrow(() -> ctx.write(normalFrame(3, body)));
                    };
            channel.start(pipeline -> pipeline.addLast(submit));
            assertSame(failed, await(disconnected));
            // Drain must return both slots and every retained byte before owner notification.
            try (IpcBudget.Reservation first = pool.acquire(64);
                    IpcBudget.Reservation second = pool.acquire()) {
                assertThrows(java.util.concurrent.RejectedExecutionException.class, pool::acquire);
            }
        }
    }

    /** Preload the entire queue before the transport starts its drain thread. */
    private static OnActive enqueueOnActivation(OutboundFrame<?>... frames) {
        return ctx -> {
            for (OutboundFrame<?> frame : frames) {
                assertDoesNotThrow(() -> ctx.write(frame));
            }
            ctx.fireChannelActive();
        };
    }

    /** FIFO with an exception for independent single-segment frames at segment boundaries. */
    static class KeyScheduler implements IpcWriteScheduler<String> {
        private final ArrayDeque<SchedulableFrame<String>> frames = new ArrayDeque<>();
        private int drains;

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
                String key = frame.orderingKey();
                if (key != null && !seen.add(key)) {
                    continue;
                }
                if (mayInterleave(frame)) {
                    iterator.remove();
                    return frame;
                }
            }
            return null;
        }

        boolean mayInterleave(SchedulableFrame<String> frame) {
            return frame.isPriority();
        }

        @Override
        public void drain(Consumer<? super SchedulableFrame<String>> discard) {
            drains++;
            frames.forEach(discard);
            frames.clear();
        }
    }
}
