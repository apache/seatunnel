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

package org.apache.seatunnel.engine.ipc.flow;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.IpcChannel;
import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.base.AbstractIpcChannelTest;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class IpcBudgetTest extends AbstractIpcChannelTest {
    @Test
    void normalOnlyProfileSkipsUnusedPriorityCapacity() {
        // Two 1 GiB insertions overflow an int, but normal insertions use the normal pool.
        IpcFramingProfile profile =
                IpcFramingProfile.builder().segmentBytes(1 << 30).maxInterleavedFrames(2).build();
        IpcSettings settings =
                IpcSettings.builder().framingProfile(profile).maxMessageBytes(1 << 30).build();
        IpcBudgetPolicy policy = new DefaultIpcBudgetPolicy(settings);
        IpcBudget normal = policy.outboundBudget(0);
        for (int type = 1; type < 256; type++) {
            assertSame(normal, policy.outboundBudget(type));
        }
        try (IpcBudget.Reservation full = normal.acquire(settings.maxQueuedBytes)) {
            assertBudgetRejected(
                    Reason.BYTES_EXHAUSTED, () -> policy.outboundBudget(255).acquire(1));
        }
    }

    @Test
    void lastUnsignedTypeCanReservePriorityCapacity() {
        IpcFramingProfile profile =
                IpcFramingProfile.builder().priorityTypes(type -> type == 255).build();
        IpcSettings settings = IpcSettings.builder().framingProfile(profile).maxPending(1).build();
        IpcBudgetPolicy policy = new DefaultIpcBudgetPolicy(settings);
        try (IpcBudget.Reservation normal = policy.outboundBudget(0).acquire();
                IpcBudget.Reservation priority =
                        policy.outboundBudget(255).acquire(profile.segmentBytes)) {
            assertBudgetRejected(
                    Reason.SLOTS_EXHAUSTED, () -> policy.outboundBudget(255).acquire());
        }
    }

    @Test
    void priorityCapacityCoversOneGapAndIsBoundedByAvailableSlots() {
        IpcFramingProfile profile = priorityProfileBuilder().maxInterleavedFrames(2).build();
        IpcSettings.Builder builder = IpcSettings.builder().framingProfile(profile);
        IpcBudget pool = new DefaultIpcBudgetPolicy(builder.build()).outboundBudget(PRIORITY);
        try (IpcBudget.Reservation first = pool.acquire(40 * 1024);
                IpcBudget.Reservation second = pool.acquire(40 * 1024)) {
            assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> pool.acquire(48 * 1024 + 1));
        }

        IpcSettings single = builder.maxPending(1).build();
        IpcBudget bounded = new DefaultIpcBudgetPolicy(single).outboundBudget(PRIORITY);
        assertBudgetRejected(
                Reason.RESERVATION_TOO_LARGE, () -> bounded.acquire(profile.segmentBytes + 1));
    }

    @Test
    void explicitPriorityPoolBypassesDefaultCapacityCalculation() {
        IpcFramingProfile profile =
                priorityProfileBuilder().segmentBytes(1 << 30).maxInterleavedFrames(2).build();
        IpcSettings settings =
                IpcSettings.builder().framingProfile(profile).maxMessageBytes(1 << 30).build();
        assertThrows(IllegalArgumentException.class, () -> new DefaultIpcBudgetPolicy(settings));
        IpcBudget priority = new IpcBudget(1, SEGMENT);
        IpcBudgetPolicy policy = new DefaultIpcBudgetPolicy(settings, priority);
        assertSame(priority, policy.outboundBudget(PRIORITY));
        try (IpcBudget.Reservation normal =
                policy.outboundBudget(NORMAL).acquire(settings.maxQueuedBytes)) {
            assertBudgetRejected(
                    Reason.BYTES_EXHAUSTED, () -> policy.outboundBudget(NORMAL).acquire(1));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void separatePoolsCanServeTwoNormalTypesWithoutChangingFraming(boolean transfer)
            throws Exception {
        IpcBudget busy = new IpcBudget(1, SEGMENT);
        IpcBudget independent = new IpcBudget(1, 64);
        IpcBudgetPolicy policy = type -> type == NORMAL ? busy : independent;
        CompletableFuture<byte[]> received = new CompletableFuture<>();
        byte[] body = new byte[SEGMENT + 1];
        Arrays.fill(body, (byte) 7);
        OutboundFrame.PayloadWriter payload =
                transfer ? IpcPayload.takeOwnership(body) : out -> out.write(body);
        try (IpcChannel channel =
                        loopbackBuilder()
                                .budgetPolicy(policy)
                                .disconnected(received::completeExceptionally)
                                .build();
                IpcBudget.Reservation occupied = busy.acquire()) {
            channel.start(onFrame((ctx, frame) -> received.complete(frame.payload.readAllBytes())));
            assertWriteRejected(channel, Reason.SLOTS_EXHAUSTED, emptyFrame(1, NORMAL));
            // A bigger pool cannot make a priority frame span two segments.
            assertThrows(IOException.class, () -> channel.write(priorityFrame(2, payload)));
            channel.write(new OutboundFrame<>(3, 255, payload));
            assertArrayEquals(body, await(received));
        }
    }

    @ParameterizedTest
    @CsvSource({
        "16,    0,     0,     8", // Initial allocation would be 32 bytes.
        "1000,  0,     512,   600", // Doubling would exceed the entire pool.
        "49152, 0,     32768, 33792", // The custom pool is smaller than a segment.
        "65536, 40960, 16384, 17408", // Only 24 KiB are free in a shared pool.
        "66536, 0,     66048, 66136" // One full segment is already charged.
    })
    void streamingGrowthFitsTheSelectedPool(int capacity, int occupied, int split, int length)
            throws Exception {
        IpcBudget pool = new IpcBudget(2, capacity);
        byte[] body = new byte[length];
        Arrays.fill(body, 0, split, (byte) 1);
        Arrays.fill(body, split, length, (byte) 2);
        CompletableFuture<byte[]> received = new CompletableFuture<>();
        try (IpcBudget.Reservation other = pool.acquire(occupied);
                IpcChannel channel =
                        loopbackBuilder()
                                .settings(IpcSettings.builder().build())
                                .budgetPolicy(type -> pool)
                                .disconnected(received::completeExceptionally)
                                .build()) {
            channel.start(onFrame((ctx, frame) -> received.complete(frame.payload.readAllBytes())));
            channel.write(
                    normalFrame(
                            1,
                            out -> {
                                out.write(body, 0, split);
                                out.write(body, split, length - split);
                            }));
            assertArrayEquals(body, await(received));
        }
    }

    @Test
    void busyPoolCannotHideAnOversizedBulkWriteAcrossSegments() throws Exception {
        IpcBudget pool = new IpcBudget(2, SEGMENT);
        byte[] body = new byte[SEGMENT + 1];
        try (IpcChannel channel = loopbackBuilder().budgetPolicy(type -> pool).build()) {
            channel.start(pipeline -> {});
            try (IpcBudget.Reservation other = pool.acquire(1)) {
                assertWriteRejected(
                        channel,
                        Reason.RESERVATION_TOO_LARGE,
                        normalFrame(1, out -> out.write(body)));
                // The second write fits one segment by itself, but starts on a partial page.
                assertWriteRejected(
                        channel,
                        Reason.RESERVATION_TOO_LARGE,
                        normalFrame(
                                2,
                                out -> {
                                    out.write(body[0]);
                                    out.write(body, 1, SEGMENT);
                                }));
            }
            // Neither failed write can keep a slot or a partially allocated page.
            try (IpcBudget.Reservation full = pool.acquire(SEGMENT);
                    IpcBudget.Reservation remaining = pool.acquire()) {
                assertBudgetRejected(Reason.SLOTS_EXHAUSTED, pool::acquire);
            }
        }
    }

    @Test
    void crossSegmentWriteCanRetryWhenTheOtherReservationDrains() throws Exception {
        byte[] body = new byte[SEGMENT + 1];
        body[0] = 1;
        body[SEGMENT] = 2;
        IpcBudget pool = new IpcBudget(2, body.length);
        CompletableFuture<byte[]> received = new CompletableFuture<>();
        OutboundFrame<?> frame =
                normalFrame(
                        1,
                        out -> {
                            out.write(body[0]);
                            out.write(body, 1, SEGMENT);
                        });
        try (IpcChannel channel =
                loopbackBuilder()
                        .budgetPolicy(type -> pool)
                        .disconnected(received::completeExceptionally)
                        .build()) {
            channel.start(
                    onFrame((ctx, message) -> received.complete(message.payload.readAllBytes())));
            try (IpcBudget.Reservation other = pool.acquire(1)) {
                assertWriteRejected(channel, Reason.BYTES_EXHAUSTED, frame);
            }
            channel.write(frame);
            assertArrayEquals(body, await(received));
        }
    }

    @Test
    void rejectedStreamingGrowthRollsBackBeforePublishingTheFrame() throws Exception {
        IpcBudget pool = new IpcBudget(1, 40);
        CompletableFuture<Long> received = new CompletableFuture<>();
        try (IpcChannel channel =
                loopbackBuilder()
                        .settings(IpcSettings.builder().build())
                        .budgetPolicy(type -> pool)
                        .disconnected(received::completeExceptionally)
                        .build()) {
            channel.start(onFrame((ctx, frame) -> received.complete(frame.header.id)));
            assertWriteRejected(
                    channel,
                    Reason.RESERVATION_TOO_LARGE,
                    normalFrame(
                            1,
                            out -> {
                                out.write(new byte[40]);
                                out.write(1);
                            }));
            channel.write(normalFrame(2, out -> out.write(new byte[40])));
            assertEquals(2L, await(received));
        }
    }

    @Test
    void customPolicyChargesBackingArraysAndRollsBackPartialEncoding() throws Exception {
        IpcBudget pool = new IpcBudget(1, SEGMENT);
        IpcPayload slice = IpcPayload.takeOwnership(new byte[2 * SEGMENT]).slice(0, SEGMENT);
        try (IpcChannel channel = loopbackBuilder().budgetPolicy(type -> pool).build()) {
            channel.start(pipeline -> {});
            assertWriteRejected(channel, Reason.RESERVATION_TOO_LARGE, normalFrame(1, slice));
            assertWriteRejected(
                    channel,
                    Reason.RESERVATION_TOO_LARGE,
                    normalFrame(2, out -> out.write(new byte[SEGMENT + 1])));
            try (IpcBudget.Reservation restored = pool.acquire(SEGMENT)) {
                assertWriteRejected(channel, Reason.SLOTS_EXHAUSTED, emptyFrame(3, PRIORITY));
            }
        }
    }

    @Test
    void blockedWriterChargesTheBackingArrayAndSendsOnlyTheSlice() throws Exception {
        IpcSettings settings =
                IpcSettings.builder()
                        .framingProfile(IpcFramingProfile.builder().segmentBytes(1024).build())
                        .maxMessageBytes(1024)
                        .maxPending(2)
                        .build();
        byte[] bytes = new byte[1024];
        Arrays.fill(bytes, 512, 1024, (byte) 42);
        IpcPayload first = IpcPayload.takeOwnership(bytes).slice(512, 512);
        IpcPayload second = IpcPayload.takeOwnership(new byte[1024]).slice(0, 512);
        IpcPayload oversized = IpcPayload.takeOwnership(new byte[2048]).slice(0, 1024);
        OutboundFrame<?> pinned = normalFrame(5, oversized);
        // Even after reading the header, the pipe cannot hold the first payload.
        try (PipedInputStream pipe = new PipedInputStream(256);
                DataInputStream wire = new DataInputStream(pipe);
                IpcChannel channel =
                        new IpcChannel(
                                idleInput(), new PipedOutputStream(pipe), settings, cause -> {})) {
            channel.start(pipeline -> {});
            assertWriteRejected(channel, Reason.RESERVATION_TOO_LARGE, pinned);
            channel.write(normalFrame(1, first));
            settings.framingProfile().verify(wire);
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertWriteRejected(channel, Reason.BYTES_EXHAUSTED, normalFrame(2, second));

            // The rejection returned its slot. Seeing the next header proves the first write
            // flushed and released its entire reservation before the retry.
            channel.write(emptyFrame(3, NORMAL));
            // A full slot pool must not mask the permanent rejection of a known-size payload.
            assertWriteRejected(channel, Reason.RESERVATION_TOO_LARGE, pinned);
            assertWriteRejected(channel, Reason.SLOTS_EXHAUSTED, normalFrame(4, second));
            assertArrayEquals(Arrays.copyOfRange(bytes, 512, 1024), wire.readNBytes(512));
            assertEquals(3, IpcFrameHeader.readFrom(wire, 1024).id);
            assertWriteRejected(channel, Reason.RESERVATION_TOO_LARGE, pinned);
            channel.write(normalFrame(4, second));
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertArrayEquals(new byte[512], wire.readNBytes(512));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {NORMAL, PRIORITY})
    void failedProfileWriteReleasesTheFirstFrame(int type) throws Exception {
        int capacity = type == PRIORITY ? SEGMENT : SETTINGS.maxQueuedBytes;
        OutboundFrame<?> full =
                new OutboundFrame<>(1, type, IpcPayload.takeOwnership(new byte[capacity]));
        IOException failure = new IOException("profile write failed");
        OutputStream failing = failingOutput(failure);
        try (WriterFixture writer = new WriterFixture(failing)) {
            writer.pipeline.write(full);
            writer.pipeline.fireChannelActive();
            assertSame(failure, await(writer.disconnected));
            // The drain loop owns the reservation even if it fails before the first header.
            writer.pipeline.write(full);
            writer.pipeline.write(emptyFrame(2, type));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedInterleavedWriteReturnsBothReservations(boolean failMarker) throws Exception {
        IOException failure = new IOException("interleaved write failed");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Pause firstSegment = new Pause();
        OutputStream failing =
                new OutputStream() {
                    @Override
                    public void write(byte[] data, int offset, int length) {
                        bytes.write(data, offset, length);
                        if (length == SEGMENT) {
                            firstSegment.block();
                        }
                    }

                    @Override
                    public void write(int value) throws IOException {
                        assertEquals(IpcFrameHeader.INTERLEAVED_FRAME, value);
                        if (failMarker) {
                            throw failure;
                        }
                        bytes.write(value);
                    }

                    @Override
                    public void flush() throws IOException {
                        // The priority frame flushes before the second normal segment.
                        throw failure;
                    }
                };
        OutboundFrame<?> normal = normalFrame(1, IpcPayload.takeOwnership(new byte[64]));
        OutboundFrame<?> priority = priorityFrame(2, out -> out.write(new byte[SEGMENT]));
        try (WriterFixture writer = new WriterFixture(failing);
                firstSegment) {
            // Hold the writer at the first payload segment. A priority
            // frame queued before activation would win the very first dequeue instead.
            writer.pipeline.write(normal);
            writer.pipeline.fireChannelActive();
            firstSegment.awaitBlocked();
            writer.pipeline.write(priority);
            firstSegment.resume();
            assertSame(failure, await(writer.disconnected));
            DataInputStream wire =
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            writer.profile.verify(wire);
            assertEquals(1, IpcFrameHeader.readFrom(wire, 64).id);
            wire.skipBytes(SEGMENT);
            if (!failMarker) {
                assertEquals(IpcFrameHeader.INTERLEAVED_FRAME, wire.readUnsignedByte());
                assertEquals(2, IpcFrameHeader.readFrom(wire, SEGMENT).id);
                assertEquals(SEGMENT, wire.readNBytes(SEGMENT).length);
            }
            assertEquals(-1, wire.read());
            // Neither class has spare bytes. Both submissions need the failed writes' permits.
            writer.pipeline.write(normal);
            writer.pipeline.write(priority);
        }
    }

    @Test
    void stoppingTransportReturnsAllQueuedSliceBytesAndSlots() throws Exception {
        IpcFrameEncoder encoder = new IpcFrameEncoder(SETTINGS);
        // Leave the writer unstarted so stop() owns both frames. Reusing the encoder exposes
        // leaked reservations without inspecting its semaphores.
        for (int attempt = 0; attempt < 2; attempt++) {
            IpcTransport transport =
                    new IpcTransport(
                            new ByteArrayInputStream(new byte[0]),
                            OutputStream.nullOutputStream(),
                            SETTINGS.framingProfile());
            IpcChannelPipeline pipeline =
                    IpcChannelPipeline.initialize(
                            cause -> {},
                            handlers -> handlers.addLast(transport).addLast(encoder),
                            endpoint -> {});
            try {
                IpcPayload slice = IpcPayload.takeOwnership(new byte[32]).slice(0, 16);
                pipeline.write(normalFrame(1, slice));
                pipeline.write(normalFrame(2, slice));
            } finally {
                transport.stop();
            }
        }
    }

    @Test
    void failedEncodingReturnsBytesAndSlotsWithoutWritingPartialFrames() throws Exception {
        CompletableFuture<Long> received = new CompletableFuture<>();
        try (IpcChannel channel = loopback(received::completeExceptionally)) {
            channel.start(onFrame((ctx, frame) -> received.complete(frame.header.id)));
            IOException failure = new IOException("codec failed");
            OutboundFrame<?> broken =
                    normalFrame(
                            1,
                            out -> {
                                out.write(new byte[64]);
                                throw failure;
                            });
            for (int i = 0; i < 3; i++) {
                assertSame(failure, assertThrows(IOException.class, () -> channel.write(broken)));
            }
            // Check both the serialization and ownership-transfer paths at each wire limit.
            for (OutboundFrame<?> invalid :
                    List.of(
                            priorityFrame(2, out -> out.write(new byte[17])),
                            normalFrame(3, out -> out.write(new byte[65])),
                            priorityFrame(3, IpcPayload.takeOwnership(new byte[17])),
                            normalFrame(3, IpcPayload.takeOwnership(new byte[65])))) {
                assertThrows(IOException.class, () -> channel.write(invalid));
            }
            IpcPayload priority = IpcPayload.takeOwnership(new byte[2 * SEGMENT]).slice(0, SEGMENT);
            assertWriteRejected(channel, Reason.RESERVATION_TOO_LARGE, priorityFrame(3, priority));
            IpcPayload body = IpcPayload.takeOwnership(new byte[64]);
            IpcPayload oversized = IpcPayload.compose(IpcPayload.takeOwnership(new byte[1]), body);
            assertThrows(IOException.class, () -> channel.write(normalFrame(3, oversized)));
            // Both ranges send 64 bytes. Only the second drops the extra one-byte array.
            assertWriteRejected(
                    channel, Reason.RESERVATION_TOO_LARGE, normalFrame(3, oversized.slice(0, 64)));
            channel.write(normalFrame(4, oversized.slice(1, 64)));
            assertEquals(4L, await(received));
        }
    }

    @Test
    void optionalGrowthChargesOnlyTheGrantedBytes() {
        IpcBudget pool = new IpcBudget(2, 100);
        try (IpcBudget.Reservation frame = pool.acquire(20)) {
            assertThrows(IllegalArgumentException.class, () -> frame.grow(9, 8));
            assertThrows(IllegalArgumentException.class, () -> frame.grow(-1, 8));
            assertEquals(20, frame.grow(8, 20));
            try (IpcBudget.Reservation other = pool.acquire(50)) {
                assertEquals(8, frame.grow(8, 20));
                assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> frame.grow(3, 20));
                // A subsequent single-byte write can use both remaining bytes in one growth.
                assertEquals(2, frame.grow(1, 20));
                assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> frame.grow(1, 20));
            }
            // The pool now has 50 bytes left for this frame, including any spare capacity.
            assertEquals(50, frame.grow(1, Integer.MAX_VALUE));
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> frame.grow(1, 1));
        }
        pool.acquire(100).close();
    }

    @Test
    void growthDistinguishesTheTotalBudgetFromTheRemainingBytes() {
        IpcBudget budget = new IpcBudget(2, 1024);
        try (IpcBudget.Reservation first = budget.acquire(512)) {
            try (IpcBudget.Reservation other = budget.acquire(512)) {
                assertBudgetRejected(Reason.BYTES_EXHAUSTED, () -> first.grow(512));
                assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> first.grow(513));
                assertBudgetRejected(
                        Reason.RESERVATION_TOO_LARGE, () -> first.grow(Long.MAX_VALUE));
                assertThrows(IllegalArgumentException.class, () -> first.grow(-1));
            }
            // Only the temporary failure becomes admissible when the other frame drains.
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> first.grow(513));
            first.grow(512);
        }
        // Neither failed admission nor failed growth can leak permits.
        try (IpcBudget.Reservation full = budget.acquire(1024);
                IpcBudget.Reservation empty = budget.acquire()) {
            assertBudgetRejected(Reason.SLOTS_EXHAUSTED, budget::acquire);
        }
    }

    @Test
    void retainedCapacityCannotWrapIntoAnAvailableBudget() {
        // Reuse one half-array view to exercise the integer boundary with only 1 MiB of data.
        IpcPayload half = IpcPayload.takeOwnership(new byte[1 << 20]).slice(0, 1 << 19);
        IpcPayload[] parts = new IpcPayload[2048];
        Arrays.fill(parts, half);
        IpcPayload composite = IpcPayload.compose(parts);
        assertEquals(1 << 30, composite.length());
        assertEquals(1L << 31, composite.retainedBytes());
        IpcBudget budget = new IpcBudget(1, Integer.MAX_VALUE);
        try (IpcBudget.Reservation reservation = budget.acquire()) {
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> reservation.grow(composite.retainedBytes()));
            reservation.grow(Integer.MAX_VALUE);
        }
    }
}
