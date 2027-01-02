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
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetPolicy;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.DefaultIpcWriteScheduler;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.PRIORITY;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SEGMENT;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.assertBudgetRejected;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.writerPipeline;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcBudgetTest {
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
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                new DefaultIpcWriteScheduler(),
                                policy,
                                received::completeExceptionally);
                IpcBudget.Reservation occupied = busy.acquire()) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) ->
                                            received.complete(frame.payload.readAllBytes())));
            assertBudgetRejected(
                    Reason.SLOTS_EXHAUSTED,
                    () -> channel.write(new OutboundFrame<>(1, NORMAL, out -> {})));
            // A bigger pool cannot make a priority frame span two segments.
            assertThrows(
                    IOException.class,
                    () -> channel.write(new OutboundFrame<>(2, PRIORITY, payload)));
            channel.write(new OutboundFrame<>(3, 255, payload));
            assertArrayEquals(body, received.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void customPolicyChargesBackingArraysAndRollsBackPartialEncoding() throws Exception {
        IpcBudget pool = new IpcBudget(1, SEGMENT);
        IpcPayload slice = IpcPayload.takeOwnership(new byte[2 * SEGMENT]).slice(0, SEGMENT);
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                OutputStream.nullOutputStream(),
                                SETTINGS,
                                new DefaultIpcWriteScheduler(),
                                type -> pool,
                                cause -> {})) {
            channel.start(pipeline -> {});
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> channel.write(new OutboundFrame<>(1, NORMAL, slice)));
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            2, NORMAL, out -> out.write(new byte[SEGMENT + 1]))));
            try (IpcBudget.Reservation restored = pool.acquire(SEGMENT)) {
                assertBudgetRejected(
                        Reason.SLOTS_EXHAUSTED,
                        () -> channel.write(new OutboundFrame<>(3, PRIORITY, out -> {})));
            }
        }
    }

    @Test
    void blockedWriterChargesTheBackingArrayAndSendsOnlyTheSlice() throws Exception {
        IpcSettings settings =
                IpcSettings.builder()
                        .segmentBytes(1024)
                        .maxMessageBytes(1024)
                        .maxPending(2)
                        .build();
        byte[] bytes = new byte[1024];
        Arrays.fill(bytes, 512, 1024, (byte) 42);
        IpcPayload first = IpcPayload.takeOwnership(bytes).slice(512, 512);
        IpcPayload second = IpcPayload.takeOwnership(new byte[1024]).slice(0, 512);
        IpcPayload oversized = IpcPayload.takeOwnership(new byte[2048]).slice(0, 1024);
        OutboundFrame<?> pinned = new OutboundFrame<>(5, NORMAL, oversized);
        // Even after reading the header, the pipe cannot hold the first payload.
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                PipedInputStream pipe = new PipedInputStream(256);
                DataInputStream wire = new DataInputStream(pipe);
                IpcChannel channel =
                        new IpcChannel(input, new PipedOutputStream(pipe), settings, cause -> {})) {
            channel.start(pipeline -> {});
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            channel.write(new OutboundFrame<>(1, NORMAL, first));
            new IpcFramingProfile(settings).verify(wire);
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertBudgetRejected(
                    Reason.BYTES_EXHAUSTED,
                    () -> channel.write(new OutboundFrame<>(2, NORMAL, second)));

            // The rejection returned its slot. Seeing the next header proves the first write
            // flushed and released its entire reservation before the retry.
            channel.write(new OutboundFrame<>(3, NORMAL, out -> {}));
            // A full slot pool must not mask the permanent rejection of a known-size payload.
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            assertBudgetRejected(
                    Reason.SLOTS_EXHAUSTED,
                    () -> channel.write(new OutboundFrame<>(4, NORMAL, second)));
            assertArrayEquals(Arrays.copyOfRange(bytes, 512, 1024), wire.readNBytes(512));
            assertEquals(3, IpcFrameHeader.readFrom(wire, 1024).id);
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            channel.write(new OutboundFrame<>(4, NORMAL, second));
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertArrayEquals(new byte[512], wire.readNBytes(512));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {NORMAL, PRIORITY})
    void failedProfileWriteReleasesTheFirstFrame(int type) throws Exception {
        IpcFramingProfile profile = new IpcFramingProfile(SETTINGS);
        int capacity = type == PRIORITY ? SEGMENT : SETTINGS.maxQueuedBytes;
        OutboundFrame<?> full =
                new OutboundFrame<>(1, type, IpcPayload.takeOwnership(new byte[capacity]));
        IOException failure = new IOException("profile write failed");
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        OutputStream failing =
                new OutputStream() {
                    @Override
                    public void write(int value) throws IOException {
                        throw failure;
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input)) {
            IpcTransport transport = new IpcTransport(input, failing, profile);
            IpcChannelPipeline pipeline =
                    writerPipeline(transport, profile, disconnected::complete);
            try {
                pipeline.write(full);
                pipeline.fireChannelActive();
                assertSame(failure, disconnected.get(5, TimeUnit.SECONDS));
                // The drain loop owns the reservation even if it fails before the first header.
                pipeline.write(full);
                pipeline.write(new OutboundFrame<>(2, type, out -> {}));
            } finally {
                transport.close(failure);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedInterleavedWriteReturnsBothReservations(boolean failMarker) throws Exception {
        IOException failure = new IOException("interleaved write failed");
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        CountDownLatch firstSegment = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        OutputStream failing =
                new OutputStream() {
                    @Override
                    public void write(byte[] data, int offset, int length) {
                        bytes.write(data, offset, length);
                        if (length == SEGMENT) {
                            firstSegment.countDown();
                            resume.join();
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
        OutboundFrame<?> normal =
                new OutboundFrame<>(1, NORMAL, IpcPayload.takeOwnership(new byte[64]));
        OutboundFrame<?> priority =
                new OutboundFrame<>(2, PRIORITY, out -> out.write(new byte[SEGMENT]));
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input)) {
            IpcFramingProfile profile = new IpcFramingProfile(SETTINGS);
            IpcTransport transport = new IpcTransport(input, failing, profile);
            IpcChannelPipeline pipeline =
                    writerPipeline(transport, profile, disconnected::complete);
            try {
                // Hold the writer at the first payload segment. A priority
                // frame queued before activation would win the very first dequeue instead.
                pipeline.write(normal);
                pipeline.fireChannelActive();
                assertTrue(firstSegment.await(5, TimeUnit.SECONDS));
                pipeline.write(priority);
                resume.complete(null);
                assertSame(failure, disconnected.get(5, TimeUnit.SECONDS));
                DataInputStream wire =
                        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
                profile.verify(wire);
                assertEquals(1, IpcFrameHeader.readFrom(wire, 64).id);
                wire.skipBytes(SEGMENT);
                if (!failMarker) {
                    assertEquals(IpcFrameHeader.INTERLEAVED_FRAME, wire.readUnsignedByte());
                    assertEquals(2, IpcFrameHeader.readFrom(wire, SEGMENT).id);
                    assertEquals(SEGMENT, wire.readNBytes(SEGMENT).length);
                }
                assertEquals(-1, wire.read());
                // Neither class has spare bytes. Both submissions need the failed writes' permits.
                pipeline.write(normal);
                pipeline.write(priority);
            } finally {
                resume.complete(null);
                transport.close(failure);
            }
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
                            new IpcFramingProfile(SETTINGS));
            IpcChannelPipeline pipeline =
                    IpcChannelPipeline.initialize(
                            cause -> {}, handlers -> handlers.addLast(transport).addLast(encoder));
            try {
                IpcPayload slice = IpcPayload.takeOwnership(new byte[32]).slice(0, 16);
                pipeline.write(new OutboundFrame<>(1, NORMAL, slice));
                pipeline.write(new OutboundFrame<>(2, NORMAL, slice));
            } finally {
                transport.stop();
            }
        }
    }

    @Test
    void failedEncodingReturnsBytesAndSlotsWithoutWritingPartialFrames() throws Exception {
        CompletableFuture<Long> received = new CompletableFuture<>();
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                received::completeExceptionally)) {
            channel.start(
                    pipeline ->
                            pipeline.addLast((ctx, frame) -> received.complete(frame.header.id)));
            IOException failure = new IOException("codec failed");
            for (int i = 0; i < 3; i++) {
                assertSame(
                        failure,
                        assertThrows(
                                IOException.class,
                                () ->
                                        channel.write(
                                                new OutboundFrame<>(
                                                        1,
                                                        NORMAL,
                                                        out -> {
                                                            out.write(new byte[64]);
                                                            throw failure;
                                                        }))));
            }
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            2, PRIORITY, out -> out.write(new byte[17]))));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            3, NORMAL, out -> out.write(new byte[65]))));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            3, PRIORITY, IpcPayload.takeOwnership(new byte[17]))));
            IpcPayload priority = IpcPayload.takeOwnership(new byte[2 * SEGMENT]).slice(0, SEGMENT);
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> channel.write(new OutboundFrame<>(3, PRIORITY, priority)));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame<>(
                                            3, NORMAL, IpcPayload.takeOwnership(new byte[65]))));
            IpcPayload body = IpcPayload.takeOwnership(new byte[64]);
            IpcPayload oversized = IpcPayload.compose(IpcPayload.takeOwnership(new byte[1]), body);
            assertThrows(
                    IOException.class,
                    () -> channel.write(new OutboundFrame<>(3, NORMAL, oversized)));
            // Both ranges send 64 bytes. Only the second drops the extra one-byte array.
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> channel.write(new OutboundFrame<>(3, NORMAL, oversized.slice(0, 64))));
            channel.write(new OutboundFrame<>(4, NORMAL, oversized.slice(1, 64)));
            assertEquals(4L, received.get(5, TimeUnit.SECONDS));
        }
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
