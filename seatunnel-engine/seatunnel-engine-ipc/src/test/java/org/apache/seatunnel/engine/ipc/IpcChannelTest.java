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
import org.apache.seatunnel.engine.ipc.channel.IpcChannelInitializer;
import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.channel.IpcDuplexHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcInboundHandler;
import org.apache.seatunnel.engine.ipc.channel.IpcOutboundHandler;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcChannelTest {
    private static final int NORMAL = 231;
    private static final int PRIORITY = 17;
    private static final int SEGMENT = 16;
    private static final IpcSettings SETTINGS =
            IpcSettings.builder()
                    .segmentBytes(SEGMENT)
                    .maxMessageBytes(64)
                    .maxPending(2)
                    .maxQueuedBytes(64)
                    .priorityTypes(type -> type == PRIORITY)
                    .build();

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
    @CsvSource({"64, 64, -1", "64, 128, -1", "128, 64, -1", "64, 64, 0", "64, 64, 255"})
    void verifyFramingBeforeDeliveringAnyPayload(int sendKiB, int receiveKiB, int extraPriority)
            throws Exception {
        // A 64 KiB sender inserts a zero marker inside the 96 KiB payload. An unchecked 128 KiB
        // reader would silently deliver that marker as data and leave one byte on the wire.
        byte[] payload = new byte[96 * 1024];
        Arrays.fill(payload, (byte) 65);
        IpcSettings senderSettings = IpcSettings.builder().segmentBytes(sendKiB * 1024).build();
        IpcSettings receiverSettings =
                IpcSettings.builder()
                        .segmentBytes(receiveKiB * 1024)
                        .priorityTypes(type -> type == extraPriority)
                        .maxMessageBytes(256 * 1024)
                        .maxPending(1)
                        .build();
        BlockingQueue<byte[]> delivered = new ArrayBlockingQueue<>(2);
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        // No reverse traffic. The sender must be able to transmit without a handshake reply.
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                PipedInputStream wire = new PipedInputStream();
                IpcChannel sender =
                        new IpcChannel(
                                input, new PipedOutputStream(wire), senderSettings, cause -> {});
                IpcChannel receiver =
                        new IpcChannel(
                                wire,
                                OutputStream.nullOutputStream(),
                                receiverSettings,
                                closed::complete)) {
            receiver.start(
                    pipeline ->
                            pipeline.addLast(
                                    (ctx, frame) -> delivered.add(frame.payload.readAllBytes())));
            sender.start(pipeline -> {});
            sender.write(new OutboundFrame(1, NORMAL, IpcPayload.takeOwnership(payload)));
            if (sendKiB != receiveKiB || extraPriority >= 0) {
                Throwable failure = closed.get(5, TimeUnit.SECONDS);
                assertInstanceOf(IOException.class, failure);
                assertTrue(
                        failure.getMessage()
                                .contains(
                                        extraPriority >= 0
                                                ? "priority types mismatch"
                                                : "segment size mismatch"));
                assertTrue(delivered.isEmpty());
            } else {
                // Local limits may differ. The next header follows directly without a second
                // profile.
                sender.write(new OutboundFrame(2, NORMAL, out -> out.write(42)));
                assertArrayEquals(payload, delivered.poll(5, TimeUnit.SECONDS));
                assertArrayEquals(new byte[] {42}, delivered.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void framingProfileHasStableBitOrderAndRejectsOldOrTruncatedStreams() throws IOException {
        IpcFramingProfile profile =
                new IpcFramingProfile(
                        IpcSettings.builder()
                                .priorityTypes(type -> type == 0 || type == 17 || type == 255)
                                .build());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        profile.writeTo(new DataOutputStream(bytes));
        byte[] expected = ByteBuffer.allocate(40).putInt(0x53544601).putInt(65536).array();
        expected[8] = 1;
        expected[10] = 2;
        expected[39] = (byte) 128;
        assertArrayEquals(expected, bytes.toByteArray());
        assertThrows(
                EOFException.class,
                () ->
                        profile.verify(
                                new DataInputStream(
                                        new ByteArrayInputStream(
                                                expected, 0, expected.length - 1))));
        // Reject the old STIP magic immediately, even if no more bytes arrive.
        IOException legacy =
                assertThrows(
                        IOException.class,
                        () ->
                                profile.verify(
                                        new DataInputStream(
                                                new ByteArrayInputStream(
                                                        new byte[] {0x53, 0x54, 0x49, 0x50}))));
        assertFalse(legacy instanceof EOFException);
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
                    new OutboundFrame(
                            1,
                            NORMAL,
                            out -> {
                                for (byte value : payload) {
                                    out.write(value);
                                }
                            }));
            channel.write(new OutboundFrame(2, NORMAL, out -> {}));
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
                channel.write(new OutboundFrame(1, NORMAL, body));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                try {
                    // The active frame holds every byte. An empty frame still fits one remaining
                    // slot.
                    assertBudgetRejected(
                            Reason.BYTES_EXHAUSTED,
                            () -> channel.write(new OutboundFrame(2, NORMAL, out -> out.write(1))));
                    channel.write(new OutboundFrame(3, NORMAL, out -> {}));
                    assertBudgetRejected(
                            Reason.SLOTS_EXHAUSTED,
                            () -> channel.write(new OutboundFrame(4, NORMAL, out -> {})));
                    OutboundFrame.PayloadWriter control =
                            transfer
                                    ? IpcPayload.takeOwnership(new byte[] {7})
                                    : out -> out.write(7);
                    channel.write(new OutboundFrame(5, PRIORITY, control));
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
        OutboundFrame pinned = new OutboundFrame(5, NORMAL, oversized);
        // Even after reading the header, the pipe cannot hold the first payload.
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                PipedInputStream pipe = new PipedInputStream(256);
                DataInputStream wire = new DataInputStream(pipe);
                IpcChannel channel =
                        new IpcChannel(input, new PipedOutputStream(pipe), settings, cause -> {})) {
            channel.start(pipeline -> {});
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            channel.write(new OutboundFrame(1, NORMAL, first));
            new IpcFramingProfile(settings).verify(wire);
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertBudgetRejected(
                    Reason.BYTES_EXHAUSTED,
                    () -> channel.write(new OutboundFrame(2, NORMAL, second)));

            // The rejection returned its slot. Seeing the next header proves the first write
            // flushed and released its entire reservation before the retry.
            channel.write(new OutboundFrame(3, NORMAL, out -> {}));
            // A full slot pool must not mask the permanent rejection of a known-size payload.
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            assertBudgetRejected(
                    Reason.SLOTS_EXHAUSTED,
                    () -> channel.write(new OutboundFrame(4, NORMAL, second)));
            assertArrayEquals(Arrays.copyOfRange(bytes, 512, 1024), wire.readNBytes(512));
            assertEquals(3, IpcFrameHeader.readFrom(wire, 1024).id);
            assertBudgetRejected(Reason.RESERVATION_TOO_LARGE, () -> channel.write(pinned));
            channel.write(new OutboundFrame(4, NORMAL, second));
            assertEquals(512, IpcFrameHeader.readFrom(wire, 1024).length);
            assertArrayEquals(new byte[512], wire.readNBytes(512));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedInterleavedWriteReturnsBothReservations(boolean failMarker) throws Exception {
        IpcFrameEncoder encoder = new IpcFrameEncoder(SETTINGS);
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
        OutboundFrame normal = new OutboundFrame(1, NORMAL, IpcPayload.takeOwnership(new byte[64]));
        OutboundFrame priority =
                new OutboundFrame(2, PRIORITY, out -> out.write(new byte[SEGMENT]));
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input)) {
            IpcTransport transport = new IpcTransport(input, failing);
            IpcChannelPipeline pipeline =
                    IpcChannelPipeline.initialize(
                            disconnected::complete,
                            handlers ->
                                    handlers.addLast(transport)
                                            .addLast(new IpcFrameDecoder(SETTINGS))
                                            .addLast(encoder));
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
                new IpcFramingProfile(SETTINGS).verify(wire);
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
                            new ByteArrayInputStream(new byte[0]), OutputStream.nullOutputStream());
            IpcChannelPipeline pipeline =
                    IpcChannelPipeline.initialize(
                            cause -> {}, handlers -> handlers.addLast(transport).addLast(encoder));
            try {
                IpcPayload slice = IpcPayload.takeOwnership(new byte[32]).slice(0, 16);
                pipeline.write(new OutboundFrame(1, NORMAL, slice));
                pipeline.write(new OutboundFrame(2, NORMAL, slice));
            } finally {
                transport.stop();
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
                                                new OutboundFrame(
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
                                    new OutboundFrame(
                                            2, PRIORITY, out -> out.write(new byte[17]))));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame(3, NORMAL, out -> out.write(new byte[65]))));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame(
                                            3, PRIORITY, IpcPayload.takeOwnership(new byte[17]))));
            IpcPayload priority = IpcPayload.takeOwnership(new byte[2 * SEGMENT]).slice(0, SEGMENT);
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> channel.write(new OutboundFrame(3, PRIORITY, priority)));
            assertThrows(
                    IOException.class,
                    () ->
                            channel.write(
                                    new OutboundFrame(
                                            3, NORMAL, IpcPayload.takeOwnership(new byte[65]))));
            IpcPayload body = IpcPayload.takeOwnership(new byte[64]);
            IpcPayload oversized = IpcPayload.compose(IpcPayload.takeOwnership(new byte[1]), body);
            assertThrows(
                    IOException.class,
                    () -> channel.write(new OutboundFrame(3, NORMAL, oversized)));
            // Both ranges send 64 bytes. Only the second drops the extra one-byte array.
            assertBudgetRejected(
                    Reason.RESERVATION_TOO_LARGE,
                    () -> channel.write(new OutboundFrame(3, NORMAL, oversized.slice(0, 64))));
            channel.write(new OutboundFrame(4, NORMAL, oversized.slice(1, 64)));
            assertEquals(4L, received.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void versionOneUsesNetworkByteOrderAndAnUnsignedType() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new IpcFrameHeader(0x0102030405060708L, 231, 257).writeTo(new DataOutputStream(bytes));
        assertArrayEquals(
                new byte[] {
                    0x53, 0x54, 0x49, 0x50, 1, (byte) 231, 1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 1, 1
                },
                bytes.toByteArray());
    }

    @Test
    void headersUseBulkIoAndKeepFrameBoundaries() throws IOException {
        AtomicInteger writes = new AtomicInteger();
        ByteArrayOutputStream wire =
                new ByteArrayOutputStream() {
                    @Override
                    public void write(int b) {
                        writes.incrementAndGet();
                        super.write(b);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length) {
                        writes.incrementAndGet();
                        super.write(bytes, offset, length);
                    }
                };
        DataOutputStream output = new DataOutputStream(wire);
        new IpcFrameHeader(42L, NORMAL, 0).writeTo(output);
        new IpcFrameHeader(Long.MAX_VALUE, 255, 1).writeTo(output);
        assertEquals(2, writes.get());
        assertEquals(36, wire.size());
        output.writeByte(101);

        // A pipe need not return a complete header in one read.
        ByteArrayInputStream pipe =
                new ByteArrayInputStream(wire.toByteArray()) {
                    @Override
                    public int read(byte[] bytes, int offset, int length) {
                        return super.read(bytes, offset, Math.min(2, length));
                    }
                };
        DataInputStream input = new DataInputStream(pipe);
        IpcFrameHeader first = IpcFrameHeader.readFrom(input, 1);
        IpcFrameHeader second = IpcFrameHeader.readFrom(input, 1);
        assertEquals(42L, first.id);
        assertEquals(NORMAL, first.type);
        assertEquals(0, first.length);
        assertEquals(Long.MAX_VALUE, second.id);
        assertEquals(255, second.type);
        assertEquals(1, second.length);
        assertEquals(101, input.readUnsignedByte());
    }

    @Test
    void rejectsInvalidPrefixesWithoutWaitingForTheRestOfTheHeader() {
        for (byte[] prefix : List.of(new byte[4], new byte[] {0x53, 0x54, 0x49, 0x50, 2})) {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(prefix));
            IOException error =
                    assertThrows(IOException.class, () -> IpcFrameHeader.readFrom(input, 1));
            assertFalse(error instanceof EOFException);
        }
    }

    private enum Fault {
        OVERSIZED,
        INVALID_MARKER,
        INTERLEAVED_NORMAL,
        NESTED_SEGMENTS,
        TRUNCATED,
        BAD_MAGIC,
        BAD_VERSION
    }

    @ParameterizedTest
    @EnumSource(Fault.class)
    void invalidFramesStopTheReaderBeforeDelivery(Fault fault) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream wire = new DataOutputStream(bytes);
        new IpcFramingProfile(SETTINGS).writeTo(wire);
        int headerOffset = bytes.size();
        new IpcFrameHeader(1, NORMAL, fault == Fault.OVERSIZED ? 65 : 17).writeTo(wire);
        wire.write(new byte[SEGMENT]);
        if (fault == Fault.INVALID_MARKER) {
            wire.writeByte(99);
        } else if (fault == Fault.INTERLEAVED_NORMAL || fault == Fault.NESTED_SEGMENTS) {
            wire.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
            // A normal frame cannot interrupt. A priority frame cannot itself span segments.
            boolean normal = fault == Fault.INTERLEAVED_NORMAL;
            new IpcFrameHeader(2, normal ? NORMAL : PRIORITY, normal ? 0 : 17).writeTo(wire);
        } else {
            wire.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
        }
        byte[] encoded = bytes.toByteArray();
        if (fault == Fault.BAD_MAGIC) {
            encoded[headerOffset] = 0;
        } else if (fault == Fault.BAD_VERSION) {
            encoded[headerOffset + 4] = 2;
        }
        AtomicInteger deliveries = new AtomicInteger();
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        try (IpcChannel channel =
                new IpcChannel(
                        new ByteArrayInputStream(encoded),
                        OutputStream.nullOutputStream(),
                        SETTINGS,
                        disconnected::complete)) {
            channel.start(
                    pipeline -> pipeline.addLast((ctx, frame) -> deliveries.incrementAndGet()));
            Throwable cause = disconnected.get(5, TimeUnit.SECONDS);
            assertInstanceOf(IOException.class, cause);
            // Invalid headers must fail at validation, before reading the missing payload byte.
            assertEquals(fault == Fault.TRUNCATED, cause instanceof EOFException);
            assertEquals(0, deliveries.get());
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
                                                new OutboundFrame(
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void startupFailureClosesOutsideTheChannelMonitor(boolean initializerFails) {
        AtomicReference<IpcChannel> owner = new AtomicReference<>();
        List<String> events = new ArrayList<>();
        RuntimeException failure = new IllegalStateException("startup");
        OutputStream pipe =
                new ByteArrayOutputStream() {
                    @Override
                    public void close() {
                        assertFalse(Thread.holdsLock(owner.get()));
                        events.add("close");
                    }
                };
        try (IpcChannel channel =
                new IpcChannel(
                        InputStream.nullInputStream(),
                        pipe,
                        SETTINGS,
                        cause -> {
                            assertFalse(Thread.holdsLock(owner.get()));
                            assertSame(failure, cause);
                            events.add("owner");
                        })) {
            owner.set(channel);
            if (initializerFails) {
                assertSame(
                        failure,
                        assertThrows(
                                IllegalStateException.class,
                                () ->
                                        channel.start(
                                                pipeline -> {
                                                    throw failure;
                                                })));
            } else {
                channel.start(
                        pipeline ->
                                pipeline.addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                ctx.close(failure);
                                                events.add("return");
                                            }

                                            @Override
                                            public void channelInactive(
                                                    IpcChannelHandlerContext ctx, Throwable cause) {
                                                assertFalse(Thread.holdsLock(channel));
                                                assertSame(failure, cause);
                                                events.add("inactive");
                                            }
                                        }));
            }
        }
        assertEquals(
                initializerFails
                        ? List.of("owner", "close")
                        : List.of("owner", "return", "inactive", "close"),
                events);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void concurrentCloseWinsDuringStartup(boolean duringInit) {
        List<String> events = new ArrayList<>();
        ExecutorService closer = Executors.newSingleThreadExecutor();
        try (IpcChannel channel =
                new IpcChannel(
                        InputStream.nullInputStream(),
                        OutputStream.nullOutputStream(),
                        SETTINGS,
                        cause -> events.add("owner"))) {
            // A handler can depend on a peer shutdown from another thread. It must be possible
            // to return from close without waiting for this initializer or handler to return.
            Runnable close =
                    () -> {
                        try {
                            closer.submit(channel::close).get(5, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new AssertionError(e);
                        }
                    };
            IpcChannelInitializer initializer =
                    pipeline -> {
                        if (duringInit) {
                            close.run();
                        }
                        pipeline.addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                events.add("active");
                                                close.run();
                                                assertTrue(ctx.isInactive());
                                                ctx.fireChannelActive();
                                                events.add("return");
                                            }

                                            @Override
                                            public void channelInactive(
                                                    IpcChannelHandlerContext ctx, Throwable cause) {
                                                events.add("inactive");
                                            }
                                        })
                                .addLast(
                                        new IpcChannelHandler() {
                                            @Override
                                            public void channelActive(
                                                    IpcChannelHandlerContext ctx) {
                                                events.add("late activation");
                                            }
                                        });
                    };
            if (duringInit) {
                assertThrows(IllegalStateException.class, () -> channel.start(initializer));
                assertEquals(List.of("owner"), events);
            } else {
                channel.start(initializer);
                assertEquals(List.of("active", "owner", "return", "inactive"), events);
            }
            assertThrows(IOException.class, () -> channel.write(1));
            assertThrows(IllegalStateException.class, () -> channel.start(initializer));
        } finally {
            closer.shutdownNow();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void registrationFreezesEvenIfInitializationFails(boolean fail) {
        AtomicReference<IpcChannelPipeline> captured = new AtomicReference<>();
        IpcChannelHandler handler = new IpcChannelHandler() {};
        IpcChannelInitializer endpoint =
                pipeline -> {
                    captured.set(pipeline.addLast(handler));
                    if (fail) {
                        throw new IllegalArgumentException("failed to install endpoint");
                    }
                };
        if (fail) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> IpcChannelPipeline.initialize(cause -> {}, endpoint));
        } else {
            IpcChannelPipeline.initialize(cause -> {}, endpoint);
        }
        assertThrows(IllegalStateException.class, () -> captured.get().addLast(handler));
    }

    @Test
    void closeInOutboundTypeSelectionSkipsWriteAndDefersTeardown() {
        List<String> events = new ArrayList<>();
        AtomicReference<IpcChannelPipeline> installed = new AtomicReference<>();
        IOException stop = new IOException("closed during selection");
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Class<Integer> outboundType() {
                        events.add("select");
                        installed.get().fireChannelInactive(stop);
                        events.add("return");
                        return Integer.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, Integer value) {
                        events.add("write");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        assertSame(stop, cause);
                        events.add("inactive");
                    }
                };
        // The one-initializer overload treats all handlers as endpoints.
        IpcChannelPipeline pipeline =
                IpcChannelPipeline.initialize(cause -> {}, p -> p.addLast(sender));
        installed.set(pipeline);
        assertThrows(IOException.class, () -> pipeline.write(1));
        assertEquals(List.of("select", "return", "inactive"), events);
    }

    @Test
    void lastCallbackReturningDuringOwnerNotificationCannotTearDownEarly() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Void> returned = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IpcOutboundHandler<Integer> sender =
                new IpcOutboundHandler<Integer>() {
                    @Override
                    public Class<Integer> outboundType() {
                        return Integer.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, Integer value) {
                        entered.countDown();
                        resume.join();
                        events.add("return");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        events.add("inactive");
                    }
                };
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                OutputStream.nullOutputStream(),
                                SETTINGS,
                                cause -> {
                                    events.add("owner");
                                    resume.complete(null);
                                    returned.orTimeout(5, TimeUnit.SECONDS).join();
                                    events.add("notified");
                                })) {
            channel.start(pipeline -> pipeline.addLast(sender));
            Future<?> write =
                    caller.submit(
                            () -> {
                                try {
                                    channel.write(1);
                                    return null;
                                } finally {
                                    returned.complete(null);
                                }
                            });
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.close();
            write.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("owner", "return", "notified", "inactive"), events);
        } finally {
            resume.complete(null);
            caller.shutdownNow();
        }
    }

    private enum ClosePoint {
        TYPE_SELECTION,
        IN_READ,
        FROM_READ
    }

    @ParameterizedTest
    @EnumSource(ClosePoint.class)
    void closeStopsReadAdmissionAndDefersHandlerCleanup(ClosePoint point) throws Exception {
        CountDownLatch paused = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CompletableFuture<Throwable> inactive = new CompletableFuture<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        IOException stop = new IOException("closed from reader");
        IpcInboundHandler<InboundFrame> handler =
                new IpcInboundHandler<InboundFrame>() {
                    private void pause() {
                        paused.countDown();
                        // transport.stop() interrupts the reader. Keep the ordering deterministic
                        // even when the endpoint is doing work that ignores interruption.
                        resume.join();
                    }

                    @Override
                    public Class<InboundFrame> inboundType() {
                        if (point == ClosePoint.TYPE_SELECTION) {
                            pause();
                        }
                        return InboundFrame.class;
                    }

                    @Override
                    public void channelRead(IpcChannelHandlerContext ctx, InboundFrame frame)
                            throws Exception {
                        events.add("read");
                        if (point == ClosePoint.FROM_READ) {
                            ctx.close(stop);
                        } else if (point == ClosePoint.IN_READ) {
                            pause();
                        }
                        ctx.fireChannelRead(frame);
                        events.add("return");
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        events.add("inactive");
                        inactive.complete(cause);
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                new PipedOutputStream(input),
                                SETTINGS,
                                cause -> events.add("owner"))) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(handler).addLast((ctx, frame) -> events.add("late")));
            channel.write(new OutboundFrame(1, NORMAL, out -> {}));
            if (point != ClosePoint.FROM_READ) {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                channel.close();
                assertTrue(events.contains("owner"));
                assertFalse(inactive.isDone());
                resume.complete(null);
            }
            Throwable cause = inactive.get(5, TimeUnit.SECONDS);
            if (point == ClosePoint.FROM_READ) {
                assertSame(stop, cause);
            }
            assertEquals(
                    point == ClosePoint.TYPE_SELECTION
                            ? List.of("owner", "inactive")
                            : List.of("read", "owner", "return", "inactive"),
                    events);
        } finally {
            resume.complete(null);
        }
    }

    @Test
    void lastConcurrentWriteReleasesHandlersEvenWhenItFails() throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(2);
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch first = new CountDownLatch(1);
        CountDownLatch last = new CountDownLatch(1);
        AtomicInteger releases = new AtomicInteger();
        IOException failure = new IOException("write failed");
        IpcOutboundHandler<CountDownLatch> handler =
                new IpcOutboundHandler<CountDownLatch>() {
                    @Override
                    public Class<CountDownLatch> outboundType() {
                        return CountDownLatch.class;
                    }

                    @Override
                    public void write(IpcChannelHandlerContext ctx, CountDownLatch gate)
                            throws Exception {
                        entered.countDown();
                        assertTrue(gate.await(5, TimeUnit.SECONDS));
                        if (gate == last) {
                            throw failure;
                        }
                    }

                    @Override
                    public void channelInactive(IpcChannelHandlerContext ctx, Throwable cause) {
                        releases.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input, OutputStream.nullOutputStream(), SETTINGS, cause -> {})) {
            channel.start(pipeline -> pipeline.addLast(handler));
            Future<Void> success =
                    writers.submit(
                            () -> {
                                channel.write(first);
                                return null;
                            });
            Future<IOException> failed =
                    writers.submit(
                            () -> assertThrows(IOException.class, () -> channel.write(last)));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            channel.close();
            first.countDown();
            success.get(5, TimeUnit.SECONDS);
            assertEquals(0, releases.get());
            last.countDown();
            assertSame(failure, failed.get(5, TimeUnit.SECONDS));
            channel.close();
            assertEquals(1, releases.get());
        } finally {
            writers.shutdownNow();
        }
    }

    @Test
    void blockedDecoderDoesNotDelayPhysicalClose() throws Exception {
        CountDownLatch reading = new CountDownLatch(1);
        CompletableFuture<Void> closed = new CompletableFuture<>();
        InputStream input =
                new InputStream() {
                    @Override
                    public int read() {
                        reading.countDown();
                        closed.join();
                        return -1;
                    }

                    @Override
                    public void close() {
                        closed.complete(null);
                    }
                };
        try (IpcChannel channel =
                new IpcChannel(input, OutputStream.nullOutputStream(), SETTINGS, cause -> {})) {
            channel.start(pipeline -> {});
            assertTrue(reading.await(5, TimeUnit.SECONDS));
            channel.close();
            assertTrue(closed.isDone());
        } finally {
            closed.complete(null);
        }
    }

    @Test
    void writerFailureAndExplicitClosePublishOnlyTheFirstCause() throws Exception {
        IOException failure = new IOException("broken pipe");
        BlockingQueue<Throwable> causes = new ArrayBlockingQueue<>(3);
        OutputStream output =
                new OutputStream() {
                    @Override
                    public void write(int value) throws IOException {
                        throw failure;
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel = new IpcChannel(input, output, SETTINGS, causes::add)) {
            channel.start(handlers -> {});
            channel.write(new OutboundFrame(1, NORMAL, out -> {}));
            assertSame(failure, causes.poll(5, TimeUnit.SECONDS));
            channel.close();
            assertThrows(IOException.class, () -> channel.write(1));
            assertThrows(IllegalStateException.class, () -> channel.start(handlers -> {}));
            assertTrue(causes.isEmpty());
        }
    }

    @Test
    void ownerCanUnblockAWriterBeforeClosingThePipe() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch notified = new CountDownLatch(1);
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger notices = new AtomicInteger();
        // Model Process.getOutputStream(): write holds the monitor needed by close and a
        // thread interrupt cannot release it. Only the owner can terminate the stalled peer.
        OutputStream pipe =
                new OutputStream() {
                    @Override
                    public synchronized void write(int value) throws IOException {
                        writing.countDown();
                        while (notified.getCount() > 0) {
                            try {
                                if (!notified.await(5, TimeUnit.SECONDS)) {
                                    throw new IOException("owner was not notified");
                                }
                            } catch (InterruptedException ignored) {
                                // A native pipe write remains blocked.
                            }
                        }
                        throw new IOException("peer terminated");
                    }

                    @Override
                    public synchronized void close() {
                        closes.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                pipe,
                                SETTINGS,
                                cause -> {
                                    notices.incrementAndGet();
                                    notified.countDown();
                                    assertEquals(0, closes.get());
                                })) {
            channel.start(pipeline -> {});
            channel.write(new OutboundFrame(1, NORMAL, out -> {}));
            assertTrue(writing.await(5, TimeUnit.SECONDS));
            channel.close();
            assertEquals(1, closes.get());
            assertEquals(1, notices.get());
        } finally {
            notified.countDown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inactiveSurvivesFailuresBeforeAndAfterForwarding(boolean forward) throws Exception {
        List<Throwable> events = new ArrayList<>();
        RuntimeException handlerFailure = new IllegalStateException("handler");
        RuntimeException listenerFailure = new IllegalStateException("listener");
        AtomicInteger closes = new AtomicInteger();
        ByteArrayOutputStream output =
                new ByteArrayOutputStream() {
                    @Override
                    public void close() {
                        closes.incrementAndGet();
                    }
                };
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                IpcChannel channel =
                        new IpcChannel(
                                input,
                                output,
                                SETTINGS,
                                cause -> {
                                    events.add(cause);
                                    throw listenerFailure;
                                })) {
            channel.start(
                    pipeline ->
                            pipeline.addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    if (forward) {
                                                        ctx.fireChannelInactive(cause);
                                                    }
                                                    throw handlerFailure;
                                                }
                                            })
                                    .addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    assertTrue(ctx.isInactive());
                                                    assertThrows(
                                                            IOException.class,
                                                            () -> ctx.write("late"));
                                                    events.add(cause);
                                                    // Deliberately do not forward.
                                                }
                                            })
                                    .addLast(
                                            new IpcChannelHandler() {
                                                @Override
                                                public void channelInactive(
                                                        IpcChannelHandlerContext ctx,
                                                        Throwable cause) {
                                                    events.add(cause);
                                                }
                                            }));
            assertSame(listenerFailure, assertThrows(IllegalStateException.class, channel::close));
            channel.close();
            assertEquals(3, events.size());
            assertSame(events.get(0), events.get(1));
            assertSame(events.get(0), events.get(2));
            assertSame(handlerFailure, events.get(0).getSuppressed()[0]);
            assertEquals(1, closes.get());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 15, 16, 17, 32, 63, 64})
    void transferredBytesReachThePipeWithoutAStagingCopy(int size) throws Exception {
        byte[] bytes = new byte[size];
        for (int i = 0; i < size; i++) {
            bytes[i] = (byte) i;
        }
        IpcPayload payload = IpcPayload.takeOwnership(bytes);
        AtomicInteger directBytes = new AtomicInteger();
        BlockingQueue<InboundFrame> received = new ArrayBlockingQueue<>(2);
        try (PipedInputStream input = new PipedInputStream()) {
            PipedOutputStream output =
                    new PipedOutputStream(input) {
                        @Override
                        public void write(byte[] array, int offset, int length) throws IOException {
                            if (array == bytes) {
                                assertEquals(directBytes.getAndAdd(length), offset);
                            }
                            super.write(array, offset, length);
                        }
                    };
            try (IpcChannel channel = new IpcChannel(input, output, SETTINGS, cause -> {})) {
                channel.start(pipeline -> pipeline.addLast((ctx, frame) -> received.add(frame)));
                channel.write(new OutboundFrame(1, NORMAL, payload));
                channel.write(new OutboundFrame(2, NORMAL, out -> {}));
                InboundFrame first = received.poll(5, TimeUnit.SECONDS);
                assertEquals(size, directBytes.get());
                assertArrayEquals(bytes, first.payload.readAllBytes());
                assertEquals(2L, received.poll(5, TimeUnit.SECONDS).header.id);
                IpcPayload retained = first.bufferedPayload().orElseThrow();
                assertEquals(size, retained.length());
                assertEquals(Math.max(1, (size + SEGMENT - 1) / SEGMENT), retained.segmentCount());
                assertTrue(retained.segment(0).isReadOnly());
                if (size > 0) {
                    assertThrows(
                            ReadOnlyBufferException.class, () -> retained.segment(0).put((byte) 1));
                    retained.segment(0).get();
                    assertEquals(0, retained.segment(0).position());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void forwardsRetainedSegmentsAcrossDifferentWireBoundaries(boolean replacePrefix)
            throws Exception {
        byte[] expected = new byte[61];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        BlockingQueue<InboundFrame> received = new ArrayBlockingQueue<>(1);
        IpcSettings source = IpcSettings.builder().segmentBytes(11).build();
        IpcPayload retained;
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(input, new PipedOutputStream(input), source, cause -> {})) {
            channel.start(pipeline -> pipeline.addLast((ctx, frame) -> received.add(frame)));
            channel.write(new OutboundFrame(1, NORMAL, out -> out.write(expected)));
            InboundFrame frame = received.poll(5, TimeUnit.SECONDS);
            assertEquals(0, frame.payload.read());
            frame.payload.close();
            retained = frame.bufferedPayload().orElseThrow();
        }
        assertEquals(6, retained.segmentCount());
        IpcPayload forwarded = retained;
        if (replacePrefix) {
            // The prefix, body and wire segments all end at different positions.
            byte[] prefix = {7, 8, 9};
            System.arraycopy(prefix, 0, expected, 0, prefix.length);
            forwarded =
                    IpcPayload.compose(
                            IpcPayload.takeOwnership(prefix),
                            retained.slice(prefix.length, retained.length() - prefix.length));
            assertEquals(0, retained.segment(0).get());
        }
        try (PipedInputStream input = new PipedInputStream();
                IpcChannel channel =
                        new IpcChannel(
                                input, new PipedOutputStream(input), SETTINGS, cause -> {})) {
            channel.start(pipeline -> pipeline.addLast((ctx, frame) -> received.add(frame)));
            channel.write(new OutboundFrame(2, NORMAL, forwarded));
            assertArrayEquals(expected, received.poll(5, TimeUnit.SECONDS).payload.readAllBytes());
        }
    }

    @Test
    void segmentOwnershipSnapshotsReferencesAndChecksTheLogicalLength() throws IOException {
        List<byte[]> segments =
                new ArrayList<>(
                        List.of(
                                new byte[0],
                                new byte[] {1, 2},
                                new byte[] {3},
                                new byte[0],
                                new byte[] {4, 5, 6}));
        IpcPayload payload = IpcPayload.takeOwnership(segments);
        segments.clear();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        payload.writeTo(output, 1, 4);
        assertArrayEquals(new byte[] {2, 3, 4, 5}, output.toByteArray());
        assertEquals(3, payload.segmentCount());
        IpcPayload prefixed = IpcPayload.compose(IpcPayload.takeOwnership(new byte[] {0}), payload);
        output.reset();
        prefixed.writeTo(output, 0, prefixed.length());
        assertArrayEquals(new byte[] {0, 1, 2, 3, 4, 5, 6}, output.toByteArray());
        assertThrows(IndexOutOfBoundsException.class, () -> payload.writeTo(output, 5, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> payload.slice(5, 2));
        assertThrows(IndexOutOfBoundsException.class, () -> payload.slice(-1, 1));
        assertThrows(IndexOutOfBoundsException.class, () -> payload.slice(1, Integer.MAX_VALUE));
        assertThrows(IllegalArgumentException.class, () -> IpcPayload.takeOwnership(List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> InboundFrame.buffered(new IpcFrameHeader(1, NORMAL, 4), payload));
    }

    @Test
    void everyRangeOfACompositeHasTheSameStreamSegmentsAndWireBytes() throws IOException {
        byte[] expected = new byte[43];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) i;
        }
        IpcPayload pages =
                IpcPayload.takeOwnership(
                        List.of(
                                Arrays.copyOfRange(expected, 0, 12),
                                Arrays.copyOfRange(expected, 12, 24),
                                Arrays.copyOfRange(expected, 24, 29)));
        IpcPayload tail =
                IpcPayload.takeOwnership(
                        List.of(
                                Arrays.copyOfRange(expected, 29, 31),
                                Arrays.copyOfRange(expected, 31, 43)));
        IpcPayload payload =
                IpcPayload.compose(
                        IpcPayload.compose(pages.slice(0, 5), pages.slice(5, 24)),
                        IpcPayload.takeOwnership(new byte[0]),
                        tail);
        assertSame(payload, payload.slice(0, payload.length()));
        for (int from = 0; from <= expected.length; from++) {
            for (int to = from; to <= expected.length; to++) {
                byte[] range = Arrays.copyOfRange(expected, from, to);
                IpcPayload slice = payload.slice(from, range.length);
                List<byte[]> arrays = new ArrayList<>();
                slice.writeTo(captureArrays(arrays));
                assertEquals(
                        arrays.stream().mapToLong(bytes -> bytes.length).sum(),
                        slice.retainedBytes());
                ByteArrayOutputStream wire = new ByteArrayOutputStream();
                payload.writeTo(wire, from, range.length);
                assertArrayEquals(range, wire.toByteArray());
                InboundFrame frame =
                        InboundFrame.buffered(new IpcFrameHeader(1, NORMAL, range.length), slice);
                assertArrayEquals(range, frame.payload.readAllBytes());
                ByteBuffer views = ByteBuffer.allocate(range.length);
                for (int i = 0; i < slice.segmentCount(); i++) {
                    ByteBuffer view = slice.segment(i);
                    assertTrue(view.isReadOnly());
                    // clear() must never expose bytes on either side of a shared slice.
                    views.put(view.clear());
                }
                assertEquals(range.length, views.position());
                assertArrayEquals(range, views.array());
            }
        }
    }

    @Test
    void aSingleArraySliceUsesTheOriginalExtentForNestedRetention() throws IOException {
        byte[] bytes = new byte[1024];
        bytes[512] = 42;
        IpcPayload source = IpcPayload.takeOwnership(bytes);
        IpcPayload half = source.slice(512, 512);
        IpcPayload smaller = half.slice(0, 511);
        assertEquals(1024, half.retainedBytes());
        assertEquals(511, smaller.retainedBytes());
        assertEquals(1535, IpcPayload.compose(half, smaller).retainedBytes());
        assertEquals(42, half.segment(0).get());
        assertThrows(IndexOutOfBoundsException.class, () -> source.segment(1));
        assertEquals(42, source.slice(512, 1).segment(0).get());
        List<byte[]> writes = new ArrayList<>();
        IpcPayload.compose(half, smaller).writeTo(captureArrays(writes));
        assertSame(bytes, writes.get(0));
        assertEquals(511, writes.get(1).length);
        assertEquals(42, writes.get(1)[0]);
    }

    @Test
    void nestedSlicesDetachTinyEdgesButShareLargeRangesAndCompleteSegments() throws IOException {
        byte[] large = new byte[1024 * 1024];
        byte[] middle = new byte[37];
        byte[] tail = new byte[63];
        IpcPayload original = IpcPayload.takeOwnership(List.of(large, middle, tail));
        int half = large.length / 2;
        IpcPayload shared = original.slice(half, original.length() - half);
        IpcPayload tiny = shared.slice(half - 1, 1 + middle.length + 1);
        assertEquals(original.length(), shared.retainedBytes());
        assertEquals(tiny.length(), tiny.retainedBytes());
        assertEquals(2L * tiny.length(), IpcPayload.compose(tiny, tiny).retainedBytes());
        List<byte[]> writes = new ArrayList<>();
        OutputStream transport = captureArrays(writes);
        shared.writeTo(transport, 0, half);
        assertSame(large, writes.get(0));
        IpcPayload.compose(tiny, tiny).writeTo(transport);
        assertEquals(7, writes.size());
        assertEquals(1, writes.get(1).length);
        assertSame(middle, writes.get(2));
        assertEquals(1, writes.get(3).length);
        assertSame(writes.get(1), writes.get(4));
        assertSame(writes.get(3), writes.get(6));
    }

    /** Observe backing array identity and size without waiting for garbage collection. */
    private static OutputStream captureArrays(List<byte[]> writes) {
        return new ByteArrayOutputStream() {
            @Override
            public void write(byte[] bytes, int offset, int count) {
                writes.add(bytes);
            }
        };
    }

    private static void assertBudgetRejected(Reason expected, Executable submission) {
        // Existing callers can still catch the JDK type without knowing about IPC-specific reasons.
        RejectedExecutionException failure =
                assertThrows(RejectedExecutionException.class, submission);
        assertEquals(expected, assertInstanceOf(IpcBudgetException.class, failure).getReason());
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

    @Test
    void compositionRejectsOverflowAndHandlesEmptyParts() throws IOException {
        IpcPayload empty = IpcPayload.takeOwnership(List.of(new byte[0], new byte[0]));
        assertEquals(0, IpcPayload.compose(empty, empty.slice(0, 0)).length());
        assertEquals(0, IpcPayload.compose().length());
        assertEquals(0, empty.segment(0).remaining());
        empty.writeTo(OutputStream.nullOutputStream(), 0, 0);
        IpcPayload part = IpcPayload.takeOwnership(new byte[1024 * 1024]);
        assertSame(part, IpcPayload.compose(empty, part, empty));
        IpcPayload[] repeated = new IpcPayload[2048];
        Arrays.fill(repeated, part);
        assertThrows(ArithmeticException.class, () -> IpcPayload.compose(repeated));
        assertThrows(
                ArithmeticException.class,
                () -> IpcPayload.takeOwnership(Collections.nCopies(2048, new byte[1024 * 1024])));
    }
}
