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
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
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
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.PRIORITY;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SEGMENT;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.writerPipeline;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcProtocolTest {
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
            sender.write(new OutboundFrame<>(1, NORMAL, IpcPayload.takeOwnership(payload)));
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
                sender.write(new OutboundFrame<>(2, NORMAL, out -> out.write(42)));
                assertArrayEquals(payload, delivered.poll(5, TimeUnit.SECONDS));
                assertArrayEquals(new byte[] {42}, delivered.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void onePrefixPrecedesTheFirstDequeuedFrameEvenWhenPriorityOvertakesData() throws Exception {
        IpcFramingProfile profile = new IpcFramingProfile(SETTINGS);
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input);
                PipedInputStream pipe = new PipedInputStream();
                DataInputStream wire = new DataInputStream(pipe)) {
            IpcTransport transport = new IpcTransport(input, new PipedOutputStream(pipe), profile);
            IpcChannelPipeline pipeline =
                    writerPipeline(transport, profile, disconnected::complete);
            try {
                // Queue both before activation so scheduling, not a race, determines wire order.
                pipeline.write(new OutboundFrame<>(1, NORMAL, out -> out.write(42)));
                pipeline.write(
                        new OutboundFrame<>(2, PRIORITY, IpcPayload.takeOwnership(new byte[] {7})));
                assertEquals(0, wire.available());
                pipeline.fireChannelActive();
                profile.verify(wire);
                assertEquals(2, IpcFrameHeader.readFrom(wire, SEGMENT).id);
                assertEquals(7, wire.readUnsignedByte());
                assertEquals(1, IpcFrameHeader.readFrom(wire, SEGMENT).id);
                assertEquals(42, wire.readUnsignedByte());
                assertFalse(disconnected.isDone());
            } finally {
                transport.close(new IOException("test complete"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inconsistentLocalSegmentSizesFailBeforeTheFrameHeader(boolean priority) throws Exception {
        // A custom pipeline can accidentally pair a wide encoder with a narrower transport.
        // Reject incompatible buffer pages and priority payloads that would need two segments.
        IpcFramingProfile profile =
                new IpcFramingProfile(
                        IpcSettings.builder()
                                .segmentBytes(SEGMENT / 2)
                                .priorityTypes(type -> type == PRIORITY)
                                .build());
        CompletableFuture<Throwable> disconnected = new CompletableFuture<>();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (PipedInputStream input = new PipedInputStream();
                PipedOutputStream peer = new PipedOutputStream(input)) {
            IpcTransport transport = new IpcTransport(input, bytes, profile);
            IpcChannelPipeline pipeline =
                    writerPipeline(transport, profile, disconnected::complete);
            try {
                byte[] page = new byte[SEGMENT];
                pipeline.write(
                        priority
                                ? new OutboundFrame<>(1, PRIORITY, IpcPayload.takeOwnership(page))
                                : new OutboundFrame<>(1, NORMAL, out -> out.write(page)));
                pipeline.fireChannelActive();
                assertInstanceOf(
                        IllegalArgumentException.class, disconnected.get(5, TimeUnit.SECONDS));
                DataInputStream wire =
                        new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
                profile.verify(wire);
                assertEquals(-1, wire.read());
            } finally {
                transport.close(new IOException("test complete"));
            }
        }
    }

    @Test
    void decoderUsesTheSameClassificationForEveryUnsignedTypeAsTheEncoder() {
        IpcSettings settings = IpcSettings.builder().priorityTypes(type -> type % 3 == 0).build();
        IpcFramingProfile profile = new IpcFramingProfile(settings);
        for (int type = 0; type < 256; type++) {
            assertEquals(
                    settings.trafficClass(type) == TrafficClass.PRIORITY, profile.isPriority(type));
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
}
