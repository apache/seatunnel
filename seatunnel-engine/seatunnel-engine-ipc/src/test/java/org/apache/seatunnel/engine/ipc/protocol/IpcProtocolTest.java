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

package org.apache.seatunnel.engine.ipc.protocol;

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.ipc.IpcChannel;
import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.base.AbstractIpcChannelTest;
import org.apache.seatunnel.engine.ipc.channel.IpcFrameHandler;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.transport.DefaultIpcWriteScheduler;

import org.junit.jupiter.api.Test;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IpcProtocolTest extends AbstractIpcChannelTest {
    @ParameterizedTest
    @CsvSource({"64, 64, -1", "64, 128, -1", "128, 64, -1", "64, 64, 0", "64, 64, 255"})
    void verifyFramingBeforeDeliveringAnyPayload(int sendKiB, int receiveKiB, int extraPriority)
            throws Exception {
        // A 64 KiB sender inserts a zero marker inside the 96 KiB payload. An unchecked 128 KiB
        // reader would silently deliver that marker as data and leave one byte on the wire.
        byte[] payload = new byte[96 * 1024];
        Arrays.fill(payload, (byte) 65);
        IpcFramingProfile senderProfile =
                IpcFramingProfile.builder().segmentBytes(sendKiB * 1024).build();
        IpcFramingProfile receiverProfile =
                IpcFramingProfile.builder()
                        .segmentBytes(receiveKiB * 1024)
                        .priorityTypes(type -> type == extraPriority)
                        .build();
        IpcSettings senderSettings = IpcSettings.builder().framingProfile(senderProfile).build();
        IpcSettings receiverSettings =
                IpcSettings.builder()
                        .framingProfile(receiverProfile)
                        .maxMessageBytes(256 * 1024)
                        .maxPending(1)
                        .build();
        BlockingQueue<byte[]> delivered = new ArrayBlockingQueue<>(2);
        CompletableFuture<Throwable> closed = new CompletableFuture<>();
        // No reverse traffic. The sender must be able to transmit without a handshake reply.
        OutputStream sink = OutputStream.nullOutputStream();
        try (PipedInputStream wire = new PipedInputStream();
                PipedOutputStream output = new PipedOutputStream(wire);
                IpcChannel sender =
                        new IpcChannel(idleInput(), output, senderSettings, cause -> {});
                IpcChannel receiver =
                        new IpcChannel(wire, sink, receiverSettings, closed::complete)) {
            receiver.start(onFrame((ctx, frame) -> delivered.add(frame.payload.readAllBytes())));
            sender.start(pipeline -> {});
            sender.write(normalFrame(1, IpcPayload.takeOwnership(payload)));
            if (sendKiB != receiveKiB || extraPriority >= 0) {
                String mismatch =
                        extraPriority >= 0 ? "priority types mismatch" : "segment size mismatch";
                IOException failure = assertInstanceOf(IOException.class, await(closed));
                assertTrue(failure.getMessage().contains(mismatch));
                assertTrue(delivered.isEmpty());
            } else {
                // Local limits may differ. The next header follows directly without a second
                // profile.
                sender.write(normalFrame(2, out -> out.write(42)));
                assertArrayEquals(payload, delivered.poll(5, TimeUnit.SECONDS));
                assertArrayEquals(new byte[] {42}, delivered.poll(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void eachConnectionMustVerifyItsOwnPrefixEvenWhenSettingsAreShared() throws IOException {
        List<Long> delivered = new ArrayList<>();
        IpcFrameHandler handler = (ctx, frame) -> delivered.add(frame.header.id);
        assertInstanceOf(EOFException.class, read(wire(0, new byte[0]), type -> null, handler));

        // A second connection must reject a bare frame even after the first verified its prefix.
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        new IpcFrameHeader(2, NORMAL, 0).writeTo(new DataOutputStream(bytes));
        ByteArrayInputStream bare = new ByteArrayInputStream(bytes.toByteArray());
        Throwable failure = read(bare, type -> null, handler);
        assertInstanceOf(IOException.class, failure);
        assertFalse(failure instanceof EOFException);
        assertEquals(List.of(1L), delivered);
    }

    @Test
    void onePrefixPrecedesTheFirstDequeuedFrameEvenWhenPriorityOvertakesData() throws Exception {
        try (PipedInputStream pipe = new PipedInputStream();
                DataInputStream wire = new DataInputStream(pipe);
                WriterFixture writer = new WriterFixture(new PipedOutputStream(pipe))) {
            // Queue both before activation so scheduling, not a race, determines wire order.
            writer.pipeline.write(normalFrame(1, out -> out.write(42)));
            writer.pipeline.write(priorityFrame(2, IpcPayload.takeOwnership(new byte[] {7})));
            assertEquals(0, wire.available());
            writer.pipeline.fireChannelActive();
            writer.profile.verify(wire);
            assertEquals(2, IpcFrameHeader.readFrom(wire, SEGMENT).id);
            assertEquals(7, wire.readUnsignedByte());
            assertEquals(1, IpcFrameHeader.readFrom(wire, SEGMENT).id);
            assertEquals(42, wire.readUnsignedByte());
            assertFalse(writer.disconnected.isDone());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void inconsistentLocalSegmentSizesFailBeforeTheFrameHeader(boolean priority) throws Exception {
        // A custom pipeline can accidentally pair a wide encoder with a narrower transport.
        // Reject incompatible buffer pages and priority payloads that would need two segments.
        IpcFramingProfile profile = priorityProfileBuilder().segmentBytes(SEGMENT / 2).build();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (WriterFixture writer =
                new WriterFixture(bytes, profile, Object.class, new DefaultIpcWriteScheduler())) {
            byte[] page = new byte[SEGMENT];
            if (priority) {
                writer.pipeline.write(priorityFrame(1, IpcPayload.takeOwnership(page)));
            } else {
                writer.pipeline.write(normalFrame(1, out -> out.write(page)));
            }
            writer.pipeline.fireChannelActive();
            assertInstanceOf(IllegalArgumentException.class, await(writer.disconnected));
            DataInputStream wire =
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
            writer.profile.verify(wire);
            assertEquals(-1, wire.read());
        }
    }

    @Test
    void standaloneDecoderRequiresRoomForOneSegment() {
        IpcSettings.Builder builder =
                IpcSettings.builder().framingProfile(SETTINGS.framingProfile());
        assertThrows(
                IllegalArgumentException.class, () -> builder.maxMessageBytes(SEGMENT - 1).build());
        IpcSettings settings = builder.maxMessageBytes(SEGMENT).build();
        assertDoesNotThrow(() -> new IpcFrameDecoder(settings));
    }

    @Test
    void profileBuilderRejectsInvalidLimitsAndMissingClassifier() {
        assertThrows(
                IllegalArgumentException.class,
                () -> IpcFramingProfile.builder().segmentBytes(0).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> IpcFramingProfile.builder().maxInterleavedFrames(0).build());
        assertThrows(
                NullPointerException.class, () -> IpcFramingProfile.builder().priorityTypes(null));
    }

    @Test
    void settingsAndProfileClassifyEveryUnsignedType() {
        IntPredicate selected = type -> type % 3 == 0;
        IpcFramingProfile profile = IpcFramingProfile.builder().priorityTypes(selected).build();
        IpcSettings settings = IpcSettings.builder().framingProfile(profile).build();
        for (int type = 0; type < 256; type++) {
            boolean priority = selected.test(type);
            assertEquals(priority, profile.isPriority(type));
            if (priority) {
                assertEquals(TrafficClass.PRIORITY, settings.trafficClass(type));
            } else {
                assertEquals(TrafficClass.NORMAL, settings.trafficClass(type));
            }
        }
    }

    @Test
    void defaultSettingsAndExplicitDefaultProfileUseTheSameV1Prefix() throws IOException {
        IpcSettings defaults = IpcSettings.builder().build();
        IpcFramingProfile profile = IpcFramingProfile.builder().build();
        IpcSettings explicit = IpcSettings.builder().framingProfile(profile).maxPending(1).build();
        byte[] expected =
                ByteBuffer.allocate(44).putInt(0x53544601).putInt(65536).putInt(1).array();
        for (IpcSettings settings : List.of(defaults, explicit)) {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            settings.framingProfile().writeTo(new DataOutputStream(bytes));
            assertArrayEquals(expected, bytes.toByteArray());
        }
    }

    @Test
    void versionOneProfileHasStableBitOrderAndRejectsInvalidPrefixes() throws IOException {
        IpcFramingProfile profile =
                IpcFramingProfile.builder()
                        .priorityTypes(type -> type == 0 || type == 17 || type == 255)
                        .build();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        profile.writeTo(new DataOutputStream(bytes));
        byte[] expected =
                ByteBuffer.allocate(44).putInt(0x53544601).putInt(65536).putInt(1).array();
        expected[12] = 1;
        expected[14] = 2;
        expected[43] = (byte) 128;
        assertArrayEquals(expected, bytes.toByteArray());
        DataInputStream truncated =
                new DataInputStream(new ByteArrayInputStream(expected, 0, expected.length - 1));
        assertThrows(EOFException.class, () -> profile.verify(truncated));
        // Reject a bare STIP header or an unsupported STF version after the first four bytes.
        for (int marker : new int[] {0x53544950, 0x53544600, 0x53544602}) {
            byte[] prefix = ByteBuffer.allocate(4).putInt(marker).array();
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(prefix));
            IOException failure = assertThrows(IOException.class, () -> profile.verify(input));
            assertFalse(failure instanceof EOFException);
        }
    }

    @Test
    void differingInterleavingLimitsFailBeforeReadingTheBitmap() throws IOException {
        IpcFramingProfile sender = IpcFramingProfile.builder().maxInterleavedFrames(2).build();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        sender.writeTo(new DataOutputStream(bytes));
        DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        IpcFramingProfile receiver = IpcFramingProfile.builder().build();
        assertThrows(IOException.class, () -> receiver.verify(input));
        assertEquals(32, input.available());
    }

    @Test
    void excessInsertionFailsBeforeReadingItsHeader() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream output = new DataOutputStream(bytes);
        output.write(new byte[SEGMENT]);
        output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
        new IpcFrameHeader(2, NORMAL, 0).writeTo(output);
        output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
        new IpcFrameHeader(3, PRIORITY, 0).writeTo(output);
        ByteArrayInputStream input = wire(SEGMENT + 1, bytes.toByteArray());
        List<Long> delivered = new ArrayList<>();
        Throwable failure =
                read(input, ignored -> null, (ctx, frame) -> delivered.add(frame.header.id));
        assertInstanceOf(IOException.class, failure);
        assertEquals(List.of(2L), delivered);
        assertEquals(18, input.available());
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
        OVERSIZED_PRIORITY,
        INVALID_MARKER,
        OVERSIZED_INTERLEAVED_NORMAL,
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
        SETTINGS.framingProfile().writeTo(wire);
        int headerOffset = bytes.size();
        int type = fault == Fault.OVERSIZED_PRIORITY ? PRIORITY : NORMAL;
        new IpcFrameHeader(1, type, fault == Fault.OVERSIZED ? 65 : 17).writeTo(wire);
        wire.write(new byte[SEGMENT]);
        if (fault == Fault.INVALID_MARKER) {
            wire.writeByte(99);
        } else if (fault == Fault.OVERSIZED_INTERLEAVED_NORMAL || fault == Fault.NESTED_SEGMENTS) {
            wire.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
            // Neither traffic class may introduce another segment boundary.
            int insertedType = PRIORITY;
            if (fault == Fault.OVERSIZED_INTERLEAVED_NORMAL) {
                insertedType = NORMAL;
            }
            new IpcFrameHeader(2, insertedType, SEGMENT + 1).writeTo(wire);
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
        ByteArrayInputStream input = new ByteArrayInputStream(encoded);
        Throwable cause =
                read(input, ignored -> null, (ctx, frame) -> deliveries.incrementAndGet());
        assertInstanceOf(IOException.class, cause);
        // Invalid headers must fail at validation, before reading the missing payload byte.
        assertEquals(fault == Fault.TRUNCATED, cause instanceof EOFException);
        assertEquals(0, deliveries.get());
    }
}
