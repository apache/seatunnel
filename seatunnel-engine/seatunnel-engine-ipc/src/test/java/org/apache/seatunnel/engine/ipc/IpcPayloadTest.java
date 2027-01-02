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

import org.apache.seatunnel.engine.ipc.protocol.InboundFrame;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.seatunnel.engine.ipc.IpcTestSupport.NORMAL;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SEGMENT;
import static org.apache.seatunnel.engine.ipc.IpcTestSupport.SETTINGS;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(15)
class IpcPayloadTest {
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
                channel.write(new OutboundFrame<>(1, NORMAL, payload));
                channel.write(new OutboundFrame<>(2, NORMAL, out -> {}));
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
            channel.write(new OutboundFrame<>(1, NORMAL, out -> out.write(expected)));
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
            channel.write(new OutboundFrame<>(2, NORMAL, forwarded));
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

    @ParameterizedTest
    @CsvSource({"5,2,2", "5,3,5", "6,3,6", "7,3,3", "7,4,7"})
    void sliceCopiesOnlyWhenLessThanHalfTheArrayIsUsed(int capacity, int size, int retained)
            throws IOException {
        byte[] source = new byte[capacity];
        for (int i = 0; i < capacity; i++) {
            source[i] = (byte) i;
        }
        IpcPayload payload = IpcPayload.takeOwnership(source);
        IpcPayload composite = IpcPayload.compose(IpcPayload.takeOwnership(new byte[2]), payload);
        for (IpcPayload slice : List.of(payload.slice(1, size), composite.slice(3, size))) {
            assertEquals(retained, slice.retainedBytes());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            slice.writeTo(bytes);
            assertArrayEquals(Arrays.copyOfRange(source, 1, size + 1), bytes.toByteArray());
        }
    }

    @Test
    void shortMiddlePageAndEmptyTailKeepLogicalOffsets() throws IOException {
        byte[] a = {0, 1, 2};
        byte[] b = {3};
        byte[] c = {4, 5};
        for (IpcPayload payload :
                List.of(
                        IpcPayload.takeOwnership(List.of(a, b, c)),
                        IpcPayload.takeOwnership(List.of(a, b, c, new byte[0])),
                        IpcPayload.takeOwnership(List.of(a, new byte[0], b, c)))) {
            assertEquals(3, payload.segmentCount());
            assertEquals(6, payload.retainedBytes());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            payload.slice(2, 3).writeTo(bytes);
            assertArrayEquals(new byte[] {2, 3, 4}, bytes.toByteArray());
        }
    }
}
