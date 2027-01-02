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

package org.apache.seatunnel.engine.ipc.codec;

import org.apache.seatunnel.engine.ipc.flow.IpcBudget;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * One admitted frame. The encoder fixes its traffic class and reserves its storage. Only the writer
 * decides when to emit the connection prefix, interleave another frame or flush the stream.
 * Schedulers may inspect the metadata but never write the frame or release its reservation.
 *
 * @param <K> type of the local scheduling key
 */
public final class EncodedFrame<K> {
    private final K orderingKey;
    private final IpcFrameHeader header;
    private final Buffer buffer;
    private final IpcPayload transferred;
    private final TrafficClass trafficClass;
    private final IpcBudget.Reservation reservation;

    private EncodedFrame(
            K orderingKey,
            IpcFrameHeader header,
            TrafficClass trafficClass,
            IpcBudget.Reservation reservation,
            Buffer buffer,
            IpcPayload transferred) {
        this.orderingKey = orderingKey;
        this.header = header;
        this.trafficClass = trafficClass;
        this.reservation = reservation;
        this.buffer = buffer;
        this.transferred = transferred;
    }

    /**
     * Retain the validated bytes without calling the application serializer or allocating pages.
     */
    static <K> EncodedFrame<K> transfer(
            OutboundFrame<K> message,
            TrafficClass trafficClass,
            IpcPayload payload,
            IpcBudget.Reservation reservation) {
        IpcFrameHeader header = new IpcFrameHeader(message.id, message.type, payload.length());
        return new EncodedFrame<>(
                message.orderingKey, header, trafficClass, reservation, null, payload);
    }

    /** Build pages on the submitting thread, then prevent writes through a retained stream. */
    static <K> EncodedFrame<K> encode(
            OutboundFrame<K> message,
            TrafficClass trafficClass,
            int limit,
            int segmentBytes,
            IpcBudget.Reservation reservation)
            throws IOException {
        Buffer buffer = new Buffer(limit, segmentBytes, reservation);
        try {
            message.payload.writeTo(buffer);
        } finally {
            buffer.sealed = true;
        }
        IpcFrameHeader header = new IpcFrameHeader(message.id, message.type, buffer.length);
        return new EncodedFrame<>(
                message.orderingKey, header, trafficClass, reservation, buffer, null);
    }

    /** @return the immutable wire metadata, including the encoded payload length */
    public IpcFrameHeader header() {
        return header;
    }

    /** @return the sender's local key, or null if no key was supplied */
    public K orderingKey() {
        return orderingKey;
    }

    /** @return whether this frame fits in one segment and may pass an ordinary transfer */
    public boolean isPriority() {
        return trafficClass == TrafficClass.PRIORITY;
    }

    /** The stream writer chooses what to send between two consecutive payload segments. */
    @FunctionalInterface
    public interface SegmentBoundary<K> {
        void write(EncodedFrame<K> current) throws IOException;
    }

    /**
     * Write one header and yield only between segments, never after the final payload byte.
     *
     * @param output stream owned by the connection writer
     * @param segmentBytes wire segment size shared with the encoder
     * @param boundary writes a continuation marker or one interleaved priority frame
     */
    public void writeSegments(
            DataOutputStream output, int segmentBytes, SegmentBoundary<K> boundary)
            throws IOException {
        // Buffered pages must match the wire width. A transferred payload can be split on
        // demand, but an interleaved frame may never introduce a nested segment boundary.
        if (segmentBytes <= 0
                || (buffer != null && buffer.segmentBytes != segmentBytes)
                || (isPriority() && header.length > segmentBytes)) {
            throw new IllegalArgumentException("Invalid IPC segment size for encoded frame");
        }
        header.writeTo(output);
        int offset = 0;
        while (header.length - offset > segmentBytes) {
            writeSegment(output, offset, segmentBytes);
            offset += segmentBytes;
            boundary.write(this);
        }
        writeSegment(output, offset, header.length - offset);
    }

    private void writeSegment(DataOutputStream output, int offset, int length) throws IOException {
        if (transferred != null) {
            transferred.writeTo(output, offset, length);
        } else if (offset + length == header.length) {
            output.write(buffer.tail, 0, length);
        } else {
            output.write(buffer.full.get(offset / buffer.segmentBytes));
        }
    }

    /** Releases the reservation after the writer flushes or discards this frame. */
    public void release() {
        reservation.close();
    }

    private static final class Buffer extends OutputStream {
        private static final byte[] EMPTY = new byte[0];
        private final int limit;
        private final int segmentBytes;
        private final IpcBudget.Reservation reservation;
        private List<byte[]> full;
        private byte[] tail = EMPTY;
        private int position;
        private int length;
        private boolean sealed;

        Buffer(int limit, int segmentBytes, IpcBudget.Reservation reservation) {
            this.limit = limit;
            this.segmentBytes = segmentBytes;
            this.reservation = reservation;
        }

        @Override
        public void write(int value) throws IOException {
            checkLength(1);
            ensureSpace(1);
            tail[position++] = (byte) value;
            length++;
        }

        @Override
        public void write(byte[] bytes, int offset, int count) throws IOException {
            Objects.checkFromIndexSize(offset, count, bytes.length);
            checkLength(count);
            while (count > 0) {
                ensureSpace(count);
                int chunk = Math.min(count, tail.length - position);
                System.arraycopy(bytes, offset, tail, position, chunk);
                offset += chunk;
                position += chunk;
                length += chunk;
                count -= chunk;
            }
        }

        private void checkLength(int additional) throws IOException {
            if (sealed || additional > limit - length) {
                throw new IOException(
                        sealed ? "IPC frame already encoded" : "IPC payload too large");
            }
        }

        private void ensureSpace(int count) {
            if (position == segmentBytes) {
                if (full == null) {
                    full = new ArrayList<>();
                }
                full.add(tail);
                tail = EMPTY;
                position = 0;
            }
            if (tail.length < segmentBytes && count > tail.length - position) {
                // Cap the last allocation at the remaining frame limit, even for a short tail.
                int max = Math.min(segmentBytes, limit - length + position);
                int capacity =
                        (int)
                                Math.min(
                                        max,
                                        Math.max(
                                                position + count, Math.max(32L, 2L * tail.length)));
                reservation.grow(capacity - tail.length);
                tail = Arrays.copyOf(tail, capacity);
            }
        }
    }
}
