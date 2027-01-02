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
import org.apache.seatunnel.engine.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.protocol.IpcPayload;
import org.apache.seatunnel.engine.ipc.protocol.OutboundFrame;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * A payload built on the submitting thread and drained by the sole stream writer. Only the current
 * segment can grow. Earlier segments are sent directly without a second full-size copy.
 */
public final class EncodedFrame {
    private final IpcFrameHeader header;
    private final Buffer buffer;
    private final IpcPayload transferred;
    private final boolean priority;
    private final IpcFramingProfile profile;
    private final IpcBudget.Reservation reservation;

    EncodedFrame(
            OutboundFrame message,
            boolean priority,
            int limit,
            IpcFramingProfile profile,
            IpcBudget.Reservation reservation)
            throws IOException {
        this.priority = priority;
        this.profile = profile;
        this.reservation = reservation;
        if (message.payload instanceof IpcPayload) {
            transferred = (IpcPayload) message.payload;
            if (transferred.length() > limit) {
                throw new IOException("IPC payload too large");
            }
            // The queue holds the backing arrays until flush, but the peer sees only the slice.
            reservation.grow(transferred.retainedBytes());
            buffer = null;
            header = new IpcFrameHeader(message.id, message.type, transferred.length());
            return;
        }
        transferred = null;
        buffer = new Buffer(limit, profile.segmentBytes, reservation);
        try {
            message.payload.writeTo(buffer);
        } finally {
            buffer.sealed = true;
        }
        header = new IpcFrameHeader(message.id, message.type, buffer.length);
    }

    /** @return whether this frame fits in one segment and may pass an ordinary transfer */
    public boolean isPriority() {
        return priority;
    }

    /** The writer emits the first dequeued frame's profile once, regardless of traffic class. */
    public void writeProfileTo(DataOutputStream output) throws IOException {
        profile.writeTo(output);
    }

    /**
     * Writes at most one priority frame between consecutive segments. There is no marker after the
     * last segment, even when the payload length is an exact multiple of the segment size.
     *
     * @param output stream owned exclusively by the writer
     * @param pollPriority removes one pending priority frame or returns null
     * @throws IOException if a partial write leaves the stream unusable
     */
    public void writeTo(DataOutputStream output, Supplier<EncodedFrame> pollPriority)
            throws IOException {
        int segmentBytes = profile.segmentBytes;
        header.writeTo(output);
        int offset = 0;
        while (header.length - offset > segmentBytes) {
            writeSegment(output, offset, segmentBytes);
            offset += segmentBytes;
            EncodedFrame next = pollPriority.get();
            if (next == null) {
                output.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
            } else {
                try {
                    output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
                    next.header.writeTo(output);
                    next.writeSegment(output, 0, next.header.length);
                    output.flush();
                } finally {
                    next.release();
                }
            }
        }
        writeSegment(output, offset, header.length - offset);
    }

    private void writeSegment(DataOutputStream output, int offset, int length) throws IOException {
        if (transferred != null) {
            transferred.writeTo(output, offset, length);
        } else if (offset + length == header.length) {
            output.write(buffer.tail, 0, length);
        } else {
            output.write(buffer.full.get(offset / profile.segmentBytes));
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
