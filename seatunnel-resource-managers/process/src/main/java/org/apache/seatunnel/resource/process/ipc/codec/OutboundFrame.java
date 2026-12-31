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

package org.apache.seatunnel.resource.process.ipc.codec;

import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcFrameHeader;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.protocol.TrafficClass;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/** Reserve bytes before growing the buffer. A reply returns them as soon as it is flushed. */
public final class OutboundFrame extends OutputStream {
    private final IpcSettings settings;
    private final int limit;
    private final long id;
    private final IpcMessage type;
    private final TrafficClass traffic;
    private final IntPredicate acquire;
    private final Semaphore budget;
    // One encoder owns the frame until it is handed to the writer. Only large frames need a list.
    private byte[] buffer = new byte[32];
    private List<byte[]> fullSegments;
    private int position;
    private int charged;

    OutboundFrame(
            long id,
            IpcMessage type,
            TrafficClass traffic,
            IntPredicate acquire,
            Semaphore budget,
            IpcSettings settings) {
        this.settings = settings;
        this.limit = settings.frameLimit(traffic);
        this.id = id;
        this.type = type;
        this.traffic = traffic;
        this.acquire = acquire;
        this.budget = budget;
    }

    /** Requests and replies use the same priority even though their wire codes differ. */
    public boolean isRenewal() {
        return traffic == TrafficClass.LEASE;
    }

    public boolean isSmallReply() {
        return type.isReply() && fullSegments == null;
    }

    /** Write a standalone frame with no other messages between its segments. */
    public void writeFrameTo(DataOutputStream output) throws IOException {
        writeFrameTo(output, () -> null);
    }

    /**
     * Write directly from the encoded buffer. At most one renewal or small reply passes between two
     * segments. Even a continuous stream of replies cannot starve the payload.
     */
    public void writeFrameTo(DataOutputStream output, Supplier<OutboundFrame> interleaved)
            throws IOException {
        new IpcFrameHeader(id, type, size(), settings.maxMessageBytes()).writeTo(output);
        if (fullSegments != null) {
            for (byte[] segment : fullSegments) {
                output.write(segment);
                writeBoundary(output, interleaved.get());
            }
        }
        output.write(buffer, 0, position);
    }

    /** The inserted frame fits in one segment and never introduces another boundary. */
    private static void writeBoundary(DataOutputStream output, OutboundFrame next)
            throws IOException {
        if (next == null) {
            output.writeByte(IpcFrameHeader.CONTINUE_PAYLOAD);
            return;
        }
        try {
            output.writeByte(IpcFrameHeader.INTERLEAVED_FRAME);
            next.writeFrameTo(output);
            output.flush();
        } finally {
            next.written();
        }
    }

    /**
     * Releases reply bytes after a write or enqueue failure. Requests remain charged until their
     * completion callback runs.
     */
    public void written() {
        if (type.isReply()) {
            discard();
        }
    }

    /** Returns the bytes already charged when serialization or reply delivery ends. */
    void discard() {
        budget.release(charged);
    }

    int size() {
        return charged;
    }

    @Override
    public void write(int value) {
        reserve(1);
        ensureSpace(1);
        buffer[position++] = (byte) value;
    }

    @Override
    public void write(byte[] bytes, int offset, int length) {
        Objects.checkFromIndexSize(offset, length, bytes.length);
        reserve(length);
        while (length > 0) {
            ensureSpace(length);
            int chunk = Math.min(length, buffer.length - position);
            System.arraycopy(bytes, offset, buffer, position, chunk);
            offset += chunk;
            position += chunk;
            length -= chunk;
        }
    }

    /**
     * Grow only the first segment. Seal full wire segments instead of copying the entire
     * checkpoint.
     */
    private void ensureSpace(int additional) {
        int segmentSize = settings.segmentBytes();
        if (position == segmentSize) {
            if (fullSegments == null) {
                fullSegments = new ArrayList<>();
            }
            fullSegments.add(buffer);
            buffer = new byte[segmentSize];
            position = 0;
        } else if (buffer.length < segmentSize && additional > buffer.length - position) {
            int capacity =
                    Math.min(segmentSize, Math.max(buffer.length * 2, position + additional));
            buffer = Arrays.copyOf(buffer, capacity);
        }
    }

    private void reserve(int additional) {
        if (additional > limit - charged) {
            throw new IllegalStateException("Job IPC outbound byte limit exceeded");
        }
        // Reserve before allocating any segments, including concurrent encoders.
        if (!acquire.test(additional)) {
            throw new RejectedExecutionException("Job IPC outbound byte budget saturated");
        }
        charged += additional;
    }
}
