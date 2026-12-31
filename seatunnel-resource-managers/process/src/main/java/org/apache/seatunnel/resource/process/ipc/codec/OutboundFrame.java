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

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/** Reserve bytes before growing the buffer. A reply returns them as soon as it is flushed. */
public final class OutboundFrame extends ByteArrayOutputStream {
    private final IpcSettings settings;
    private final int limit;
    private final long id;
    private final IpcMessage type;
    private final TrafficClass traffic;
    private final IntPredicate acquire;
    private final Semaphore budget;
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
        return type.isReply() && count <= settings.segmentBytes();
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
        new IpcFrameHeader(id, type, count, settings.maxMessageBytes()).writeTo(output);
        for (int offset = 0; offset < count; ) {
            if (offset != 0) {
                writeBoundary(output, interleaved.get());
            }
            int length = Math.min(count - offset, settings.segmentBytes());
            output.write(buf, offset, length);
            offset += length;
        }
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

    @Override
    public synchronized void write(int value) {
        reserve(1);
        super.write(value);
    }

    @Override
    public synchronized void write(byte[] bytes, int offset, int length) {
        reserve(length);
        super.write(bytes, offset, length);
    }

    private void reserve(int additional) {
        if (additional > limit - count) {
            throw new IllegalStateException("Job IPC outbound byte limit exceeded");
        }
        // Reserve before ByteArrayOutputStream grows, including concurrent encoders.
        if (!acquire.test(additional)) {
            throw new RejectedExecutionException("Job IPC outbound byte budget saturated");
        }
        charged += additional;
    }
}
