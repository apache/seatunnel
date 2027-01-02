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

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.IntPredicate;

/**
 * Immutable V1 framing rules. Both peers must agree on the segment size, interleaving limit and
 * priority types. Channels can share a profile while each decoder verifies its own connection.
 *
 * <p>A 44-byte prefix precedes the first frame in each direction. The marker, segment size and
 * insertion limit are big-endian integers followed by a 32-byte priority bitmap. Type t occupies
 * bit (t % 8) of byte (t / 8), least significant bit first. Queue and message limits remain local.
 *
 * <p>Version 1 ends every non-final segment with zero or more complete single-segment frames, each
 * introduced by {@link IpcFrameHeader#INTERLEAVED_FRAME}, then exactly one {@link
 * IpcFrameHeader#CONTINUE_PAYLOAD}. A final segment has no marker.
 *
 * <p>The STF marker includes the same version byte as the STIP frame header. A missing prefix or
 * unsupported version fails on the first four bytes. Neither endpoint waits for a reply before
 * sending, so a unidirectional channel also works.
 */
public final class IpcFramingProfile {
    private static final int MARKER = 0x53544600 | IpcFrameHeader.VERSION; // STF + version
    private static final int TYPE_COUNT = 256;
    private static final int TYPE_BYTES = TYPE_COUNT / Byte.SIZE;

    /** The same 256 bits classify local frames and identify priority types to the peer. */
    private final byte[] priorityBitmap = new byte[TYPE_BYTES];

    /** Payload bytes between insertion points and the maximum size of each inserted frame. */
    public final int segmentBytes;

    /** Maximum frames to insert at each boundary before resuming the current payload. */
    public final int maxInterleavedFrames;

    /**
     * Starts with 64 KiB segments, at most one frame between consecutive segments and no priority
     * types.
     *
     * @return a new builder independent of previously built profiles
     */
    public static Builder builder() {
        return new Builder();
    }

    private IpcFramingProfile(Builder builder) {
        segmentBytes = builder.segmentBytes;
        maxInterleavedFrames = builder.maxInterleavedFrames;
        if (segmentBytes <= 0 || maxInterleavedFrames <= 0) {
            throw new IllegalArgumentException(
                    "Expected positive segmentBytes and maxInterleavedFrames");
        }
        IntPredicate priorityTypes = builder.priorityTypes;
        for (int type = 0; type < TYPE_COUNT; type++) {
            if (priorityTypes.test(type)) {
                int byteIndex = type / Byte.SIZE;
                int bitMask = 1 << (type % Byte.SIZE);
                priorityBitmap[byteIndex] |= bitMask;
            }
        }
    }

    /** @return whether the profile designates at least one wire type as priority */
    public boolean hasPriorityTypes() {
        for (byte types : priorityBitmap) {
            if (types != 0) {
                return true;
            }
        }
        return false;
    }

    /** Test an unsigned frame type against the exact bitmap verified on this connection. */
    public boolean isPriority(int type) {
        Objects.checkIndex(type, TYPE_COUNT);
        int byteIndex = type / Byte.SIZE;
        int bitMask = 1 << (type % Byte.SIZE);
        return (priorityBitmap[byteIndex] & bitMask) != 0;
    }

    /** Write the complete prefix in one operation on the channel writer. */
    public void writeTo(DataOutput output) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(3 * Integer.BYTES + TYPE_BYTES);
        bytes.putInt(MARKER).putInt(segmentBytes).putInt(maxInterleavedFrames).put(priorityBitmap);
        output.write(bytes.array());
    }

    /**
     * Reject a different framing profile before interpreting even a single frame header. A
     * continuation marker can be a valid payload byte, so checking after decoding is too late.
     */
    public void verify(DataInput input) throws IOException {
        if (input.readInt() != MARKER) {
            throw new IOException("Missing or unsupported IPC framing profile");
        }
        int peerSegmentBytes = input.readInt();
        if (peerSegmentBytes != segmentBytes) {
            throw new IOException(
                    "IPC segment size mismatch: local="
                            + segmentBytes
                            + ", peer="
                            + peerSegmentBytes);
        }
        int peerLimit = input.readInt();
        if (peerLimit != maxInterleavedFrames) {
            throw new IOException(
                    "IPC interleaving limit mismatch: local="
                            + maxInterleavedFrames
                            + ", peer="
                            + peerLimit);
        }
        byte[] peerTypes = new byte[TYPE_BYTES];
        input.readFully(peerTypes);
        if (!Arrays.equals(priorityBitmap, peerTypes)) {
            throw new IOException("IPC priority types mismatch");
        }
    }

    /** Collects the framing rules that both peers must agree on before exchanging frames. */
    public static final class Builder {
        private int segmentBytes = 64 * 1024;
        private int maxInterleavedFrames = 1;
        private IntPredicate priorityTypes = type -> false;

        private Builder() {}

        /**
         * Sets the size of a non-final segment (default 64 KiB). Priority payloads and any frame
         * inserted between segments must fit in one segment.
         *
         * @param segmentBytes payload bytes per segment
         * @return this builder
         */
        public Builder segmentBytes(int segmentBytes) {
            this.segmentBytes = segmentBytes;
            return this;
        }

        /**
         * Bounds the number of frames a scheduler may insert between consecutive segments. Once the
         * limit is reached, the writer resumes the interrupted payload.
         *
         * @param maxInterleavedFrames positive insertion limit (default one)
         * @return this builder
         */
        public Builder maxInterleavedFrames(int maxInterleavedFrames) {
            this.maxInterleavedFrames = maxInterleavedFrames;
            return this;
        }

        /**
         * Selects the types the default scheduler may insert between segments. All types are normal
         * by default. Peers compare the full bitmap, including unused types.
         *
         * @param priorityTypes predicate over unsigned wire types from 0 through 255
         * @return this builder
         * @throws NullPointerException if the classifier is null
         */
        public Builder priorityTypes(IntPredicate priorityTypes) {
            this.priorityTypes = Objects.requireNonNull(priorityTypes, "priorityTypes");
            return this;
        }

        /**
         * Evaluates the classifier once per wire type. The profile retains only the resulting
         * bitmap, so later changes to the builder or predicate cannot affect existing channels.
         *
         * @return an immutable snapshot of the V1 framing rules
         * @throws IllegalArgumentException if either framing limit is nonpositive
         */
        public IpcFramingProfile build() {
            return new IpcFramingProfile(this);
        }
    }
}
