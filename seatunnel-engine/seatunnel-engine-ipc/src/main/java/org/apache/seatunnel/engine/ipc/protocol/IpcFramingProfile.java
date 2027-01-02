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

import org.apache.seatunnel.engine.ipc.IpcSettings;
import org.apache.seatunnel.engine.ipc.flow.TrafficClass;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/**
 * Fixed prefix sent once per direction, immediately before the first frame. The marker and segment
 * size are big-endian integers followed by 32 bytes. Type t occupies bit (t % 8) of byte (t / 8),
 * with the least significant bit first. Queue and message limits remain local.
 *
 * <p>The marker differs from the STIP frame magic so a peer using the old header-only stream fails
 * on the first four bytes. Both endpoints must upgrade together. Neither waits for a reply before
 * sending, so a unidirectional channel also works.
 */
public final class IpcFramingProfile {
    private static final int MARKER = 0x53544601; // STF, version 1
    private static final int TYPE_BYTES = 256 / Byte.SIZE;

    /** Number of payload bytes between possible priority insertions. */
    public final int segmentBytes;

    private final byte[] priorityTypes = new byte[TYPE_BYTES];

    /** Snapshot the encoder's unsigned type classifications for the wire and the decoder. */
    public IpcFramingProfile(IpcSettings settings) {
        segmentBytes = settings.segmentBytes;
        for (int type = 0; type < 256; type++) {
            if (settings.trafficClass(type) == TrafficClass.PRIORITY) {
                priorityTypes[type / Byte.SIZE] |= 1 << (type % Byte.SIZE);
            }
        }
    }

    /** Test an unsigned frame type against the exact bitmap verified on this connection. */
    public boolean isPriority(int type) {
        Objects.checkIndex(type, TYPE_BYTES * Byte.SIZE);
        return (priorityTypes[type / Byte.SIZE] & (1 << (type % Byte.SIZE))) != 0;
    }

    /** Write the complete prefix in one operation on the channel writer. */
    public void writeTo(DataOutput output) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(2 * Integer.BYTES + TYPE_BYTES);
        bytes.putInt(MARKER).putInt(segmentBytes).put(priorityTypes);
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
        byte[] peerTypes = new byte[TYPE_BYTES];
        input.readFully(peerTypes);
        if (!Arrays.equals(priorityTypes, peerTypes)) {
            throw new IOException("IPC priority types mismatch");
        }
    }
}
