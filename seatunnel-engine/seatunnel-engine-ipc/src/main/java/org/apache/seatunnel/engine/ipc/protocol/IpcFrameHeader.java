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

/**
 * Fixed 18-byte STIP v1 header in network byte order. The type and ID are opaque to the channel.
 * The payload length excludes the header, boundary markers and any interleaved frames.
 */
public final class IpcFrameHeader {
    private static final int MAGIC = 0x53544950; // STIP
    private static final int VERSION = 1;

    /** Another segment of the current frame follows immediately. */
    public static final int CONTINUE_PAYLOAD = 0;
    /** A complete priority frame precedes the next segment. */
    public static final int INTERLEAVED_FRAME = 1;

    /** Positive identifier supplied by the sender. No correlation table is maintained here. */
    public final long id;
    /** Application-defined unsigned type byte. */
    public final int type;
    /** Number of bytes in the reassembled payload. */
    public final int length;

    /**
     * Builds a header for a fully encoded payload.
     *
     * @param id positive frame identifier
     * @param type unsigned application type
     * @param length number of payload bytes
     */
    public IpcFrameHeader(long id, int type, int length) {
        if (id <= 0 || type < 0 || type > 255 || length < 0) {
            throw new IllegalArgumentException("Invalid IPC frame header");
        }
        this.id = id;
        this.type = type;
        this.length = length;
    }

    /**
     * Writes the header before the first payload byte.
     *
     * @param output stream positioned at a frame boundary
     * @throws IOException if the header cannot be written
     */
    public void writeTo(DataOutput output) throws IOException {
        output.writeInt(MAGIC);
        output.writeByte(VERSION);
        output.writeByte(type);
        output.writeLong(id);
        output.writeInt(length);
    }

    /**
     * Validates the peer's version, identifier and size before allocating payload buffers.
     *
     * @param input stream positioned at a frame boundary
     * @param maxMessageBytes local payload limit
     * @return the decoded header
     * @throws IOException if the header is incomplete, unsupported or exceeds the limit
     */
    public static IpcFrameHeader readFrom(DataInput input, int maxMessageBytes) throws IOException {
        if (input.readInt() != MAGIC) {
            throw new IOException("Invalid IPC magic");
        }
        int version = input.readUnsignedByte();
        if (version != VERSION) {
            throw new IOException("Unsupported IPC version " + version);
        }
        int type = input.readUnsignedByte();
        long id = input.readLong();
        int length = input.readInt();
        if (id <= 0 || length < 0 || length > maxMessageBytes) {
            throw new IOException("Invalid IPC frame ID " + id + " or length " + length);
        }
        return new IpcFrameHeader(id, type, length);
    }
}
