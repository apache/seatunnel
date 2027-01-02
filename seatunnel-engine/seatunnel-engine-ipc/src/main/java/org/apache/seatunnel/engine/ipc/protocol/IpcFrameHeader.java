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

/**
 * Fixed 18-byte STIP v1 header in network byte order. The type and ID are opaque to the channel.
 * The payload length excludes the header, boundary markers and any interleaved frames.
 */
public final class IpcFrameHeader {
    private static final int MAGIC = 0x53544950; // STIP
    /** Wire version shared by the connection prefix and every frame header. */
    static final int VERSION = 1;

    private static final int TYPE_OFFSET = Integer.BYTES + Byte.BYTES;
    private static final int HEADER_BYTES = TYPE_OFFSET + Byte.BYTES + Long.BYTES + Integer.BYTES;

    // Each channel has one reader and one writer. Only those threads touch the wire, including
    // interleaved headers. Reuse their fixed-size buffers without staging any payload bytes.
    private static final ThreadLocal<ByteBuffer> HEADER =
            ThreadLocal.withInitial(() -> ByteBuffer.allocate(HEADER_BYTES));

    /** Another segment of the current frame follows immediately. */
    public static final int CONTINUE_PAYLOAD = 0;
    /** A complete single-segment frame follows this marker. */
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
        ByteBuffer bytes = HEADER.get();
        bytes.clear();
        bytes.putInt(MAGIC).put((byte) VERSION).put((byte) type).putLong(id).putInt(length);
        output.write(bytes.array());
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
        // A peer using a different protocol may never send 18 bytes. Reject an invalid prefix
        // as soon as it is available, then read the remaining fields together.
        ByteBuffer bytes = HEADER.get();
        input.readFully(bytes.array(), 0, Integer.BYTES);
        if (bytes.getInt(0) != MAGIC) {
            throw new IOException("Invalid IPC magic");
        }
        int version = input.readUnsignedByte();
        if (version != VERSION) {
            throw new IOException("Unsupported IPC version " + version);
        }
        bytes.position(TYPE_OFFSET);
        input.readFully(bytes.array(), TYPE_OFFSET, bytes.remaining());
        int type = Byte.toUnsignedInt(bytes.get());
        long id = bytes.getLong();
        int length = bytes.getInt();
        if (id <= 0 || length < 0 || length > maxMessageBytes) {
            throw new IOException("Invalid IPC frame ID " + id + " or length " + length);
        }
        return new IpcFrameHeader(id, type, length);
    }
}
