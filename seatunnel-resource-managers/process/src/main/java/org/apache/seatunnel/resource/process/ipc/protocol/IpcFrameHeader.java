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

package org.apache.seatunnel.resource.process.ipc.protocol;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * Fixed 18-byte header for the worker IPC protocol.
 *
 * <p>The transport writes the four-byte STIP magic, version byte, message code byte, eight-byte
 * request ID and four-byte payload length in network byte order. The length counts only the logical
 * payload. The payload uses the serializer shared by the worker and its own child.
 */
public final class IpcFrameHeader {
    private static final int MAGIC = 0x53544950; // STIP
    private static final int CONTIGUOUS = 1;
    private static final int SEGMENTED = 2;
    // A segmented payload carries one of these markers before every segment after the first.
    public static final int CONTINUE_PAYLOAD = 0;
    public static final int INTERLEAVED_FRAME = 1;
    public static final int SEGMENT_BYTES = 64 * 1024;
    public static final int MAX_PAYLOAD = 64 * 1024 * 1024;

    public final long requestId;
    public final IpcMessage type;
    public final int length;
    public final boolean segmented;

    public IpcFrameHeader(long requestId, IpcMessage type, int length) throws IOException {
        this(requestId, type, length, length > SEGMENT_BYTES);
    }

    private IpcFrameHeader(long requestId, IpcMessage type, int length, boolean segmented)
            throws IOException {
        if (requestId <= 0 || length < 0 || length > MAX_PAYLOAD) {
            throw new IOException(
                    "Invalid IPC header for "
                            + type
                            + ", request "
                            + requestId
                            + ", length "
                            + length);
        }
        this.requestId = requestId;
        this.type = type;
        this.length = length;
        this.segmented = segmented;
    }

    /**
     * Writes the header before the serialized arguments.
     *
     * @param output channel writer positioned at the start of a frame
     * @throws IOException if the stream cannot accept the header
     */
    public void writeTo(DataOutput output) throws IOException {
        output.writeInt(MAGIC);
        output.writeByte(segmented ? SEGMENTED : CONTIGUOUS);
        output.writeByte(type.code);
        output.writeLong(requestId);
        output.writeInt(length);
    }

    /**
     * Validates the format and size before the decoder reserves memory.
     *
     * @param input channel reader positioned at the next frame boundary
     * @return a supported header with a positive request ID
     * @throws IOException if the header is truncated, unsupported or outside the payload limit
     */
    public static IpcFrameHeader readFrom(DataInput input) throws IOException {
        if (input.readInt() != MAGIC) {
            throw new IOException("Invalid IPC magic");
        }
        int version = input.readUnsignedByte();
        if (version != CONTIGUOUS && version != SEGMENTED) {
            throw new IOException("Unsupported IPC protocol version " + version);
        }
        IpcMessage type = IpcMessage.fromCode(input.readUnsignedByte());
        long id = input.readLong();
        int length = input.readInt();
        if (version == SEGMENTED && length <= SEGMENT_BYTES) {
            throw new IOException("Invalid segmented IPC length " + length);
        }
        return new IpcFrameHeader(id, type, length, version == SEGMENTED);
    }
}
