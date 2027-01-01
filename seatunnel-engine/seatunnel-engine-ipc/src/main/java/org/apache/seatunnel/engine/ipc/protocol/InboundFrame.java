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

import java.io.InputStream;
import java.util.Optional;

/**
 * One complete payload at the inbound end of the pipeline. The stream stops at this frame's last
 * byte. An interleaved frame has its own stream and is delivered before the enclosing frame.
 *
 * <p>Use the stream during the read callback. Asynchronous consumers can retain the immutable
 * {@link #bufferedPayload()} and must charge it to their own queue before returning to the reader.
 */
public final class InboundFrame {
    /** Metadata for this payload only. */
    public final IpcFrameHeader header;
    /** Single-pass view shared by the handlers that see this frame. */
    public final InputStream payload;

    private final IpcPayload buffer;

    /**
     * Pairs the parsed header with its bounded payload.
     *
     * @param header validated wire header
     * @param payload stream containing exactly the declared bytes
     */
    public InboundFrame(IpcFrameHeader header, InputStream payload) {
        this(header, payload, null);
    }

    private InboundFrame(IpcFrameHeader header, InputStream payload, IpcPayload buffer) {
        this.header = header;
        this.payload = payload;
        this.buffer = buffer;
    }

    /** Build a frame from complete decoder-owned segments without copying the payload. */
    public static InboundFrame buffered(IpcFrameHeader header, IpcPayload buffer) {
        if (header.length != buffer.length()) {
            throw new IllegalArgumentException("IPC payload length does not match its header");
        }
        return new InboundFrame(header, buffer.openStream(), buffer);
    }

    /**
     * Returns the full payload independently of the stream position. All frames from the built-in
     * decoder are buffered. A custom handler can also construct a stream-only frame.
     */
    public Optional<IpcPayload> bufferedPayload() {
        return Optional.ofNullable(buffer);
    }
}
