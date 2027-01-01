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

import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/**
 * A message ready for synchronous encoding. Supplying a writer lets the channel apply its byte
 * limit as bytes are produced, before a serializer allocates an entire temporary byte array. Pass
 * {@link IpcPayload#takeOwnership(byte[])} as the payload to queue existing immutable bytes
 * directly. Other writers keep their original synchronous copy semantics.
 */
public final class OutboundFrame {
    /** Identifier chosen by the caller, preserved unchanged on the receiving side. */
    public final long id;
    /** Application-defined type used to look up the configured traffic class. */
    public final int type;
    /** Writes only the payload. The channel owns framing and stream lifetime. */
    public final PayloadWriter payload;

    /**
     * Describes a single frame without touching the transport.
     *
     * @param id positive identifier
     * @param type application-defined unsigned byte
     * @param payload encoder invoked on the submitting thread
     */
    public OutboundFrame(long id, int type, PayloadWriter payload) {
        if (id <= 0 || type < 0 || type > 255) {
            throw new IllegalArgumentException("Expected a positive ID and an unsigned type byte");
        }
        this.id = id;
        this.type = type;
        this.payload = Objects.requireNonNull(payload, "payload");
    }

    /** An application codec can wrap the supplied stream with its preferred serializer. */
    @FunctionalInterface
    public interface PayloadWriter {
        /**
         * Writes the complete payload before returning. Do not retain the stream.
         *
         * @param output channel-owned buffer with a hard size limit
         * @throws IOException if encoding fails
         */
        void writeTo(OutputStream output) throws IOException;
    }
}
