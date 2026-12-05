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

package org.apache.seatunnel.engine.protocol;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.ProtocolException;

/**
 * Envelope shared by member RPC services. Integers are big-endian. A four-byte service identifier,
 * a two-byte version and an unsigned two-byte operation identifier precede the service payload. All
 * transports carry these same bytes. Each receiver validates the complete request before invoking a
 * service that can change member state.
 */
public final class MemberRpcFrame {
    /**
     * Largest complete frame representable as a Java byte array. The 3.1 member payloads use a
     * signed 32-bit length, including for connector archives and task restore state. Reserve the
     * same array-header margin as the JDK's collection and stream implementations.
     */
    public static final int MAX_FRAME_BYTES = Integer.MAX_VALUE - 8;

    private static final int VERSION = 1;
    private static final int HEADER_BYTES = 8;

    private MemberRpcFrame() {}

    /** Writes a request or reply body in the field order defined by its operation. */
    @FunctionalInterface
    public interface Writer {
        /** Writes to the current frame. The caller owns the output stream. */
        void write(DataOutputStream out) throws IOException;
    }

    /**
     * Returns whether the first four bytes identify the service, even for an unsupported version.
     */
    public static boolean matches(byte[] frame, int magic) {
        return frame != null
                && frame.length >= Integer.BYTES
                && java.nio.ByteBuffer.wrap(frame).getInt() == magic;
    }

    /** Encodes one complete operation. The returned array belongs to the caller. */
    public static byte[] encode(int magic, int command, Writer body) throws IOException {
        if (command < 0 || command > 0xffff) {
            throw new IllegalArgumentException("Invalid member RPC command " + command);
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(buffer);
        out.writeInt(magic);
        out.writeShort(VERSION);
        out.writeShort(command);
        body.write(out);
        return buffer.toByteArray();
    }

    /** Validates the service and version before exposing the operation and its body. */
    public static Reader open(byte[] frame, int magic) throws IOException {
        if (!matches(frame, magic) || frame.length < HEADER_BYTES) {
            throw new ProtocolException("Invalid member RPC frame header");
        }
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(frame));
        in.readInt();
        int version = in.readUnsignedShort();
        if (version != VERSION) {
            throw new ProtocolException("Unsupported member RPC version " + version);
        }
        return new Reader(in, in.readUnsignedShort());
    }

    /** Reads the success body defined by one command after its frame header has been verified. */
    @FunctionalInterface
    public interface ReplyDecoder<T> {
        /**
         * Consumes this command's reply fields. The frame owns the stream and checks for unread
         * bytes when this method returns.
         *
         * @param input positioned at the first byte after the reply header
         * @return the decoded value, or null for a command with an empty response
         * @throws IOException if the reply is truncated or a field has an invalid representation
         */
        T read(DataInputStream input) throws IOException;
    }

    /**
     * Decodes the complete reply to one operation. A reply from another service, version or command
     * is rejected before the body decoder runs.
     *
     * @param frame complete reply bytes, retained by the caller
     * @param magic expected service identifier
     * @param command expected unsigned 16-bit command identifier
     * @param decoder reads only the fields defined by this command
     * @return the value returned by the decoder after the final byte has been consumed
     * @throws IOException if the header, command or body is invalid, including trailing data
     */
    public static <T> T readReply(byte[] frame, int magic, int command, ReplyDecoder<T> decoder)
            throws IOException {
        Reader reply = open(frame, magic);
        if (reply.command() != command) {
            throw new ProtocolException(
                    "Unexpected member reply command " + reply.command() + ", expected " + command);
        }
        T value = decoder.read(reply.input());
        reply.end();
        return value;
    }

    /** Writes a length-prefixed binary field, including an empty field. */
    public static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value.length);
        out.write(value);
    }

    /** Reads a binary field after verifying that the complete value fits in the received frame. */
    public static byte[] readBytes(DataInputStream in) throws IOException {
        return readBytes(in, in.readInt());
    }

    static byte[] readBytes(DataInputStream in, int length) throws IOException {
        if (length < 0 || length > in.available()) {
            throw new ProtocolException("Invalid member RPC field length " + length);
        }
        byte[] value = new byte[length];
        in.readFully(value);
        return value;
    }

    /** Single-use view over one validated member frame. */
    public static final class Reader {
        private final DataInputStream input;
        private final int command;

        private Reader(DataInputStream input, int command) {
            this.input = input;
            this.command = command;
        }

        /** Returns the operation identifier in this service's namespace. */
        public int command() {
            return command;
        }

        /** Returns the input positioned at the next field of this operation. */
        public DataInputStream input() {
            return input;
        }

        /** Rejects trailing data after the operation's last field. */
        public void end() throws IOException {
            if (input.available() != 0) {
                throw new ProtocolException("Trailing bytes in member RPC command " + command);
            }
        }
    }
}
