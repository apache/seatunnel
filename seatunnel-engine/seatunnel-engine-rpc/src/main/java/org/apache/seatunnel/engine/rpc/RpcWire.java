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

package org.apache.seatunnel.engine.rpc;

import org.apache.seatunnel.engine.cluster.exception.ClusterException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Binary frame helpers shared by every message of the engine RPC protocol.
 *
 * <p>The frame carries a magic number and a format version so a peer that speaks another version
 * fails with an explicit message instead of misreading fields. Strings and byte arrays are
 * length-prefixed and may be absent ({@code -1}).
 */
final class RpcWire {

    static final int MAGIC_ENVELOPE = 0x53545231;
    static final int MAGIC_REPLY = 0x53545232;
    static final int MAGIC_HANDSHAKE_REQUEST = 0x53544831;
    static final int MAGIC_HANDSHAKE_RESPONSE = 0x53544832;

    private RpcWire() {}

    static void writeHeader(DataOutputStream out, int magic) throws IOException {
        out.writeInt(magic);
        out.writeByte(RpcProtocol.FORMAT_VERSION);
    }

    static void readHeader(DataInputStream in, int expectedMagic) throws IOException {
        int magic = in.readInt();
        if (magic != expectedMagic) {
            throw new ClusterException(
                    "Not a SeaTunnel engine RPC frame: expected magic 0x"
                            + Integer.toHexString(expectedMagic)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != RpcProtocol.FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported engine RPC frame version "
                            + version
                            + "; this node speaks version "
                            + RpcProtocol.FORMAT_VERSION);
        }
    }

    static void writeString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        return new String(readExactly(in, length), StandardCharsets.UTF_8);
    }

    static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(value.length);
        out.write(value);
    }

    static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        return readExactly(in, length);
    }

    static byte[] toBytes(MessageWriter writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(128);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode an engine RPC frame", e);
        }
        return buffer.toByteArray();
    }

    static <T> T fromBytes(byte[] data, MessageReader<T> reader) {
        if (data == null) {
            throw new ClusterException("Engine RPC frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed engine RPC frame", e);
        }
    }

    private static byte[] readExactly(DataInputStream in, int length) throws IOException {
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    @FunctionalInterface
    interface MessageWriter {
        void write(DataOutputStream out) throws IOException;
    }

    @FunctionalInterface
    interface MessageReader<T> {
        T read(DataInputStream in) throws IOException;
    }
}
