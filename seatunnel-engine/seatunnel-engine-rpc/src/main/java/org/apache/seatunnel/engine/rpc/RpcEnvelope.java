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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * One engine call on the wire.
 *
 * <p>It carries the cluster identity so a node that was started against another cluster is rejected
 * instead of half-serving requests, the sender's coordinator generation so the receiver can fence a
 * coordinator that lost leadership, and the method identity plus opaque payload. The payload schema
 * belongs to the method, not to the transport.
 */
@Experimental
public final class RpcEnvelope {

    private final String clusterId;
    private final long generation;
    private final String method;
    private final byte[] payload;

    /**
     * Creates an envelope.
     *
     * @param clusterId cluster the sender believes it talks to
     * @param generation coordinator generation of the sender; zero when it has none
     * @param method qualified method name
     * @param payload encoded request
     */
    public RpcEnvelope(String clusterId, long generation, String method, byte[] payload) {
        this.clusterId = requireText(clusterId, "clusterId");
        this.generation = generation;
        this.method = requireText(method, "method");
        this.payload = payload == null ? new byte[0] : payload;
    }

    public String getClusterId() {
        return clusterId;
    }

    public long getGeneration() {
        return generation;
    }

    public String getMethod() {
        return method;
    }

    public byte[] getPayload() {
        return payload;
    }

    byte[] encode() {
        return RpcWire.toBytes(
                out -> {
                    RpcWire.writeHeader(out, RpcWire.MAGIC_ENVELOPE);
                    RpcWire.writeString(out, clusterId);
                    out.writeLong(generation);
                    RpcWire.writeString(out, method);
                    RpcWire.writeBytes(out, payload);
                });
    }

    static RpcEnvelope decode(byte[] data) {
        return RpcWire.fromBytes(
                data,
                in -> {
                    RpcWire.readHeader(in, RpcWire.MAGIC_ENVELOPE);
                    String clusterId = RpcWire.readString(in);
                    long generation = in.readLong();
                    String method = RpcWire.readString(in);
                    byte[] payload = RpcWire.readBytes(in);
                    return new RpcEnvelope(clusterId, generation, method, payload);
                });
    }

    @Override
    public String toString() {
        return method + " (cluster " + clusterId + ", generation " + generation + ")";
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
