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
 * Outcome of one engine call.
 *
 * <p>A reply always names its status, so the caller can distinguish "the receiver is not the
 * coordinator, try <address>" from "the handler failed" without parsing messages. A fenced reply
 * also carries the generation the receiver considers current, so the caller reports a precise
 * stale-coordinator failure.
 */
@Experimental
public final class RpcReply {

    private final RpcStatus status;
    private final long generation;
    private final String message;
    private final String coordinatorAddress;
    private final byte[] payload;

    /**
     * Creates a reply.
     *
     * @param status outcome
     * @param generation receiver's current generation, zero when it has none
     * @param message human-readable detail, may be null
     * @param coordinatorAddress current coordinator, only for {@link RpcStatus#NOT_COORDINATOR}
     * @param payload response body, only for {@link RpcStatus#OK}
     */
    public RpcReply(
            RpcStatus status,
            long generation,
            String message,
            String coordinatorAddress,
            byte[] payload) {
        this.status = Objects.requireNonNull(status, "status");
        this.generation = generation;
        this.message = message;
        this.coordinatorAddress = coordinatorAddress;
        this.payload = payload == null ? new byte[0] : payload;
    }

    public static RpcReply ok(byte[] payload) {
        return new RpcReply(RpcStatus.OK, 0, null, null, payload);
    }

    public static RpcReply error(RpcStatus status, String message) {
        return new RpcReply(status, 0, message, null, null);
    }

    public static RpcReply error(RpcStatus status, long generation, String message) {
        return new RpcReply(status, generation, message, null, null);
    }

    public static RpcReply notCoordinator(String message, String coordinatorAddress) {
        return new RpcReply(RpcStatus.NOT_COORDINATOR, 0, message, coordinatorAddress, null);
    }

    public RpcStatus getStatus() {
        return status;
    }

    public long getGeneration() {
        return generation;
    }

    public String getMessage() {
        return message;
    }

    public String getCoordinatorAddress() {
        return coordinatorAddress;
    }

    public byte[] getPayload() {
        return payload;
    }

    byte[] encode() {
        return RpcWire.toBytes(
                out -> {
                    RpcWire.writeHeader(out, RpcWire.MAGIC_REPLY);
                    out.writeInt(status.id());
                    out.writeLong(generation);
                    RpcWire.writeString(out, message);
                    RpcWire.writeString(out, coordinatorAddress);
                    RpcWire.writeBytes(out, payload);
                });
    }

    static RpcReply decode(byte[] data) {
        return RpcWire.fromBytes(
                data,
                in -> {
                    RpcWire.readHeader(in, RpcWire.MAGIC_REPLY);
                    RpcStatus status = RpcStatus.fromId(in.readInt());
                    long generation = in.readLong();
                    String message = RpcWire.readString(in);
                    String coordinatorAddress = RpcWire.readString(in);
                    byte[] payload = RpcWire.readBytes(in);
                    return new RpcReply(status, generation, message, coordinatorAddress, payload);
                });
    }

    @Override
    public String toString() {
        return status + (message == null ? "" : ": " + message);
    }
}
