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
 * The peer's answer to {@link HandshakeRequest}.
 *
 * <p>It reports the receiver's own protocol version, feature level, cluster id, role, current
 * coordinator generation and coordinator address, so the caller can decide whether the pairing is
 * usable and where to send coordinator calls next.
 */
@Experimental
public final class HandshakeResponse {

    private final RpcStatus status;
    private final String message;
    private final String clusterId;
    private final int protocolVersion;
    private final int featureLevel;
    private final NodeRole role;
    private final long generation;
    private final String coordinatorAddress;

    public HandshakeResponse(
            RpcStatus status,
            String message,
            String clusterId,
            int protocolVersion,
            int featureLevel,
            NodeRole role,
            long generation,
            String coordinatorAddress) {
        this.status = Objects.requireNonNull(status, "status");
        this.message = message;
        this.clusterId = clusterId;
        this.protocolVersion = protocolVersion;
        this.featureLevel = featureLevel;
        this.role = role;
        this.generation = generation;
        this.coordinatorAddress = coordinatorAddress;
    }

    public static HandshakeResponse accepted(
            String clusterId,
            int protocolVersion,
            int featureLevel,
            NodeRole role,
            long generation,
            String coordinatorAddress) {
        return new HandshakeResponse(
                RpcStatus.OK,
                null,
                clusterId,
                protocolVersion,
                featureLevel,
                role,
                generation,
                coordinatorAddress);
    }

    public static HandshakeResponse rejected(RpcStatus status, String message) {
        return new HandshakeResponse(status, message, null, -1, -1, null, 0, null);
    }

    public RpcStatus getStatus() {
        return status;
    }

    public String getMessage() {
        return message;
    }

    public String getClusterId() {
        return clusterId;
    }

    public int getProtocolVersion() {
        return protocolVersion;
    }

    public int getFeatureLevel() {
        return featureLevel;
    }

    public NodeRole getRole() {
        return role;
    }

    public long getGeneration() {
        return generation;
    }

    public String getCoordinatorAddress() {
        return coordinatorAddress;
    }

    public boolean isAccepted() {
        return status == RpcStatus.OK;
    }

    byte[] encode() {
        return RpcWire.toBytes(
                out -> {
                    RpcWire.writeHeader(out, RpcWire.MAGIC_HANDSHAKE_RESPONSE);
                    out.writeInt(status.id());
                    RpcWire.writeString(out, message);
                    RpcWire.writeString(out, clusterId);
                    out.writeInt(protocolVersion);
                    out.writeInt(featureLevel);
                    RpcWire.writeString(out, role == null ? null : role.name());
                    out.writeLong(generation);
                    RpcWire.writeString(out, coordinatorAddress);
                });
    }

    static HandshakeResponse decode(byte[] data) {
        return RpcWire.fromBytes(
                data,
                in -> {
                    RpcWire.readHeader(in, RpcWire.MAGIC_HANDSHAKE_RESPONSE);
                    RpcStatus status = RpcStatus.fromId(in.readInt());
                    String message = RpcWire.readString(in);
                    String clusterId = RpcWire.readString(in);
                    int protocolVersion = in.readInt();
                    int featureLevel = in.readInt();
                    String roleName = RpcWire.readString(in);
                    long generation = in.readLong();
                    String coordinatorAddress = RpcWire.readString(in);
                    return new HandshakeResponse(
                            status,
                            message,
                            clusterId,
                            protocolVersion,
                            featureLevel,
                            roleName == null ? null : NodeRole.valueOf(roleName),
                            generation,
                            coordinatorAddress);
                });
    }

    @Override
    public String toString() {
        return "handshakeResponse("
                + status
                + (message == null ? "" : ", " + message)
                + ", protocol="
                + protocolVersion
                + ", feature="
                + featureLevel
                + ", role="
                + role
                + ", generation="
                + generation
                + ", coordinator="
                + coordinatorAddress
                + ")";
    }
}
