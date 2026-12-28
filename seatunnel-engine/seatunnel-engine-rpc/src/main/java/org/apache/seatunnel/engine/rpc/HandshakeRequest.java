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
 * First call a node makes on a new channel.
 *
 * <p>It exchanges the protocol version, the feature level, the role and the worker mode, so two
 * nodes that cannot understand each other fail immediately with an actionable message instead of
 * failing later on an undecodable payload.
 */
@Experimental
public final class HandshakeRequest {

    private final String clusterId;
    private final int protocolVersion;
    private final int featureLevel;
    private final NodeRole role;
    private final String workerMode;

    /**
     * Creates a handshake request.
     *
     * @param clusterId cluster the sender was configured with
     * @param protocolVersion protocol version of the sender
     * @param featureLevel feature level of the sender
     * @param role role of the sender
     * @param workerMode worker mode of the sender, may be null for a client
     */
    public HandshakeRequest(
            String clusterId,
            int protocolVersion,
            int featureLevel,
            NodeRole role,
            String workerMode) {
        this.clusterId = Objects.requireNonNull(clusterId, "clusterId");
        this.protocolVersion = protocolVersion;
        this.featureLevel = featureLevel;
        this.role = Objects.requireNonNull(role, "role");
        this.workerMode = workerMode;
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

    public String getWorkerMode() {
        return workerMode;
    }

    byte[] encode() {
        return RpcWire.toBytes(
                out -> {
                    RpcWire.writeHeader(out, RpcWire.MAGIC_HANDSHAKE_REQUEST);
                    RpcWire.writeString(out, clusterId);
                    out.writeInt(protocolVersion);
                    out.writeInt(featureLevel);
                    RpcWire.writeString(out, role.name());
                    RpcWire.writeString(out, workerMode);
                });
    }

    static HandshakeRequest decode(byte[] data) {
        return RpcWire.fromBytes(
                data,
                in -> {
                    RpcWire.readHeader(in, RpcWire.MAGIC_HANDSHAKE_REQUEST);
                    String clusterId = RpcWire.readString(in);
                    int protocolVersion = in.readInt();
                    int featureLevel = in.readInt();
                    NodeRole role = NodeRole.valueOf(RpcWire.readString(in));
                    String workerMode = RpcWire.readString(in);
                    return new HandshakeRequest(
                            clusterId, protocolVersion, featureLevel, role, workerMode);
                });
    }

    @Override
    public String toString() {
        return "handshake(cluster="
                + clusterId
                + ", protocol="
                + protocolVersion
                + ", feature="
                + featureLevel
                + ", role="
                + role
                + ", workerMode="
                + workerMode
                + ")";
    }
}
