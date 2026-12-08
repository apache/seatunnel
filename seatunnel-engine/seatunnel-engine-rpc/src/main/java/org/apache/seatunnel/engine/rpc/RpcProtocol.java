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

/**
 * Constants of the engine RPC wire protocol.
 *
 * <p>gRPC provides framing, flow control and deadlines but no application-level version
 * negotiation, so the protocol version and feature level are part of the handshake and every
 * incompatible pairing is rejected before any engine message is dispatched.
 */
@Experimental
public final class RpcProtocol {

    /** Version of the frame format and of the service contract. */
    public static final int PROTOCOL_VERSION = 1;

    /** Version of the binary frame layout; bumped only when a frame becomes unreadable. */
    static final int FORMAT_VERSION = 1;

    /** Feature level this build can serve; a peer may be older but not newer. */
    public static final int FEATURE_LEVEL = 1;

    /** gRPC service name shared by the controller and worker endpoints. */
    public static final String SERVICE_NAME = "seatunnel.engine.rpc.v1.EngineRpcService";

    static final String CALL_PATH = SERVICE_NAME + "/Call";
    static final String HANDSHAKE_PATH = SERVICE_NAME + "/Handshake";

    /**
     * Default inbound message limit. Task deployment messages can exceed the 4 MiB gRPC default;
     * larger payloads will move to a streaming call instead of raising this without bound.
     */
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 64 * 1024 * 1024;

    private RpcProtocol() {}

    /**
     * Checks whether this node can serve a peer.
     *
     * @param peerVersion protocol version announced by the peer
     * @param peerFeatureLevel feature level announced by the peer
     * @return true when the peer speaks the same protocol version and no feature this node lacks
     */
    public static boolean isCompatible(int peerVersion, int peerFeatureLevel) {
        return peerVersion == PROTOCOL_VERSION && peerFeatureLevel <= FEATURE_LEVEL;
    }
}
