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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.cluster.ZetaClusterBackend;

import java.util.Objects;
import java.util.concurrent.CompletionStage;

/**
 * Authenticated peer identity valid during synchronous member command dispatch. The carrier
 * supplies this identity directly. A handler must authorize a privileged operation before handing
 * the work to another thread.
 */
public final class MemberRpcCaller {
    private static final ThreadLocal<MemberEndpoint> CURRENT = new ThreadLocal<>();

    private MemberRpcCaller() {}

    /**
     * Dispatches a frame from a cluster connection whose sending member address was authenticated
     * by the carrier. The endpoint must come from the authenticated connection, never from
     * caller-supplied request fields.
     *
     * @param source authenticated sending member
     * @param handler engine dispatcher
     * @param frame engine request
     * @return dispatcher result
     * @throws Exception if validation or dispatch fails
     */
    public static CompletionStage<byte[]> fromMember(
            MemberEndpoint source, MemberRpcTransport.Handler handler, byte[] frame)
            throws Exception {
        MemberEndpoint previous = CURRENT.get();
        CURRENT.set(Objects.requireNonNull(source, "source"));
        try {
            return handler.handle(frame);
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
    }

    /**
     * Requires the authenticated peer to belong to the current cluster before accepting a request
     * on behalf of an external client.
     *
     * @param cluster current cluster membership
     * @throws SecurityException if the caller cannot be identified as one active member
     */
    public static void requireMember(ZetaClusterBackend cluster) {
        MemberEndpoint caller = CURRENT.get();
        if (caller != null && cluster.containsMember(caller.getHost(), caller.getPort())) {
            return;
        }
        throw new SecurityException("Member RPC caller is not a current cluster member");
    }

    /**
     * Requires the sender of a coordinator-only command to be the currently elected member.
     * Election changes invalidate the previous coordinator's authority for subsequent requests.
     *
     * @param cluster current cluster membership and election
     * @throws SecurityException if the authenticated caller does not match the elected member
     */
    public static void requireCoordinator(ZetaClusterBackend cluster) {
        MemberEndpoint coordinator = cluster.coordinatorEndpoint();
        if (coordinator == null) {
            throw cluster.coordinatorUnavailable("No coordinator elected for member RPC");
        }
        require(coordinator);
    }

    /**
     * Requires the sending member authenticated for this call to match the authorized endpoint.
     *
     * @param expected current authorized member endpoint
     * @throws SecurityException if no sender was authenticated or its endpoint differs
     */
    public static void require(MemberEndpoint expected) {
        if (expected == null || !expected.equals(CURRENT.get())) {
            throw new SecurityException("Member RPC caller is not the authorized member");
        }
    }
}
