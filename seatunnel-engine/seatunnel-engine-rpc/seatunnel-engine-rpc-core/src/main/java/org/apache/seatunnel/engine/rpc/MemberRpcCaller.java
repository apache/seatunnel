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
    private static final ThreadLocal<MemberRpcCaller> CURRENT = new ThreadLocal<>();

    private final MemberEndpoint source;
    private final String fingerprint;

    private MemberRpcCaller(MemberEndpoint source, String fingerprint) {
        this.source = source;
        this.fingerprint = fingerprint;
    }

    /**
     * Dispatches a frame from a cluster connection whose sending member address was authenticated
     * by the carrier.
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
        return new MemberRpcCaller(Objects.requireNonNull(source, "source"), null)
                .dispatch(handler, frame);
    }

    /**
     * Dispatches a frame under the leaf certificate identity established by mutual TLS.
     *
     * @param fingerprint SHA-256 of the authenticated TLS peer certificate as lowercase hex
     * @param handler engine dispatcher
     * @param frame engine request
     * @return dispatcher result
     * @throws Exception if validation or dispatch fails
     */
    public static CompletionStage<byte[]> fromCertificate(
            String fingerprint, MemberRpcTransport.Handler handler, byte[] frame) throws Exception {
        return new MemberRpcCaller(null, Objects.requireNonNull(fingerprint, "fingerprint"))
                .dispatch(handler, frame);
    }

    private CompletionStage<byte[]> dispatch(MemberRpcTransport.Handler handler, byte[] frame)
            throws Exception {
        MemberRpcCaller previous = CURRENT.get();
        CURRENT.set(this);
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
     * on behalf of an external client. A TLS issuer can also issue certificates to other services,
     * so authorization checks the leaf identity published by a member.
     *
     * @param cluster current membership and its published transport identities
     * @throws SecurityException if the caller cannot be identified as one active member
     */
    public static void requireMember(ZetaClusterBackend cluster) {
        MemberRpcCaller caller = CURRENT.get();
        if (caller != null) {
            if (caller.source != null) {
                if (cluster.containsMember(caller.source.getHost(), caller.source.getPort())) {
                    return;
                }
            } else if (caller.hasRegisteredCertificate(cluster)) {
                return;
            }
        }
        throw new SecurityException("Member RPC caller is not a current cluster member");
    }

    /**
     * Requires the sender of a coordinator-only command to be the currently elected member.
     * Election changes invalidate the previous coordinator's authority for subsequent requests.
     *
     * @param cluster current membership, election and advertised transport identities
     * @throws SecurityException if the authenticated caller does not match the elected member
     */
    public static void requireCoordinator(ZetaClusterBackend cluster) {
        MemberEndpoint coordinator = cluster.coordinatorEndpoint();
        if (coordinator == null) {
            throw cluster.coordinatorUnavailable("No coordinator elected for member RPC");
        }
        require(coordinator, cluster.rpcCertificateFingerprint(coordinator));
    }

    private boolean hasRegisteredCertificate(ZetaClusterBackend cluster) {
        boolean matched = false;
        for (MemberEndpoint member : cluster.memberEndpoints()) {
            String registered;
            try {
                registered = cluster.rpcCertificateFingerprint(member);
            } catch (IllegalStateException unavailable) {
                // The member may have left or its identity may be ambiguous in the current view.
                continue;
            }
            if (fingerprint.equals(registered)) {
                if (matched) {
                    return false;
                }
                matched = true;
            }
        }
        return matched;
    }

    /**
     * Requires the request to originate from the specified active member. For TLS transports the
     * caller must obtain a fingerprint unique to that member in the current membership view.
     *
     * @param expected current authorized member endpoint
     * @param uniqueCertificateFingerprint member's unique advertised TLS leaf fingerprint, or null
     *     when the member has no distinct certificate in the current view
     * @throws SecurityException if the source cannot be authenticated as the authorized member
     */
    public static void require(MemberEndpoint expected, String uniqueCertificateFingerprint) {
        MemberRpcCaller caller = CURRENT.get();
        if (expected != null
                && caller != null
                && (expected.equals(caller.source)
                        || (caller.fingerprint != null
                                && caller.fingerprint.equals(uniqueCertificateFingerprint)))) {
            return;
        }
        throw new SecurityException("Member RPC caller is not the authorized member");
    }
}
