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
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/**
 * A running member's bidirectional, authenticated transport for SeaTunnel protocol frames. The
 * protocol defines commands, payloads and application failures. The caller resolves the elected
 * member and its current RPC endpoint before sending a frame.
 */
public interface MemberRpcTransport extends AutoCloseable {
    /** Largest uncompressed engine frame representable by the wire format and Java byte arrays. */
    int MAX_FRAME_BYTES = MemberRpcFrame.MAX_FRAME_BYTES;

    /**
     * Sends one frame to the advertised RPC endpoint. Completion carries the remote handler's
     * response or a transport failure, including timeout and shutdown. The transport does not retry
     * application requests because losing the reply leaves their outcome unknown.
     *
     * @param target peer's advertised RPC host and port
     * @param frame complete engine request, which the caller retains unmodified until completion
     * @return future for the complete response
     */
    CompletableFuture<byte[]> request(MemberEndpoint target, byte[] frame);

    /** @return the bound RPC port, including the OS-assigned port when bound to port zero */
    int localPort();

    /**
     * @return SHA-256 of the local TLS leaf certificate as lowercase hexadecimal, or null when the
     *     carrier authenticates members by their cluster endpoint
     */
    default String localCertificateFingerprint() {
        return null;
    }

    /** Stops accepting requests and releases this member's listening socket and client channels. */
    @Override
    void close();

    /**
     * Finds the installed transport for the selected backend. A missing or ambiguous binding fails
     * member startup before the endpoint can be advertised to its peers.
     *
     * @param identifier stable transport name
     * @return the single matching provider
     */
    static Provider load(String identifier) {
        Provider selected = null;
        for (Provider candidate :
                ServiceLoader.load(Provider.class, Provider.class.getClassLoader())) {
            if (candidate.identifier().equals(identifier)) {
                if (selected != null) {
                    throw new IllegalStateException(
                            "Duplicate member RPC transport: " + identifier);
                }
                selected = candidate;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException("No installed member RPC transport: " + identifier);
        }
        return selected;
    }

    /** Accepts complete frames from authenticated peers after transport-level size checks. */
    @FunctionalInterface
    interface Handler {
        /**
         * Dispatches a request to the local engine, which validates the protocol version and
         * arguments before touching member state.
         *
         * @param frame complete engine request
         * @return one response frame when the operation completes
         * @throws Exception if the frame cannot be accepted
         */
        CompletionStage<byte[]> handle(byte[] frame) throws Exception;
    }

    /** Creates a transport instance scoped to the lifetime of one engine member. */
    interface Provider {
        /** @return stable transport name used by member startup */
        String identifier();

        /**
         * Starts listening before returning. The member may publish the endpoint only after this
         * call succeeds.
         *
         * @param bindAddress local interface and port, with zero requesting a free port
         * @param requestTimeout time allowed for one outbound call, including connection setup
         * @param credentials configured PEM paths, which may be absent; the provider validates the
         *     credentials required by its authentication mechanism
         * @param handler local engine dispatcher
         * @return running transport owned by the caller
         * @throws IOException if identity material cannot be loaded or the listener cannot bind
         */
        MemberRpcTransport bind(
                MemberEndpoint bindAddress,
                Duration requestTimeout,
                Credentials credentials,
                Handler handler)
                throws IOException;
    }

    /**
     * Optional PEM files mounted for a member. Providers using TLS validate their required paths
     * before opening a listener. Other authenticated transports can use their own identity source.
     */
    final class Credentials {
        public final Path certificateChain;
        public final Path privateKey;
        public final Path trustBundle;

        /**
         * @param certificateChain local member's X.509 chain with its leaf first, or null if unset
         * @param privateKey PKCS#8 private key for the leaf certificate, or null if unset
         * @param trustBundle trusted X.509 issuers for member connections, or null if unset
         */
        public Credentials(Path certificateChain, Path privateKey, Path trustBundle) {
            this.certificateChain = certificateChain;
            this.privateKey = privateKey;
            this.trustBundle = trustBundle;
        }
    }
}
