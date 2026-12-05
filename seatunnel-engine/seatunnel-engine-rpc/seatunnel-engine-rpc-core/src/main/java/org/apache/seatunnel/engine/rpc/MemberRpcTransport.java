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
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberRpcFrame;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletionStage;

/**
 * A running member's bidirectional, authenticated transport for SeaTunnel protocol frames. The
 * protocol defines commands, payloads and application failures. The caller resolves the destination
 * member's currently advertised RPC endpoint before sending a frame.
 *
 * <pre>
 * Sending member                              Receiving member
 * gateway -- engine request --&gt; transport --&gt; authenticate peer --&gt; handler
 * gateway &lt;-- engine reply ---- transport &lt;-- success or application failure
 * </pre>
 *
 * <p>The receiver binds the authenticated identity to the call through {@link MemberRpcCaller}.
 * {@link MemberRpcReplies} encodes the handler's outcome. A lost connection can prevent the sender
 * from learning that outcome after the handler has acted.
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

    /**
     * Closes this transport and releases the listeners and channels it owns. An in-band transport
     * borrows its member's cluster listener and leaves that listener under the member's lifecycle.
     */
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
         * arguments before touching member state. The authenticated caller is available on the
         * dispatch thread until this method returns. A handler that schedules asynchronous work
         * must check the caller's authority first.
         *
         * @param frame complete engine request
         * @return one response frame when the operation completes
         * @throws Exception if the frame cannot be accepted
         */
        CompletionStage<byte[]> handle(byte[] frame) throws Exception;
    }

    /**
     * Creates a listening transport for one member. It carries engine protocol frames between
     * authenticated peers and releases its listener and connections when the member shuts down.
     */
    @Experimental
    interface Provider {
        /** @return stable transport name used by member startup */
        String identifier();

        /**
         * Starts listening before returning. The member may publish the endpoint only after this
         * call succeeds.
         *
         * @param bindAddress local interface and port, with zero requesting a free port
         * @param requestTimeout time allowed for one outbound call, including connection setup
         * @param credentials PEM path holder, with null fields for unconfigured paths. The provider
         *     validates the identity material its authentication mechanism requires.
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

        /**
         * Starts this transport with its provider-specific settings. A provider that supports
         * settings overrides this method and validates them before binding.
         *
         * @param bindAddress local interface and port
         * @param requestTimeout deadline for outbound calls
         * @param credentials PEM path holder, with null fields for unconfigured paths
         * @param options settings under the selected RPC provider's configuration
         * @param handler local engine dispatcher
         * @return running transport owned by the caller
         * @throws IOException if this member cannot start the listener
         */
        default MemberRpcTransport bind(
                MemberEndpoint bindAddress,
                Duration requestTimeout,
                Credentials credentials,
                Map<String, String> options,
                Handler handler)
                throws IOException {
            if (!options.isEmpty()) {
                throw new IllegalArgumentException(
                        "Unsupported RPC options for " + identifier() + ": " + options.keySet());
            }
            return bind(bindAddress, requestTimeout, credentials, handler);
        }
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
