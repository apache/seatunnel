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
         * @param options provider-specific configuration under {@code rpc.options}, including any
         *     settings the provider requires to authenticate its peers
         * @param handler engine dispatcher; the transport must call it through {@link
         *     MemberRpcCaller#fromMember} with the authenticated sender's cluster endpoint
         * @return running transport owned by the caller
         * @throws IOException if the listener cannot bind or configure peer authentication
         */
        MemberRpcTransport bind(
                MemberEndpoint bindAddress,
                Duration requestTimeout,
                Map<String, String> options,
                Handler handler)
                throws IOException;
    }
}
