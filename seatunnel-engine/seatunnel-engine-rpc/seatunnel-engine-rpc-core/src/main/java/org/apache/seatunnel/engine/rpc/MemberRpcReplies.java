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
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.protocol.MemberReplyProtocol;

import java.io.IOException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

/** Applies the engine's common reply contract at the dispatch and invocation boundaries. */
public final class MemberRpcReplies {
    private MemberRpcReplies() {}

    /**
     * Dispatches one authenticated request and encodes the application's outcome before the
     * transport sees it. Synchronous validation errors and exceptional futures use the same frame.
     *
     * @param handler local service dispatcher
     * @param frame request bytes received from the peer
     * @return the framed application response, including replies carrying a failure
     */
    public static CompletionStage<byte[]> receive(
            MemberRpcTransport.Handler handler, byte[] frame) {
        try {
            return handler.handle(frame)
                    .handle(
                            (body, failure) ->
                                    failure == null
                                            ? MemberReplyProtocol.success(body)
                                            : MemberReplyProtocol.failure(failure));
        } catch (Exception failure) {
            return CompletableFuture.completedFuture(MemberReplyProtocol.failure(failure));
        }
    }

    /**
     * Exposes successful service bytes and reconstructs typed engine failures at the caller.
     * Cancellation and closure propagate to the underlying carrier.
     *
     * @param carrier bound transport carrying versioned response frames
     * @return transport view for a local gateway to use
     */
    public static MemberRpcTransport client(MemberRpcTransport carrier) {
        return new MemberRpcTransport() {
            @Override
            public CompletableFuture<byte[]> request(MemberEndpoint target, byte[] frame) {
                CompletableFuture<byte[]> call = carrier.request(target, frame);
                CompletableFuture<byte[]> decoded =
                        call.thenApply(
                                reply -> {
                                    try {
                                        return MemberReplyProtocol.decode(reply);
                                    } catch (IOException e) {
                                        throw new CompletionException(e);
                                    }
                                });
                decoded.whenComplete(
                        (value, failure) -> {
                            if (decoded.isCancelled()) {
                                call.cancel(false);
                            }
                        });
                return decoded;
            }

            @Override
            public int localPort() {
                return carrier.localPort();
            }

            @Override
            public String localCertificateFingerprint() {
                return carrier.localCertificateFingerprint();
            }

            @Override
            public void close() {
                carrier.close();
            }
        };
    }
}
