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

package org.apache.seatunnel.engine.rpc.grpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.rpc.MemberRpcCaller;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;

import io.grpc.ChannelCredentials;
import io.grpc.Server;
import io.grpc.ServerCredentials;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials;
import io.grpc.okhttp.OkHttpServerBuilder;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/**
 * Carries a complete engine frame in each unary gRPC request and response. Both directions use the
 * same member certificate chain and trust bundle loaded at bind time. Peers authenticate with TLS,
 * and the receiving member checks the peer's leaf certificate against the identity advertised by
 * its cluster.
 */
@Experimental
public final class GrpcMemberRpcProvider implements MemberRpcTransport.Provider {
    @Override
    public String identifier() {
        return "grpc";
    }

    @Override
    public MemberRpcTransport bind(
            MemberEndpoint bindAddress,
            Duration requestTimeout,
            MemberRpcTransport.Credentials credentials,
            MemberRpcTransport.Handler handler)
            throws IOException {
        Objects.requireNonNull(handler, "handler");
        long timeoutNanos = requestTimeout.toNanos();
        if (timeoutNanos <= 0) {
            throw new IllegalArgumentException("Member RPC timeout must be positive");
        }
        // Use one identity for both ends even if a mounted Secret changes during startup.
        Path certificate = required(credentials.certificateChain, "certificate-chain");
        Path privateKey = required(credentials.privateKey, "private-key");
        Path trustBundle = required(credentials.trustBundle, "trust-bundle");
        byte[] chain = Files.readAllBytes(certificate);
        byte[] key = Files.readAllBytes(privateKey);
        byte[] roots = Files.readAllBytes(trustBundle);
        String identity = GrpcPeerIdentity.localFingerprint(chain);
        ServerCredentials serverCredentials =
                TlsServerCredentials.newBuilder()
                        .keyManager(new ByteArrayInputStream(chain), new ByteArrayInputStream(key))
                        .trustManager(new ByteArrayInputStream(roots))
                        .clientAuth(TlsServerCredentials.ClientAuth.REQUIRE)
                        .build();
        ChannelCredentials channelCredentials =
                TlsChannelCredentials.newBuilder()
                        .keyManager(new ByteArrayInputStream(chain), new ByteArrayInputStream(key))
                        .trustManager(new ByteArrayInputStream(roots))
                        .build();
        ServerServiceDefinition service =
                ServerServiceDefinition.builder(GrpcMemberRpcTransport.METHOD.getServiceName())
                        .addMethod(
                                GrpcMemberRpcTransport.METHOD,
                                ServerCalls.asyncUnaryCall(
                                        (request, observer) ->
                                                dispatch(handler, request, observer)))
                        .build();
        Server server =
                OkHttpServerBuilder.forPort(
                                new InetSocketAddress(bindAddress.getHost(), bindAddress.getPort()),
                                serverCredentials)
                        .maxInboundMessageSize(MemberRpcTransport.MAX_FRAME_BYTES)
                        .addService(ServerInterceptors.intercept(service, new GrpcPeerIdentity()))
                        .build();
        try {
            server.start();
        } catch (IOException | RuntimeException e) {
            server.shutdownNow();
            throw e;
        }
        return new GrpcMemberRpcTransport(server, channelCredentials, timeoutNanos, identity);
    }

    private static Path required(Path path, String option) {
        if (path == null) {
            throw new IllegalArgumentException(
                    "Member gRPC requires seatunnel.engine.rpc." + option);
        }
        return path;
    }

    private static void dispatch(
            MemberRpcTransport.Handler handler, byte[] request, StreamObserver<byte[]> observer) {
        try {
            MemberRpcCaller.fromCertificate(GrpcPeerIdentity.CALLER.get(), handler, request)
                    .whenComplete(
                            (response, failure) -> {
                                if (failure != null || response == null) {
                                    observer.onError(
                                            Status.INTERNAL
                                                    .withDescription("Member request failed")
                                                    .asRuntimeException());
                                } else if (response.length > MemberRpcTransport.MAX_FRAME_BYTES) {
                                    observer.onError(
                                            Status.RESOURCE_EXHAUSTED
                                                    .withDescription(
                                                            "Member response exceeds the frame limit")
                                                    .asRuntimeException());
                                } else {
                                    observer.onNext(response);
                                    observer.onCompleted();
                                }
                            });
        } catch (Exception e) {
            observer.onError(
                    Status.INVALID_ARGUMENT
                            .withDescription("Member request rejected")
                            .withCause(e)
                            .asRuntimeException());
        }
    }
}
