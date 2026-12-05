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

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.rpc.MemberRpcTransport;

import io.grpc.CallOptions;
import io.grpc.ChannelCredentials;
import io.grpc.ClientCall;
import io.grpc.KnownLength;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.okhttp.OkHttpChannelBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Sends the engine's binary frames as unary gRPC messages over authenticated HTTP/2 channels. */
final class GrpcMemberRpcTransport implements MemberRpcTransport {
    private static final int MAX_CACHED_PEERS = 256;

    private static final MethodDescriptor.Marshaller<byte[]> BYTES =
            new MethodDescriptor.Marshaller<byte[]>() {
                @Override
                public InputStream stream(byte[] value) {
                    return new ByteArrayInputStream(value);
                }

                @Override
                public byte[] parse(InputStream stream) {
                    try {
                        // gRPC exposes an exact length for a fully received uncompressed message.
                        // Allocate once for large archives without trusting a peer's length prefix.
                        if (stream instanceof KnownLength) {
                            byte[] bytes = new byte[stream.available()];
                            new DataInputStream(stream).readFully(bytes);
                            return bytes;
                        }
                        return stream.readAllBytes();
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }
            };

    static final MethodDescriptor<byte[], byte[]> METHOD =
            MethodDescriptor.<byte[], byte[]>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(
                            MethodDescriptor.generateFullMethodName(
                                    "seatunnel.engine.v1.MemberService", "Invoke"))
                    .setRequestMarshaller(BYTES)
                    .setResponseMarshaller(BYTES)
                    .build();

    private final Server server;
    private final String fingerprint;
    private final ChannelCredentials credentials;
    private final long timeoutNanos;
    private final Map<MemberEndpoint, ManagedChannel> channels =
            new LinkedHashMap<>(16, 0.75f, true);
    private boolean closed;

    GrpcMemberRpcTransport(
            Server server, ChannelCredentials credentials, long timeoutNanos, String fingerprint) {
        this.server = server;
        this.fingerprint = fingerprint;
        this.credentials = credentials;
        this.timeoutNanos = timeoutNanos;
    }

    @Override
    public String localCertificateFingerprint() {
        return fingerprint;
    }

    @Override
    public int localPort() {
        return server.getPort();
    }

    @Override
    public synchronized CompletableFuture<byte[]> request(MemberEndpoint target, byte[] frame) {
        if (frame.length > MAX_FRAME_BYTES) {
            return CompletableFuture.failedFuture(
                    new IOException("Member request exceeds the frame limit"));
        }

        CompletableFuture<byte[]> result = new CompletableFuture<>();
        try {
            ClientCall<byte[], byte[]> call =
                    channel(target)
                            .newCall(
                                    METHOD,
                                    CallOptions.DEFAULT.withDeadlineAfter(
                                            timeoutNanos, TimeUnit.NANOSECONDS));
            result.whenComplete(
                    (value, failure) -> {
                        if (result.isCancelled()) {
                            call.cancel("Member request cancelled", null);
                        }
                    });
            ClientCalls.asyncUnaryCall(
                    call,
                    frame,
                    new StreamObserver<byte[]>() {
                        private byte[] response;

                        @Override
                        public void onNext(byte[] value) {
                            response = value;
                        }

                        @Override
                        public void onError(Throwable failure) {
                            result.completeExceptionally(
                                    new IOException(
                                            "Member RPC to "
                                                    + target
                                                    + " failed: "
                                                    + Status.fromThrowable(failure).getCode(),
                                            failure));
                        }

                        @Override
                        public void onCompleted() {
                            if (response == null) {
                                result.completeExceptionally(
                                        new IOException("No member RPC response from " + target));
                            } else {
                                result.complete(response);
                            }
                        }
                    });
        } catch (IOException | RuntimeException e) {
            result.completeExceptionally(
                    new IOException("Cannot invoke member RPC at " + target, e));
        }
        return result;
    }

    private ManagedChannel channel(MemberEndpoint target) throws IOException {
        if (closed) {
            throw new IOException("Member RPC transport is closed");
        }
        ManagedChannel channel =
                channels.computeIfAbsent(
                        target,
                        endpoint ->
                                OkHttpChannelBuilder.forAddress(
                                                endpoint.getHost(), endpoint.getPort(), credentials)
                                        .maxInboundMessageSize(MAX_FRAME_BYTES)
                                        .disableRetry()
                                        .build());
        if (channels.size() > MAX_CACHED_PEERS) {
            // Pod addresses can change. A retired channel finishes calls that were already started.
            Iterator<ManagedChannel> peers = channels.values().iterator();
            peers.next().shutdown();
            peers.remove();
        }
        return channel;
    }

    @Override
    public synchronized void close() {
        closed = true;
        server.shutdownNow();
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.clear();
    }
}
