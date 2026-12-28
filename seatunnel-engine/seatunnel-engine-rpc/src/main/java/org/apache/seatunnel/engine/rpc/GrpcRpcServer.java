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
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.exception.RetryableClusterException;
import org.apache.seatunnel.engine.cluster.exception.StaleCoordinatorException;
import org.apache.seatunnel.engine.cluster.rpc.RpcHandler;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.cluster.rpc.RpcRegistry;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ServerCalls;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * gRPC server for the engine RPC registry.
 *
 * <p>The server is transport only: it decodes the envelope, checks the cluster identity, applies
 * the generation fence, answers a coordinator redirect, and hands the opaque payload to the
 * transport-neutral handler. All business logic stays in the handler, so the Hazelcast transport
 * can call the same handler through its envelope.
 *
 * <p>It also answers the handshake, the only call that does not require a valid envelope, because a
 * peer must be able to learn the protocol version and coordinator before it can send anything else.
 */
@Experimental
public final class GrpcRpcServer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(GrpcRpcServer.class);

    private static final MethodDescriptor.Marshaller<byte[]> BYTES = new BytesMarshaller();

    static final MethodDescriptor<byte[], byte[]> CALL_METHOD =
            MethodDescriptor.<byte[], byte[]>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(RpcProtocol.CALL_PATH)
                    .setRequestMarshaller(BYTES)
                    .setResponseMarshaller(BYTES)
                    .build();

    static final MethodDescriptor<byte[], byte[]> HANDSHAKE_METHOD =
            MethodDescriptor.<byte[], byte[]>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName(RpcProtocol.HANDSHAKE_PATH)
                    .setRequestMarshaller(BYTES)
                    .setResponseMarshaller(BYTES)
                    .build();

    private final Server server;
    private final int port;
    private final String host;
    private final String clusterId;
    private final NodeRole role;
    private final String workerMode;
    private final RpcRegistry registry;
    private final CoordinatorDirectory coordinatorDirectory;
    private final Predicate<RpcMethod> requiresCoordinator;
    private final GenerationFence generationFence;
    private final LongSupplier generation;
    private final int maxInboundMessageBytes;
    private final ExecutorService executor;

    private GrpcRpcServer(Builder builder) {
        this.host = builder.host;
        this.clusterId = builder.clusterId;
        this.role = builder.role;
        this.workerMode = builder.workerMode;
        this.registry = builder.registry;
        this.coordinatorDirectory = builder.coordinatorDirectory;
        this.requiresCoordinator = builder.requiresCoordinator;
        this.generationFence = builder.generationFence;
        this.generation =
                builder.generation != null
                        ? builder.generation
                        : () ->
                                builder.generationFence == null
                                        ? 0L
                                        : builder.generationFence.highest();
        this.maxInboundMessageBytes = builder.maxInboundMessageBytes;
        this.executor =
                Executors.newFixedThreadPool(
                        builder.workerThreads, new NamedThreadFactory("seatunnel-rpc-server"));
        this.server =
                NettyServerBuilder.forAddress(new InetSocketAddress(builder.host, builder.port))
                        .executor(executor)
                        .maxInboundMessageSize(maxInboundMessageBytes)
                        .addService(serviceDefinition())
                        .build();
        try {
            this.server.start();
        } catch (IOException e) {
            executor.shutdownNow();
            throw new ClusterException(
                    "Failed to start the engine RPC server on " + builder.host + ":" + builder.port,
                    e);
        }
        this.port = server.getPort();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** @return bound port; useful when the server was configured with port 0 */
    public int getPort() {
        return port;
    }

    /** @return address peers can use to reach this server */
    public String getAddress() {
        return host + ":" + port;
    }

    public NodeRole getRole() {
        return role;
    }

    private ServerServiceDefinition serviceDefinition() {
        return ServerServiceDefinition.builder(RpcProtocol.SERVICE_NAME)
                .addMethod(
                        CALL_METHOD,
                        ServerCalls.asyncUnaryCall(
                                (request, observer) -> {
                                    observer.onNext(handleCall(request));
                                    observer.onCompleted();
                                }))
                .addMethod(
                        HANDSHAKE_METHOD,
                        ServerCalls.asyncUnaryCall(
                                (request, observer) -> {
                                    observer.onNext(handleHandshake(request));
                                    observer.onCompleted();
                                }))
                .build();
    }

    private byte[] handleCall(byte[] request) {
        RpcEnvelope envelope;
        try {
            envelope = RpcEnvelope.decode(request);
        } catch (RuntimeException e) {
            return RpcReply.error(RpcStatus.INVALID_REQUEST, e.getMessage()).encode();
        }
        if (!clusterId.equals(envelope.getClusterId())) {
            return RpcReply.error(
                            RpcStatus.INVALID_REQUEST,
                            "Cluster id mismatch: this node serves '"
                                    + clusterId
                                    + "', the request names '"
                                    + envelope.getClusterId()
                                    + "'. Check cluster settings on both sides.")
                    .encode();
        }
        if (generationFence != null && !generationFence.accept(envelope.getGeneration())) {
            return RpcReply.error(
                            RpcStatus.STALE_GENERATION,
                            generationFence.highest(),
                            "Request generation "
                                    + envelope.getGeneration()
                                    + " is older than the current generation "
                                    + generationFence.highest())
                    .encode();
        }
        RpcMethod method;
        try {
            method = RpcMethod.parse(envelope.getMethod());
        } catch (IllegalArgumentException e) {
            return RpcReply.error(RpcStatus.INVALID_REQUEST, e.getMessage()).encode();
        }
        if (requiresCoordinator.test(method)
                && coordinatorDirectory != null
                && !coordinatorDirectory.isCoordinator()) {
            return RpcReply.notCoordinator(
                            "This node is not the current coordinator",
                            coordinatorDirectory.coordinatorAddress().orElse(null))
                    .encode();
        }
        Optional<RpcHandler> handler = registry.handler(method);
        if (!handler.isPresent()) {
            return RpcReply.error(RpcStatus.UNKNOWN_METHOD, method.qualifiedName()).encode();
        }
        try {
            byte[] response = handler.get().handle(envelope.getPayload());
            return RpcReply.ok(response).encode();
        } catch (StaleCoordinatorException e) {
            return RpcReply.error(
                            RpcStatus.STALE_GENERATION, generation.getAsLong(), e.getMessage())
                    .encode();
        } catch (RetryableClusterException e) {
            return RpcReply.error(RpcStatus.RETRYABLE, e.getMessage()).encode();
        } catch (ClusterException e) {
            return RpcReply.error(RpcStatus.INTERNAL, e.getMessage()).encode();
        } catch (Exception e) {
            LOG.warn("Engine RPC handler {} failed", method, e);
            return RpcReply.error(
                            RpcStatus.INTERNAL,
                            e.getClass().getSimpleName() + ": " + e.getMessage())
                    .encode();
        }
    }

    private byte[] handleHandshake(byte[] request) {
        HandshakeRequest handshake;
        try {
            handshake = HandshakeRequest.decode(request);
        } catch (RuntimeException e) {
            return HandshakeResponse.rejected(RpcStatus.INVALID_REQUEST, e.getMessage()).encode();
        }
        String requestedClusterId = handshake.getClusterId();
        if (requestedClusterId == null || requestedClusterId.trim().isEmpty()) {
            // Discovery: a process that has not been given the generated cluster id yet asks for
            // it. The pairing is deliberately not accepted, so the caller must retry with the id
            // it just read; a wrong or missing id never establishes a session.
            return new HandshakeResponse(
                            RpcStatus.INVALID_REQUEST,
                            "Cluster id is required; this node serves '" + clusterId + "'",
                            clusterId,
                            RpcProtocol.PROTOCOL_VERSION,
                            RpcProtocol.FEATURE_LEVEL,
                            role,
                            generation.getAsLong(),
                            coordinatorDirectory == null
                                    ? null
                                    : coordinatorDirectory.coordinatorAddress().orElse(null))
                    .encode();
        }
        if (!clusterId.equals(requestedClusterId)) {
            return HandshakeResponse.rejected(
                            RpcStatus.INVALID_REQUEST,
                            "Cluster id mismatch: this node serves '"
                                    + clusterId
                                    + "', the peer names '"
                                    + handshake.getClusterId()
                                    + "'")
                    .encode();
        }
        if (workerMode != null
                && handshake.getWorkerMode() != null
                && !workerMode.equals(handshake.getWorkerMode())) {
            // Worker mode decides whether a node may accept job tasks, so a mixed cluster would
            // silently place tasks on the wrong kind of worker. Reject the peer at the door, where
            // the message can name both sides, instead of failing later during scheduling.
            return HandshakeResponse.rejected(
                            RpcStatus.INVALID_REQUEST,
                            "Worker mode mismatch: this node runs '"
                                    + workerMode
                                    + "', the peer runs '"
                                    + handshake.getWorkerMode()
                                    + "'; every node in a cluster must use the same "
                                    + "seatunnel.engine.worker-mode")
                    .encode();
        }
        if (!RpcProtocol.isCompatible(
                handshake.getProtocolVersion(), handshake.getFeatureLevel())) {
            return HandshakeResponse.rejected(
                            RpcStatus.UNSUPPORTED_VERSION,
                            "This node speaks engine RPC protocol "
                                    + RpcProtocol.PROTOCOL_VERSION
                                    + " with feature level "
                                    + RpcProtocol.FEATURE_LEVEL
                                    + "; the peer announced protocol "
                                    + handshake.getProtocolVersion()
                                    + " with feature level "
                                    + handshake.getFeatureLevel())
                    .encode();
        }
        return HandshakeResponse.accepted(
                        clusterId,
                        RpcProtocol.PROTOCOL_VERSION,
                        RpcProtocol.FEATURE_LEVEL,
                        role,
                        generation.getAsLong(),
                        coordinatorDirectory == null
                                ? null
                                : coordinatorDirectory.coordinatorAddress().orElse(null))
                .encode();
    }

    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            server.shutdownNow();
        } finally {
            executor.shutdownNow();
        }
    }

    private static final class BytesMarshaller implements MethodDescriptor.Marshaller<byte[]> {

        @Override
        public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value == null ? new byte[0] : value);
        }

        @Override
        public byte[] parse(InputStream stream) {
            try {
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                byte[] buffer = new byte[8192];
                int read;
                while ((read = stream.read(buffer)) != -1) {
                    out.write(buffer, 0, read);
                }
                return out.toByteArray();
            } catch (IOException e) {
                throw new ClusterException("Failed to read an engine RPC frame", e);
            }
        }
    }

    private static final class NamedThreadFactory implements java.util.concurrent.ThreadFactory {

        private final String prefix;
        private final AtomicInteger counter = new AtomicInteger();

        private NamedThreadFactory(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, prefix + "-" + counter.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }

    /** Builder for {@link GrpcRpcServer}. */
    public static final class Builder {

        private String clusterId;
        private String host = "0.0.0.0";
        private int port;
        private NodeRole role = NodeRole.CONTROLLER;
        private String workerMode;
        private RpcRegistry registry;
        private CoordinatorDirectory coordinatorDirectory;
        private Predicate<RpcMethod> requiresCoordinator = method -> false;
        private GenerationFence generationFence;
        private LongSupplier generation;
        private int maxInboundMessageBytes = RpcProtocol.DEFAULT_MAX_MESSAGE_BYTES;
        private int workerThreads = 8;

        private Builder() {}

        public Builder setClusterId(String clusterId) {
            this.clusterId = clusterId;
            return this;
        }

        public Builder setHost(String host) {
            this.host = host;
            return this;
        }

        public Builder setPort(int port) {
            this.port = port;
            return this;
        }

        public Builder setRole(NodeRole role) {
            this.role = Objects.requireNonNull(role, "role");
            return this;
        }

        public Builder setWorkerMode(String workerMode) {
            this.workerMode = workerMode;
            return this;
        }

        public Builder setRegistry(RpcRegistry registry) {
            this.registry = registry;
            return this;
        }

        public Builder setCoordinatorDirectory(CoordinatorDirectory coordinatorDirectory) {
            this.coordinatorDirectory = coordinatorDirectory;
            return this;
        }

        /**
         * Methods that may only be served by the ready coordinator. A non-coordinator answers them
         * with a redirect instead of running the handler.
         */
        public Builder setRequiresCoordinator(Predicate<RpcMethod> requiresCoordinator) {
            this.requiresCoordinator =
                    Objects.requireNonNull(requiresCoordinator, "requiresCoordinator");
            return this;
        }

        /** Enables generation fencing for every received request. */
        public Builder setGenerationFence(GenerationFence generationFence) {
            this.generationFence = generationFence;
            return this;
        }

        /** Generation reported by the handshake and by fenced replies. */
        public Builder setGeneration(LongSupplier generation) {
            this.generation = generation;
            return this;
        }

        public Builder setMaxInboundMessageBytes(int maxInboundMessageBytes) {
            this.maxInboundMessageBytes = maxInboundMessageBytes;
            return this;
        }

        public Builder setWorkerThreads(int workerThreads) {
            this.workerThreads = workerThreads;
            return this;
        }

        public GrpcRpcServer build() {
            Objects.requireNonNull(clusterId, "clusterId");
            Objects.requireNonNull(registry, "registry");
            return new GrpcRpcServer(this);
        }
    }
}
