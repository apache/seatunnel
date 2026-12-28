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
import org.apache.seatunnel.engine.cluster.exception.ClusterUnavailableException;
import org.apache.seatunnel.engine.cluster.exception.RetryableClusterException;
import org.apache.seatunnel.engine.cluster.exception.RpcInvocationException;
import org.apache.seatunnel.engine.cluster.exception.StaleCoordinatorException;
import org.apache.seatunnel.engine.cluster.exception.UnknownRpcMethodException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;

import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.ClientCalls;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Blocking gRPC client for engine RPC.
 *
 * <p>It owns the channel cache, applies the call deadline, follows a coordinator redirect at most a
 * configured number of times, and translates both transport failures and application statuses into
 * the engine error model. Callers never see gRPC classes.
 */
@Experimental
public final class GrpcRpcClient implements AutoCloseable {

    private final String clusterId;
    private final int protocolVersion;
    private final int featureLevel;
    private final NodeRole role;
    private final String workerMode;
    private final CoordinatorDirectory coordinatorDirectory;
    private final long callTimeoutMillis;
    private final int maxRedirects;
    private final int maxInboundMessageBytes;
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    private GrpcRpcClient(Builder builder) {
        this.clusterId = builder.clusterId;
        this.protocolVersion = builder.protocolVersion;
        this.featureLevel = builder.featureLevel;
        this.role = builder.role;
        this.workerMode = builder.workerMode;
        this.coordinatorDirectory = builder.coordinatorDirectory;
        this.callTimeoutMillis = builder.callTimeoutMillis;
        this.maxRedirects = builder.maxRedirects;
        this.maxInboundMessageBytes = builder.maxInboundMessageBytes;
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * Calls one method on one address.
     *
     * @param address {@code host:port} of the receiver
     * @param method method identity
     * @param generation coordinator generation of the sender
     * @param payload encoded request
     * @return encoded response
     */
    public byte[] call(String address, RpcMethod method, long generation, byte[] payload) {
        RpcEnvelope envelope =
                new RpcEnvelope(clusterId, generation, method.qualifiedName(), payload);
        return unwrap(invoke(address, envelope), method, generation).getPayload();
    }

    /**
     * Calls a coordinator-only method, starting from the known coordinator and following redirects.
     *
     * @param method method identity
     * @param generation coordinator generation of the sender
     * @param payload encoded request
     * @return encoded response
     * @throws ClusterUnavailableException when no coordinator is known or redirects do not settle
     */
    public byte[] callCoordinator(RpcMethod method, long generation, byte[] payload) {
        String address =
                coordinatorDirectory
                        .coordinatorAddress()
                        .orElseThrow(
                                () ->
                                        new ClusterUnavailableException(
                                                "No coordinator is known yet; retry once one is elected"));
        RpcEnvelope envelope =
                new RpcEnvelope(clusterId, generation, method.qualifiedName(), payload);
        for (int attempt = 0; ; attempt++) {
            RpcReply reply = invoke(address, envelope);
            if (reply.getStatus() != RpcStatus.NOT_COORDINATOR) {
                return unwrap(reply, method, generation).getPayload();
            }
            String next = reply.getCoordinatorAddress();
            if (next == null || next.equals(address)) {
                throw new ClusterUnavailableException(
                        "Coordinator "
                                + address
                                + " redirected a coordinator call without naming a different coordinator");
            }
            if (attempt >= maxRedirects) {
                throw new ClusterUnavailableException(
                        "Gave up after " + maxRedirects + " coordinator redirects");
            }
            address = next;
        }
    }

    /**
     * Performs the protocol handshake on one address.
     *
     * @param address {@code host:port} of the peer
     * @return the accepted handshake response
     * @throws ClusterException when the peer rejects the pairing
     * @throws ClusterUnavailableException when the peer cannot be reached or does not speak this
     *     protocol
     */
    public HandshakeResponse handshake(String address) {
        HandshakeRequest request =
                new HandshakeRequest(clusterId, protocolVersion, featureLevel, role, workerMode);
        ManagedChannel channel = channel(address);
        byte[] response;
        try {
            response =
                    ClientCalls.blockingUnaryCall(
                            channel,
                            GrpcRpcServer.HANDSHAKE_METHOD,
                            callOptions(),
                            request.encode());
        } catch (StatusRuntimeException e) {
            throw transportFailure(address, e, true);
        }
        HandshakeResponse handshake = HandshakeResponse.decode(response);
        if (!handshake.isAccepted()) {
            throw new ClusterException(
                    "Engine RPC handshake with "
                            + address
                            + " was rejected: "
                            + handshake.getStatus()
                            + " ("
                            + handshake.getMessage()
                            + ")");
        }
        return handshake;
    }

    /**
     * Learns the cluster id of the node at the given address.
     *
     * <p>A worker is deployed with the cluster's configuration, not with the generated id that the
     * controllers wrote to their metadata directories. It sends one handshake with an empty id and
     * reads the id the node reports; the pairing itself is not accepted, so the caller then creates
     * a client with that id.
     *
     * @param address {@code host:port} of a controller's engine RPC listener
     * @return cluster id reported by that controller
     * @throws ClusterException when the node does not report one
     * @throws ClusterUnavailableException when the peer cannot be reached or does not speak this
     *     protocol
     */
    public String discoverClusterId(String address) {
        HandshakeResponse handshake = discover(address);
        if (handshake.getClusterId() == null || handshake.getClusterId().isEmpty()) {
            throw new ClusterException(
                    "Engine RPC handshake with "
                            + address
                            + " did not report a cluster id: "
                            + handshake.getStatus()
                            + " ("
                            + handshake.getMessage()
                            + ")");
        }
        return handshake.getClusterId();
    }

    /**
     * Sends a discovery handshake and returns the raw answer.
     *
     * <p>Unlike {@link #handshake(String)} this does not require the pairing to be accepted: a
     * process that does not know the cluster id yet asks for it, and a client also reads the
     * coordinator address the node reports. Joining a cluster still needs a second handshake with
     * the id that was read.
     *
     * @param address {@code host:port} of a controller's engine RPC listener
     * @return decoded handshake answer, accepted or not
     * @throws ClusterUnavailableException when the peer cannot be reached or does not speak this
     *     protocol
     */
    public HandshakeResponse discover(String address) {
        HandshakeRequest request =
                new HandshakeRequest(
                        "", protocolVersion, featureLevel, NodeRole.CLIENT, workerMode);
        ManagedChannel channel = channel(address);
        byte[] response;
        try {
            response =
                    ClientCalls.blockingUnaryCall(
                            channel,
                            GrpcRpcServer.HANDSHAKE_METHOD,
                            callOptions(),
                            request.encode());
        } catch (StatusRuntimeException e) {
            throw transportFailure(address, e, true);
        }
        return HandshakeResponse.decode(response);
    }

    private RpcReply invoke(String address, RpcEnvelope envelope) {
        ManagedChannel channel = channel(address);
        byte[] response;
        try {
            response =
                    ClientCalls.blockingUnaryCall(
                            channel, GrpcRpcServer.CALL_METHOD, callOptions(), envelope.encode());
        } catch (StatusRuntimeException e) {
            throw transportFailure(address, e, false);
        }
        return RpcReply.decode(response);
    }

    private RpcReply unwrap(RpcReply reply, RpcMethod method, long requestGeneration) {
        switch (reply.getStatus()) {
            case OK:
                return reply;
            case UNKNOWN_METHOD:
                throw new UnknownRpcMethodException(reply.getMessage());
            case STALE_GENERATION:
                throw new StaleCoordinatorException(requestGeneration, reply.getGeneration());
            case RETRYABLE:
                throw new RetryableClusterException(reply.getMessage());
            case NOT_COORDINATOR:
                throw new ClusterUnavailableException(
                        "The receiver is not the coordinator"
                                + (reply.getCoordinatorAddress() == null
                                        ? ""
                                        : "; the coordinator is " + reply.getCoordinatorAddress()));
            case UNSUPPORTED_VERSION:
                throw new ClusterException(reply.getMessage());
            case INTERNAL:
                throw new RpcInvocationException(
                        method.qualifiedName(), new ClusterException(reply.getMessage()));
            case INVALID_REQUEST:
            default:
                throw new ClusterException(
                        "Engine RPC " + method + " was rejected: " + reply.getMessage());
        }
    }

    private ClusterException transportFailure(
            String address, StatusRuntimeException failure, boolean handshake) {
        Status.Code code = failure.getStatus().getCode();
        String detail =
                "Engine RPC to "
                        + address
                        + " failed with "
                        + code
                        + (failure.getStatus().getDescription() == null
                                ? ""
                                : ": " + failure.getStatus().getDescription());
        if (code == Status.Code.UNIMPLEMENTED && handshake) {
            return new ClusterUnavailableException(
                    detail
                            + ". The peer does not serve the engine RPC protocol; if it runs the"
                            + " Hazelcast control plane, check cluster.backend on both sides.",
                    failure);
        }
        switch (code) {
            case UNAVAILABLE:
            case RESOURCE_EXHAUSTED:
                return new ClusterUnavailableException(detail, failure);
            case DEADLINE_EXCEEDED:
            case CANCELLED:
            case ABORTED:
                return new RetryableClusterException(detail, failure);
            default:
                return new ClusterException(detail, failure);
        }
    }

    private CallOptions callOptions() {
        return CallOptions.DEFAULT.withDeadlineAfter(callTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    private ManagedChannel channel(String address) {
        return channels.computeIfAbsent(address, this::newChannel);
    }

    private ManagedChannel newChannel(String address) {
        int separator = address.lastIndexOf(':');
        if (separator <= 0 || separator == address.length() - 1) {
            throw new ClusterException("Invalid engine RPC address: " + address);
        }
        String host = address.substring(0, separator);
        int port;
        try {
            port = Integer.parseInt(address.substring(separator + 1));
        } catch (NumberFormatException e) {
            throw new ClusterException("Invalid engine RPC port in address: " + address, e);
        }
        return NettyChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .maxInboundMessageSize(maxInboundMessageBytes)
                .build();
    }

    @Override
    public void close() {
        for (ManagedChannel channel : channels.values()) {
            channel.shutdownNow();
            try {
                channel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        channels.clear();
    }

    /** Builder for {@link GrpcRpcClient}. */
    public static final class Builder {

        private String clusterId;
        private int protocolVersion = RpcProtocol.PROTOCOL_VERSION;
        private int featureLevel = RpcProtocol.FEATURE_LEVEL;
        private NodeRole role = NodeRole.CLIENT;
        private String workerMode;
        private CoordinatorDirectory coordinatorDirectory;
        private long callTimeoutMillis = 10_000L;
        private int maxRedirects = 2;
        private int maxInboundMessageBytes = RpcProtocol.DEFAULT_MAX_MESSAGE_BYTES;

        private Builder() {}

        public Builder setClusterId(String clusterId) {
            this.clusterId = clusterId;
            return this;
        }

        public Builder setProtocolVersion(int protocolVersion) {
            this.protocolVersion = protocolVersion;
            return this;
        }

        public Builder setFeatureLevel(int featureLevel) {
            this.featureLevel = featureLevel;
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

        public Builder setCoordinatorDirectory(CoordinatorDirectory coordinatorDirectory) {
            this.coordinatorDirectory = Objects.requireNonNull(coordinatorDirectory, "directory");
            return this;
        }

        public Builder setCallTimeoutMillis(long callTimeoutMillis) {
            this.callTimeoutMillis = callTimeoutMillis;
            return this;
        }

        public Builder setMaxRedirects(int maxRedirects) {
            this.maxRedirects = maxRedirects;
            return this;
        }

        public Builder setMaxInboundMessageBytes(int maxInboundMessageBytes) {
            this.maxInboundMessageBytes = maxInboundMessageBytes;
            return this;
        }

        public GrpcRpcClient build() {
            Objects.requireNonNull(clusterId, "clusterId");
            Objects.requireNonNull(coordinatorDirectory, "coordinatorDirectory");
            return new GrpcRpcClient(this);
        }
    }
}
