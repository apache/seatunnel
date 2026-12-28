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

import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.exception.RetryableClusterException;
import org.apache.seatunnel.engine.cluster.exception.RpcInvocationException;
import org.apache.seatunnel.engine.cluster.exception.StaleCoordinatorException;
import org.apache.seatunnel.engine.cluster.exception.UnknownRpcMethodException;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GrpcRpcTransportTest {

    private static final String CLUSTER = "test-cluster";
    private static final RpcMethod ECHO = new RpcMethod("TestService", "echo");
    private static final RpcMethod COORDINATOR_ONLY =
            new RpcMethod("TestService", "coordinatorOnly");
    private static final RpcMethod FAILING = new RpcMethod("TestService", "failing");

    private final List<AutoCloseable> resources = new ArrayList<>();

    @AfterEach
    void tearDown() {
        Collections.reverse(resources);
        for (AutoCloseable resource : resources) {
            try {
                resource.close();
            } catch (Exception ignored) {
                // best effort in teardown
            }
        }
    }

    @Test
    void dispatchesToTheRegisteredHandler() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = client(server.getAddress())) {
            byte[] response = client.call(server.getAddress(), ECHO, 1, bytes("hi"));
            assertEquals("echo:hi", text(response));
        }
    }

    @Test
    void rejectsAnUnknownMethod() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = client(server.getAddress())) {
            assertThrows(
                    UnknownRpcMethodException.class,
                    () ->
                            client.call(
                                    server.getAddress(),
                                    new RpcMethod("TestService", "missing"),
                                    1,
                                    new byte[0]));
        }
    }

    @Test
    void surfacesHandlerFailures() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = client(server.getAddress())) {
            RpcInvocationException failure =
                    assertThrows(
                            RpcInvocationException.class,
                            () -> client.call(server.getAddress(), FAILING, 1, new byte[0]));
            assertTrue(failure.getCause().getMessage().contains("boom"));
        }
    }

    @Test
    void rejectsARequestForAnotherCluster() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = clientWithCluster(server.getAddress(), "another-cluster")) {
            ClusterException failure =
                    assertThrows(
                            ClusterException.class,
                            () -> client.call(server.getAddress(), ECHO, 1, new byte[0]));
            assertTrue(failure.getMessage().contains("Cluster id mismatch"));
        }
    }

    @Test
    void fencesAStaleGeneration() {
        InMemoryRpcDispatcher registry = dispatcher();
        GrpcRpcServer server =
                track(
                        GrpcRpcServer.builder()
                                .setClusterId(CLUSTER)
                                .setHost("127.0.0.1")
                                .setPort(0)
                                .setRole(NodeRole.WORKER)
                                .setRegistry(registry)
                                .setGenerationFence(new GenerationFence(0))
                                .build());
        try (GrpcRpcClient client = client(server.getAddress())) {
            assertEquals("echo:new", text(client.call(server.getAddress(), ECHO, 5, bytes("new"))));

            StaleCoordinatorException stale =
                    assertThrows(
                            StaleCoordinatorException.class,
                            () -> client.call(server.getAddress(), ECHO, 4, bytes("stale")));
            assertEquals(4, stale.getRequestEpoch());
            assertEquals(5, stale.getCurrentEpoch());

            assertEquals(
                    "echo:newer", text(client.call(server.getAddress(), ECHO, 6, bytes("newer"))));
        }
    }

    @Test
    void followsTheCoordinatorRedirect() {
        InMemoryRpcDispatcher leaderRegistry = dispatcher();
        leaderRegistry.register(COORDINATOR_ONLY, request -> bytes("leader"));
        GrpcRpcServer leader =
                track(
                        GrpcRpcServer.builder()
                                .setClusterId(CLUSTER)
                                .setHost("127.0.0.1")
                                .setPort(0)
                                .setRegistry(leaderRegistry)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(true, "127.0.0.1:1"))
                                .setRequiresCoordinator(method -> method.equals(COORDINATOR_ONLY))
                                .setGeneration(() -> 7L)
                                .build());
        InMemoryRpcDispatcher followerRegistry = dispatcher();
        followerRegistry.register(COORDINATOR_ONLY, request -> bytes("follower"));
        String leaderAddress = leader.getAddress();
        GrpcRpcServer follower =
                track(
                        GrpcRpcServer.builder()
                                .setClusterId(CLUSTER)
                                .setHost("127.0.0.1")
                                .setPort(0)
                                .setRegistry(followerRegistry)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, leaderAddress))
                                .setRequiresCoordinator(method -> method.equals(COORDINATOR_ONLY))
                                .build());
        try (GrpcRpcClient client =
                track(
                        GrpcRpcClient.builder()
                                .setClusterId(CLUSTER)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(
                                                false, follower.getAddress()))
                                .build())) {
            assertEquals("leader", text(client.callCoordinator(COORDINATOR_ONLY, 7, new byte[0])));
        }
    }

    @Test
    void handshakesAndRejectsAnIncompatibleVersion() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = client(server.getAddress())) {
            HandshakeResponse response = client.handshake(server.getAddress());
            assertTrue(response.isAccepted());
            assertEquals(CLUSTER, response.getClusterId());
            assertEquals(RpcProtocol.PROTOCOL_VERSION, response.getProtocolVersion());
            assertEquals(NodeRole.CONTROLLER, response.getRole());
        }
        try (GrpcRpcClient incompatible =
                track(
                        GrpcRpcClient.builder()
                                .setClusterId(CLUSTER)
                                .setProtocolVersion(RpcProtocol.PROTOCOL_VERSION + 1)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, server.getAddress()))
                                .build())) {
            ClusterException failure =
                    assertThrows(
                            ClusterException.class,
                            () -> incompatible.handshake(server.getAddress()));
            assertTrue(failure.getMessage().contains("UNSUPPORTED_VERSION"));
        }
    }

    @Test
    void discoversTheClusterIdWithAnEmptyHandshake() {
        GrpcRpcServer server = startServer(dispatcher());
        try (GrpcRpcClient client = client(server.getAddress())) {
            assertEquals(CLUSTER, client.discoverClusterId(server.getAddress()));
        }
    }

    @Test
    void rejectsAPeerWithADifferentWorkerMode() {
        GrpcRpcServer server =
                track(
                        GrpcRpcServer.builder()
                                .setClusterId(CLUSTER)
                                .setHost("127.0.0.1")
                                .setPort(0)
                                .setRegistry(dispatcher())
                                .setWorkerMode("dedicated")
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, null))
                                .build());
        try (GrpcRpcClient shared =
                track(
                        GrpcRpcClient.builder()
                                .setClusterId(CLUSTER)
                                .setWorkerMode("shared")
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, server.getAddress()))
                                .build())) {
            ClusterException failure =
                    assertThrows(
                            ClusterException.class, () -> shared.handshake(server.getAddress()));
            assertTrue(failure.getMessage().contains("Worker mode mismatch"));
        }
        try (GrpcRpcClient dedicated =
                track(
                        GrpcRpcClient.builder()
                                .setClusterId(CLUSTER)
                                .setWorkerMode("dedicated")
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, server.getAddress()))
                                .build())) {
            assertTrue(dedicated.handshake(server.getAddress()).isAccepted());
        }
    }

    @Test
    void reportsAnUnreachablePeerAsRetryable() {
        GrpcRpcServer server = startServer(dispatcher());
        String address = server.getAddress();
        server.close();
        resources.remove(server);

        try (GrpcRpcClient client = client(address)) {
            assertThrows(
                    RetryableClusterException.class,
                    () -> client.call(address, ECHO, 1, new byte[0]));
        }
    }

    private InMemoryRpcDispatcher dispatcher() {
        InMemoryRpcDispatcher registry = new InMemoryRpcDispatcher();
        registry.register(
                ECHO, request -> bytes("echo:" + new String(request, StandardCharsets.UTF_8)));
        registry.register(
                FAILING,
                request -> {
                    throw new IllegalStateException("boom");
                });
        return registry;
    }

    private GrpcRpcServer startServer(InMemoryRpcDispatcher registry) {
        return track(
                GrpcRpcServer.builder()
                        .setClusterId(CLUSTER)
                        .setHost("127.0.0.1")
                        .setPort(0)
                        .setRegistry(registry)
                        .setCoordinatorDirectory(new StaticCoordinatorDirectory(false, null))
                        .build());
    }

    private GrpcRpcClient client(String address) {
        return clientWithCluster(address, CLUSTER);
    }

    private GrpcRpcClient clientWithCluster(String address, String clusterId) {
        return track(
                GrpcRpcClient.builder()
                        .setClusterId(clusterId)
                        .setCoordinatorDirectory(new StaticCoordinatorDirectory(false, address))
                        .build());
    }

    private <T extends AutoCloseable> T track(T resource) {
        resources.add(resource);
        return resource;
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] value) {
        return new String(value, StandardCharsets.UTF_8);
    }
}
