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

package org.apache.seatunnel.core.starter.seatunnel;

import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
import org.apache.seatunnel.engine.cluster.repository.BlockIdAllocator;
import org.apache.seatunnel.engine.common.config.EngineClientConfig;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.HandshakeResponse;
import org.apache.seatunnel.engine.rpc.StaticCoordinatorDirectory;
import org.apache.seatunnel.engine.server.rpc.MembershipRpc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeaTunnelQuorumControllerTest {

    @TempDir Path tempDir;

    @Test
    void refusesAMultiControllerDirectoryThatWasNotInitialized() {
        String first = "127.0.0.1:" + freePort();
        String second = "127.0.0.1:" + freePort();
        SeaTunnelConfig config =
                config(
                        tempDir.resolve("uninitialized"),
                        "1",
                        ControllerVoter.parse("1@" + first),
                        ControllerVoter.parse("2@" + second));

        IllegalStateException error =
                assertThrows(
                        IllegalStateException.class, () -> SeaTunnelQuorumController.start(config));

        assertTrue(error.getMessage().contains("is not initialized"));
        assertTrue(error.getMessage().contains("--cluster-id"));
    }

    @Test
    void startsASingleControllerOnAFreshDirectory() throws Exception {
        String address = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("single");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + address));

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config)) {
            await(plane::isCoordinator, 30_000, "single controller leader");
            UUID recorded =
                    UUID.fromString(
                            MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow());
            assertEquals(recorded, plane.server().getGroupId().getUuid());
        }
    }

    @Test
    void runsAControllerFromAMergedRoleConfiguration() throws Exception {
        String address = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("merged");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + address));
        config.getEngineConfig().setClusterRole(EngineConfig.ClusterRole.MASTER_AND_WORKER);

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config)) {
            await(plane::isCoordinator, 30_000, "merged-role controller leader");
        }
    }

    @Test
    void servesWorkerMembershipOverTheEngineRpcTransport() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("rpc");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + raftAddress));
        config.getEngineConfig().getClusterConfig().getController().setRpcPort(freePort());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config);
                SeaTunnelQuorumController.ControllerRpc rpcServer =
                        SeaTunnelQuorumController.startRpc(config, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            String clusterId =
                    MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
            try (GrpcRpcClient client =
                    GrpcRpcClient.builder()
                            .setClusterId(clusterId)
                            .setCoordinatorDirectory(
                                    new StaticCoordinatorDirectory(
                                            true, "127.0.0.1:" + rpcServer.getPort()))
                            .build()) {
                HandshakeResponse handshake = client.handshake(rpcServer.getAddress());
                assertTrue(handshake.isAccepted());
                assertEquals("127.0.0.1:" + rpcServer.getPort(), handshake.getCoordinatorAddress());

                byte[] response =
                        client.call(
                                rpcServer.getAddress(),
                                MembershipRpc.REGISTER_WORKER,
                                0,
                                MembershipRpc.encodeRegisterWorkerRequest(
                                        "worker-1", "process-1", rpcServer.getAddress()));
                MembershipRpc.RegisterWorkerResponse registered =
                        MembershipRpc.decodeRegisterWorkerResponse(response);

                assertTrue(registered.isAccepted());
                assertTrue(registered.getEpoch() > 0);
                assertEquals("worker-1", registered.getWorkerId());
            }
        }
    }

    @Test
    void assemblesTheJobCoordinatorOfALeadingController() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("coordinator");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + raftAddress));
        config.getEngineConfig().getClusterConfig().getController().setRpcPort(freePort());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config);
                SeaTunnelQuorumController.ControllerRpc rpcServer =
                        SeaTunnelQuorumController.startRpc(config, plane)) {
            QuorumControllerNode node = rpcServer.getNode();
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            assertNotNull(node.getCoordinatorService());

            await(node::isMasterNode, 30_000, "coordinator role of the controller");
            await(
                    node.getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator on the controller");
            assertNotNull(node.getCheckpointService());
            assertNotNull(node.getCheckpointMonitorService());
        }
    }

    @Test
    void registersAWorkerProcessOverTheEngineRpcTransport() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("worker");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + raftAddress));
        config.getEngineConfig().getClusterConfig().getController().setRpcPort(freePort());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config);
                SeaTunnelQuorumController.ControllerRpc rpcServer =
                        SeaTunnelQuorumController.startRpc(config, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");
            try (QuorumWorkerMembership worker =
                    QuorumWorkerMembership.start(config, "127.0.0.1:0")) {
                assertTrue(worker.getEpoch() > 0);
                assertFalse(worker.isIsolated());
                assertEquals("127.0.0.1:0", worker.getWorkerAddress());
            }
        }
    }

    @Test
    void servesTheClientProtocolOverTheEngineRpcTransport() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("client");
        SeaTunnelConfig config =
                config(metadataDirectory, "1", ControllerVoter.parse("1@" + raftAddress));
        config.getEngineConfig().getClusterConfig().getController().setRpcPort(freePort());

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(config);
                SeaTunnelQuorumController.ControllerRpc rpcServer =
                        SeaTunnelQuorumController.startRpc(config, plane)) {
            await(plane::isCoordinator, 30_000, "controller leader");
            await(
                    rpcServer.getNode().getCoordinatorService()::isCoordinatorActive,
                    30_000,
                    "active coordinator on the controller");

            EngineClientConfig clientConfig = new EngineClientConfig();
            clientConfig.setClusterName("prod");
            clientConfig.setControllers(
                    Collections.singletonList("127.0.0.1:" + rpcServer.getPort()));
            try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                assertEquals("ping", client.printMessageToMaster("ping"));

                long jobId = client.getJobClient().getNewJobId();
                assertTrue(
                        jobId >= BlockIdAllocator.FIRST_ENGINE_ID,
                        "job id " + jobId + " must come from the quorum id space");
                long nextJobId = client.getJobClient().getNewJobId();
                assertEquals(jobId + 1, nextJobId);
                assertEquals(
                        JobStatus.UNKNOWABLE,
                        client.getJobClient().getJobProxy(jobId).getJobStatus());
            }
        }
    }

    private SeaTunnelConfig config(
            Path metadataDirectory, String nodeId, ControllerVoter... voters) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setClusterRole(EngineConfig.ClusterRole.MASTER);
        ClusterConfig cluster = engine.getClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setName("prod");
        cluster.setNodeId(nodeId);
        ControllerConfig controller = cluster.getController();
        controller.setVoters(Arrays.asList(voters));
        controller.setMetadataDirectory(metadataDirectory.toString());
        return config;
    }

    private static void await(BooleanSupplier condition, long timeoutMillis, String what) {
        long deadline = System.nanoTime() + timeoutMillis * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for " + what, e);
            }
        }
        throw new IllegalStateException("Timed out waiting for " + what);
    }

    private static int freePort() {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot allocate a free port", e);
        }
    }
}
