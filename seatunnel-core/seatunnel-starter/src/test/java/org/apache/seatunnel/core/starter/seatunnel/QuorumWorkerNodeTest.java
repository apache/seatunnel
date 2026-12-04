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

import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.GrpcRpcServer;
import org.apache.seatunnel.engine.rpc.HandshakeResponse;
import org.apache.seatunnel.engine.rpc.StaticCoordinatorDirectory;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.rpc.TaskRpc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Collections;
import java.util.function.BooleanSupplier;

class QuorumWorkerNodeTest {

    @TempDir Path tempDir;

    @Test
    void startsAWorkerWithoutHazelcastAndServesTaskRpc() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("worker-node");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));

        try (RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
                GrpcRpcServer controllerRpc =
                        SeaTunnelQuorumController.startRpc(controllerConfig, plane)) {
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
            try (QuorumWorkerNode node = QuorumWorkerNode.start(workerConfig)) {
                Assertions.assertTrue(node.isRunning());
                Assertions.assertTrue(node.getEpoch() > 0);
                Assertions.assertFalse(node.isIsolated());
                Assertions.assertTrue(node.getWorkerAddress().startsWith("127.0.0.1:"));
                Assertions.assertEquals(-1, node.getHttpPort());
                Assertions.assertNotNull(node.getSlotService());
                Assertions.assertNotNull(node.getTaskExecutionService());
                Assertions.assertNull(node.getTaskExecutionService().getNodeEngine());
                Assertions.assertFalse(node.taskIsEnded(new TaskGroupLocation(1L, 1, 1L)));

                String clusterId =
                        MetadataDirectoryFormat.readClusterId(metadataDirectory).orElseThrow();
                try (GrpcRpcClient client =
                        GrpcRpcClient.builder()
                                .setClusterId(clusterId)
                                .setCoordinatorDirectory(
                                        new StaticCoordinatorDirectory(false, null))
                                .build()) {
                    HandshakeResponse handshake = client.handshake(node.getWorkerAddress());
                    Assertions.assertTrue(handshake.isAccepted());

                    byte[] response =
                            client.call(
                                    node.getWorkerAddress(),
                                    TaskRpc.TASK_GROUP_EXECUTING,
                                    0,
                                    TaskRpc.encodeTaskGroupExecutingRequest(
                                            new TaskGroupLocation(1L, 1, 1L)));
                    Assertions.assertFalse(TaskRpc.decodeBooleanResponse(response));
                }
            }
        }
    }

    @Test
    void isolatesAndStopsWhenTheLeaseCannotBeRenewed() throws Exception {
        String raftAddress = "127.0.0.1:" + freePort();
        Path metadataDirectory = tempDir.resolve("isolation");
        SeaTunnelConfig controllerConfig =
                controllerConfig(metadataDirectory, ControllerVoter.parse("1@" + raftAddress));
        controllerConfig
                .getEngineConfig()
                .getClusterConfig()
                .getController()
                .setElectionTimeoutMillis(100L);

        RatisControlPlane plane = SeaTunnelQuorumController.start(controllerConfig);
        GrpcRpcServer controllerRpc = null;
        QuorumWorkerNode node = null;
        try {
            controllerRpc = SeaTunnelQuorumController.startRpc(controllerConfig, plane);
            await(plane.server()::isLeaderReady, 30_000, "ready leader");

            SeaTunnelConfig workerConfig = workerConfig(controllerConfig);
            ClusterWorkerConfig worker =
                    workerConfig.getEngineConfig().getClusterConfig().getWorker();
            worker.setHeartbeatIntervalMillis(100L);
            worker.setLeaseTimeoutMillis(600L);
            node = QuorumWorkerNode.start(workerConfig);

            // Stop the controller's RPC surface so every heartbeat fails from now on.
            controllerRpc.close();
            controllerRpc = null;
            plane.close();
            plane = null;

            QuorumWorkerNode startedNode = node;
            await(startedNode::isIsolated, 20_000, "worker isolation");
            Assertions.assertFalse(startedNode.isRunning());
        } finally {
            if (node != null) {
                node.close();
            }
            if (controllerRpc != null) {
                controllerRpc.close();
            }
            if (plane != null) {
                plane.close();
            }
        }
    }

    @Test
    void refusesAMasterOnlyRole() {
        SeaTunnelConfig config =
                controllerConfig(
                        tempDir.resolve("master-only"),
                        ControllerVoter.parse("1@127.0.0.1:" + freePort()));

        IllegalStateException failure =
                Assertions.assertThrows(
                        IllegalStateException.class, () -> QuorumWorkerNode.start(config));

        Assertions.assertTrue(failure.getMessage().contains("master-only"));
    }

    private SeaTunnelConfig controllerConfig(Path metadataDirectory, ControllerVoter voter) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setClusterRole(EngineConfig.ClusterRole.MASTER);
        ClusterConfig cluster = engine.getClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setName("worker-node-test");
        cluster.setNodeId("1");
        ControllerConfig controller = cluster.getController();
        controller.setVoters(Collections.singletonList(voter));
        controller.setMetadataDirectory(metadataDirectory.toString());
        controller.setRpcPort(freePort());
        return config;
    }

    private SeaTunnelConfig workerConfig(SeaTunnelConfig controllerConfig) {
        SeaTunnelConfig config = new SeaTunnelConfig();
        EngineConfig engine = config.getEngineConfig();
        engine.setMode(ExecutionMode.CLUSTER);
        engine.setClusterRole(EngineConfig.ClusterRole.WORKER);
        ClusterConfig cluster = engine.getClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setName(controllerConfig.getEngineConfig().getClusterConfig().getName());
        cluster.setNodeId("worker-1");
        ControllerConfig source =
                controllerConfig.getEngineConfig().getClusterConfig().getController();
        ControllerConfig controller = cluster.getController();
        controller.setVoters(source.getVoters());
        controller.setRpcPort(source.getRpcPort());
        ClusterWorkerConfig worker = cluster.getWorker();
        worker.setHost("127.0.0.1");
        worker.setRpcPort(0);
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
