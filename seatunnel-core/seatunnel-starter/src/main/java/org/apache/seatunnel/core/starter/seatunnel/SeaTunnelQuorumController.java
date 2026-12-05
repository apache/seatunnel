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

import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
import org.apache.seatunnel.engine.cluster.raft.RatisCoordinatorDirectory;
import org.apache.seatunnel.engine.cluster.rpc.InMemoryRpcDispatcher;
import org.apache.seatunnel.engine.common.config.ClusterConfigurationValidator;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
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
import org.apache.seatunnel.engine.rpc.NodeRole;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.JettyService;
import org.apache.seatunnel.engine.server.event.JobEventProcessor;
import org.apache.seatunnel.engine.server.resourcemanager.QuorumResourceManager;
import org.apache.seatunnel.engine.server.rpc.CheckpointRpcService;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpc;
import org.apache.seatunnel.engine.server.rpc.CoordinatorRpcService;
import org.apache.seatunnel.engine.server.rpc.GrpcWorkerRpcTransport;
import org.apache.seatunnel.engine.server.rpc.MembershipRpc;
import org.apache.seatunnel.engine.server.rpc.MembershipRpcService;
import org.apache.seatunnel.engine.server.rpc.TaskRpcService;
import org.apache.seatunnel.engine.server.runtime.QuorumCoordinatorRuntime;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.nio.file.Paths;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

/**
 * Runs one embedded quorum controller as its own process.
 *
 * <p>The controller owns the replicated metadata log, elects the coordinator and fences expired
 * workers. It does not execute data-plane tasks: controllers and workers are separate processes
 * under the quorum control plane, so this entry point is what a master node becomes once {@code
 * cluster.backend: raft} is selected.
 *
 * <p>Usage: {@code seatunnel-quorum-controller.sh [-c config/seatunnel.yaml]}.
 */
public class SeaTunnelQuorumController {

    private static final Logger LOG = LoggerFactory.getLogger(SeaTunnelQuorumController.class);

    private static final long DEFAULT_SAFETY_MARGIN_MILLIS = 1_000L;
    private static final int DEFAULT_ID_BLOCK_SIZE = 10_000;

    public static void main(String[] args) {
        try {
            run();
        } catch (IllegalArgumentException | IllegalStateException e) {
            System.err.println("Quorum controller cannot start: " + e.getMessage());
            System.exit(1);
        } catch (Exception e) {
            System.err.println("Quorum controller failed: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void run() throws Exception {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        RatisControlPlane plane = start(seaTunnelConfig);
        ControllerRpc rpc = startRpc(seaTunnelConfig, plane);

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    rpc.close();
                                    plane.close();
                                    stopped.countDown();
                                },
                                "seatunnel-quorum-controller-shutdown"));
        stopped.await();
        LOG.info("Quorum controller stopped");
    }

    /**
     * Validates the quorum configuration and starts one controller.
     *
     * <p>Exposed for tests; the process entry point adds the shutdown hook and waits.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @return the started controller, owned by the caller
     * @throws Exception when the configuration is not a runnable quorum controller
     */
    static RatisControlPlane start(SeaTunnelConfig seaTunnelConfig) throws Exception {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            throw new IllegalStateException(
                    "A local-mode configuration cannot run a quorum controller; run this script "
                            + "with the cluster seatunnel.yaml");
        }
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        if (clusterConfig.getBackend() != ClusterBackend.RAFT) {
            throw new IllegalStateException(
                    "cluster.backend is "
                            + clusterConfig.getBackend()
                            + "; set cluster.backend: raft to run a quorum controller");
        }
        if (engineConfig.getClusterRole() == EngineConfig.ClusterRole.WORKER) {
            throw new IllegalStateException(
                    "A worker-only role cannot run a controller; use role master or "
                            + "master_and_worker on a single-node cluster");
        }
        // This process only replicates metadata, so it is a controller. Stating that explicitly
        // also satisfies the multi-controller rule that refuses a merged master-and-worker role.
        engineConfig.setClusterRole(EngineConfig.ClusterRole.MASTER);
        ClusterConfigurationValidator.validate(engineConfig);

        String nodeId = clusterConfig.getNodeId();
        if (nodeId == null || nodeId.trim().isEmpty()) {
            throw new IllegalStateException(
                    "cluster.node-id is required: it selects this node in "
                            + "cluster.controller.voters");
        }
        ControllerConfig controller = clusterConfig.getController();
        ControllerVoter self = controller.voter(nodeId);
        if (self == null) {
            throw new IllegalStateException(
                    "cluster.node-id '" + nodeId + "' is not listed in cluster.controller.voters");
        }
        String metadataDirectory = controller.getMetadataDirectory();
        if (metadataDirectory == null || metadataDirectory.trim().isEmpty()) {
            throw new IllegalStateException(
                    "cluster.controller.metadata-dir is required for a controller node");
        }
        List<ControllerVoter> voters = controller.getVoters();
        if (voters.size() > 1
                && !MetadataDirectoryFormat.readClusterId(Paths.get(metadataDirectory))
                        .isPresent()) {
            // Two controllers that each auto-format generate different cluster ids and can never
            // form one Raft group, so the multi-controller installation is refused up front.
            throw new IllegalStateException(
                    "Metadata directory "
                            + metadataDirectory
                            + " is not initialized. A multi-controller cluster must share one "
                            + "cluster id: run seatunnel-metadata.sh format --metadata-dir <dir> "
                            + "--cluster-name "
                            + clusterConfig.getName()
                            + " --cluster-id <uuid> on every controller, using the same id");
        }

        ClusterWorkerConfig worker = clusterConfig.getWorker();
        WorkerLeaseConfig leaseConfig =
                new WorkerLeaseConfig(
                        worker.getLeaseTimeoutMillis(),
                        0.8d,
                        worker.getRpcFailureThreshold(),
                        DEFAULT_SAFETY_MARGIN_MILLIS);

        RatisControlPlane.Builder builder =
                RatisControlPlane.newBuilder()
                        .setServerId(nodeId)
                        .setMetadataDirectory(Paths.get(metadataDirectory).toFile())
                        .setClusterName(clusterConfig.getName())
                        .setLeaseConfig(leaseConfig)
                        .setIdBlockSize(DEFAULT_ID_BLOCK_SIZE)
                        .setLeaseExpiryIntervalMillis(leaseExpiryInterval(worker));
        for (ControllerVoter voter : voters) {
            builder.addPeer(voter.getId(), voter.address());
        }

        RatisControlPlane plane;
        try {
            plane = builder.start();
        } catch (Exception e) {
            throw new IllegalStateException(e.getMessage(), e);
        }

        LOG.info(
                "Quorum controller {} started on {} with {} voter(s); metadata directory {}",
                nodeId,
                self.address(),
                voters.size(),
                metadataDirectory);
        LOG.info(
                "Waiting to be elected leader; controller group {}",
                plane.server().getGroupId().getUuid());
        return plane;
    }

    /**
     * Starts the engine RPC listener of one controller.
     *
     * <p>Raft replicates metadata between controllers on the voter port; this listener is the
     * separate surface workers and clients call. The membership methods and the whole coordinator
     * surface are marked as requiring the coordinator, so a follower answers them with a redirect
     * to the leader instead of running the handler against local memory.
     *
     * <p>The listener also hosts the controller's {@link QuorumControllerNode}: worker metric
     * snapshots and job events reported to the leader land in it.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @param plane controller that already owns the metadata log
     * @return the started listener and its node, owned by the caller
     */
    static ControllerRpc startRpc(SeaTunnelConfig seaTunnelConfig, RatisControlPlane plane) {
        return startRpc(seaTunnelConfig, plane, null);
    }

    /**
     * Starts the listener with a caller-supplied event processor.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @param plane controller that already owns the metadata log
     * @param eventProcessor processor for reported job events, or {@code null} to load the
     *     process's handlers
     * @return the started listener and its node, owned by the caller
     */
    static ControllerRpc startRpc(
            SeaTunnelConfig seaTunnelConfig,
            RatisControlPlane plane,
            EventProcessor eventProcessor) {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        ControllerConfig controller = clusterConfig.getController();
        String metadataDirectory = controller.getMetadataDirectory();
        ControllerVoter self = controller.voter(clusterConfig.getNodeId());
        if (self == null || metadataDirectory == null || metadataDirectory.trim().isEmpty()) {
            throw new IllegalStateException(
                    "A controller needs cluster.node-id in cluster.controller.voters and "
                            + "cluster.controller.metadata-dir before it can serve RPC");
        }

        String clusterId =
                MetadataDirectoryFormat.readClusterId(Paths.get(metadataDirectory))
                        .orElseGet(() -> plane.server().getGroupId().getUuid().toString());
        RatisCoordinatorDirectory directory =
                new RatisCoordinatorDirectory(plane.server(), controller.getRpcPort());
        InMemoryRpcDispatcher dispatcher = new InMemoryRpcDispatcher();
        MembershipRpcService.register(dispatcher, plane.coordinator());

        GrpcRpcClient workerClient = null;
        GrpcWorkerRpcTransport workerTransport = null;
        QuorumControllerNode node = null;
        JettyService jettyService = null;
        GrpcRpcServer rpcServer;
        try {
            workerClient =
                    GrpcRpcClient.builder()
                            .setClusterId(clusterId)
                            .setRole(NodeRole.CONTROLLER)
                            .setCoordinatorDirectory(directory)
                            .build();
            workerTransport =
                    new GrpcWorkerRpcTransport(workerClient, () -> plane.coordinator().epoch());
            EventProcessor processor =
                    eventProcessor == null
                            ? new JobEventProcessor(
                                    EventProcessor.loadEventHandlers(
                                            Thread.currentThread().getContextClassLoader()))
                            : eventProcessor;
            node =
                    QuorumControllerNode.create(
                            seaTunnelConfig, processor, plane.coordinator()::isCoordinator);
            Address coordinatorAddress;
            try {
                coordinatorAddress = new Address(self.getHost(), controller.getRpcPort());
            } catch (UnknownHostException e) {
                throw new IllegalStateException(
                        "Cannot resolve the host of controller " + clusterConfig.getNodeId(), e);
            }
            GrpcWorkerRpcTransport transport = workerTransport;
            GrpcRpcClient agentClient = workerClient;
            QuorumCoordinatorRuntime coordinatorRuntime =
                    new QuorumCoordinatorRuntime(
                            plane.coordinator().membership(),
                            coordinatorAddress,
                            plane.coordinator().idGenerator(),
                            transport,
                            node.getEngineContext().getStateStores());
            node.attachCoordinatorService(
                    new CoordinatorService(
                            coordinatorRuntime,
                            node,
                            node.getEngineContext(),
                            engineConfig,
                            () ->
                                    new QuorumResourceManager(
                                            engineConfig,
                                            plane.coordinator().membership(),
                                            transport,
                                            agentClient,
                                            () -> plane.coordinator().epoch(),
                                            () ->
                                                    coordinatorAddress.getHost()
                                                            + ":"
                                                            + coordinatorAddress.getPort())));
            CoordinatorRpcService.register(dispatcher, node);
            // Workers report state and locate each other's task groups through the coordinator,
            // and the checkpoint coordinator receives the reports tasks send to the master.
            TaskRpcService.registerCoordinatorMethods(dispatcher, node);
            CheckpointRpcService.register(dispatcher, node);
            if (engineConfig.getHttpConfig().isEnabled()
                    || engineConfig.getHttpConfig().isEnableHttps()) {
                jettyService =
                        new JettyService(
                                new QuorumRestNodeContext(
                                        node,
                                        seaTunnelConfig,
                                        coordinatorAddress,
                                        directory,
                                        workerClient,
                                        plane.coordinator().idGenerator(),
                                        plane.coordinator().membership(),
                                        () -> plane.coordinator().epoch()),
                                seaTunnelConfig);
                jettyService.createJettyServer();
                node.setHttpPort(jettyService.getHttpPort());
            }
            rpcServer =
                    GrpcRpcServer.builder()
                            .setClusterId(clusterId)
                            .setHost(self.getHost())
                            .setPort(controller.getRpcPort())
                            .setRole(NodeRole.CONTROLLER)
                            .setWorkerMode(
                                    engineConfig.getWorkerMode().name().toLowerCase(Locale.ROOT))
                            .setRegistry(dispatcher)
                            .setCoordinatorDirectory(directory)
                            .setRequiresCoordinator(
                                    method ->
                                            method.equals(MembershipRpc.REGISTER_WORKER)
                                                    || method.equals(MembershipRpc.WORKER_HEARTBEAT)
                                                    || CoordinatorRpc.requiresCoordinator(method))
                            .setGeneration(directory::generation)
                            .build();
        } catch (RuntimeException e) {
            if (jettyService != null) {
                try {
                    jettyService.shutdownJettyServer();
                } catch (Exception ignored) {
                    // The failure that brought us here is the one worth reporting.
                }
            }
            if (node != null) {
                node.close();
            }
            if (workerTransport != null) {
                workerTransport.close();
            }
            if (workerClient != null) {
                workerClient.close();
            }
            throw e;
        }
        LOG.info(
                "Quorum controller {} serves engine RPC on {}:{}",
                clusterConfig.getNodeId(),
                self.getHost(),
                controller.getRpcPort());
        return new ControllerRpc(rpcServer, node, workerTransport, workerClient, jettyService);
    }

    /**
     * Engine RPC surface and node of one controller, closed together.
     *
     * <p>The listener and the node depend on each other: the listener dispatches into the node, and
     * the node holds the state the listener's handlers write. Closing them in one place keeps a
     * controller from leaving either behind.
     */
    static final class ControllerRpc implements AutoCloseable {

        private final GrpcRpcServer server;
        private final QuorumControllerNode node;
        private final GrpcWorkerRpcTransport workerTransport;
        private final GrpcRpcClient workerClient;
        private final JettyService jettyService;

        private ControllerRpc(
                GrpcRpcServer server,
                QuorumControllerNode node,
                GrpcWorkerRpcTransport workerTransport,
                GrpcRpcClient workerClient,
                JettyService jettyService) {
            this.server = server;
            this.node = node;
            this.workerTransport = workerTransport;
            this.workerClient = workerClient;
            this.jettyService = jettyService;
        }

        /** @return the engine RPC listener */
        public GrpcRpcServer getServer() {
            return server;
        }

        /** @return the controller node the listener serves */
        public QuorumControllerNode getNode() {
            return node;
        }

        /** @return the port the engine RPC listener bound */
        public int getPort() {
            return server.getPort();
        }

        /** @return the advertised address of the engine RPC listener */
        public String getAddress() {
            return server.getAddress();
        }

        @Override
        public void close() {
            if (jettyService != null) {
                jettyService.shutdownJettyServer();
            }
            server.close();
            node.close();
            workerTransport.close();
            workerClient.close();
        }
    }

    /**
     * Evaluates leases often enough to fence before the worker's self-isolation window closes,
     * without spinning when the heartbeat interval is large.
     */
    private static long leaseExpiryInterval(ClusterWorkerConfig worker) {
        long interval =
                Math.min(worker.getHeartbeatIntervalMillis(), worker.getLeaseTimeoutMillis() / 4);
        return Math.max(100L, interval);
    }
}
