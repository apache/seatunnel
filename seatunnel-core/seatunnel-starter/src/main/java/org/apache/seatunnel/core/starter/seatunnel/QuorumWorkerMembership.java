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

import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.lease.SelfIsolationPolicy;
import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.rpc.GrpcRpcClient;
import org.apache.seatunnel.engine.rpc.HandshakeResponse;
import org.apache.seatunnel.engine.rpc.StaticCoordinatorDirectory;
import org.apache.seatunnel.engine.server.rpc.MembershipRpc;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Worker side of the quorum membership: discovery, registration and heartbeats.
 *
 * <p>The worker is deployed with the cluster's configuration, not with the cluster id the
 * controllers generated into their metadata directories, so it first learns the id with an empty
 * handshake against every controller in the voter list. It then registers through the coordinator
 * the handshake reported and renews the lease at the configured heartbeat interval.
 *
 * <p>Discovery is separate from registration because a worker has to know the cluster id before it
 * can start its own engine RPC listener, while the coordinator can only accept the registration
 * once that listener has bound its port. {@link #discover} learns the id, the caller binds the
 * listener and passes the advertised address to {@link #start}.
 *
 * <p>When the lease can no longer be renewed within the worker-side timeout, {@link
 * SelfIsolationPolicy} fires: the membership stops heartbeating and reports {@link #isIsolated()},
 * which is the signal for the data plane to stop its tasks before the coordinator fences the
 * worker. A rejected heartbeat that carries a newer epoch re-registers, so a worker that lost the
 * race to a restarted process rejoins with the current generation instead of using a stale one. A
 * rejection that carries this worker's own epoch means the coordinator has fenced it, which
 * isolates the worker at once.
 */
public final class QuorumWorkerMembership implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumWorkerMembership.class);
    private static final long SAFETY_MARGIN_MILLIS = 1_000L;

    private final GrpcRpcClient client;
    private final String clusterId;
    private final String workerId;
    private final String processInstanceId;
    private final String workerAddress;
    private final String controlPlaneAddress;
    private final long coordinatorGeneration;
    private final SelfIsolationPolicy isolationPolicy;
    private final ScheduledExecutorService scheduler;
    private final AtomicLong epoch = new AtomicLong(-1L);
    private final AtomicLong lastSuccessfulHeartbeatNanos = new AtomicLong(-1L);
    private volatile boolean isolated;
    private volatile Runnable isolationListener =
            () -> LOG.error("The worker isolated itself; no isolation listener is installed");

    private QuorumWorkerMembership(
            GrpcRpcClient client,
            String clusterId,
            String workerId,
            String processInstanceId,
            String workerAddress,
            String controlPlaneAddress,
            long coordinatorGeneration,
            SelfIsolationPolicy isolationPolicy,
            long heartbeatIntervalMillis) {
        this.client = client;
        this.clusterId = clusterId;
        this.workerId = workerId;
        this.processInstanceId = processInstanceId;
        this.workerAddress = workerAddress;
        this.controlPlaneAddress = controlPlaneAddress;
        this.coordinatorGeneration = coordinatorGeneration;
        this.isolationPolicy = isolationPolicy;
        this.scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "quorum-worker-heartbeat");
                            thread.setDaemon(true);
                            return thread;
                        });
        this.scheduler.scheduleAtFixedRate(
                this::heartbeat,
                heartbeatIntervalMillis,
                heartbeatIntervalMillis,
                TimeUnit.MILLISECONDS);
    }

    /**
     * Discovers the cluster id and the current coordinator without registering.
     *
     * <p>The returned discovery owns an open client; pass it to {@link #start}, which takes over
     * the client, or close it when the worker cannot start.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @return discovery result, owned by the caller
     * @throws Exception when no controller is reachable or none knows a ready coordinator
     */
    public static WorkerDiscovery discover(SeaTunnelConfig seaTunnelConfig) throws Exception {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            throw new IllegalStateException(
                    "A local-mode configuration has no quorum worker membership");
        }
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        if (clusterConfig.getBackend() != ClusterBackend.RAFT) {
            throw new IllegalStateException(
                    "cluster.backend is "
                            + clusterConfig.getBackend()
                            + "; worker membership over gRPC requires cluster.backend: raft");
        }
        ControllerConfig controller = clusterConfig.getController();
        if (controller.getVoters().isEmpty()) {
            throw new IllegalStateException(
                    "cluster.controller.voters is empty; a worker needs the controllers' engine "
                            + "RPC addresses to register");
        }

        GrpcRpcClient discovery = discoveryClient();
        try {
            String clusterId = null;
            String reachableAddress = null;
            for (ControllerVoter voter : controller.getVoters()) {
                String address = voter.getHost() + ":" + controller.getRpcPort();
                try {
                    clusterId = discovery.discoverClusterId(address);
                    reachableAddress = address;
                    break;
                } catch (ClusterException e) {
                    LOG.debug("Controller {} is not reachable for discovery: {}", address, e);
                }
            }
            if (clusterId == null || reachableAddress == null) {
                throw new ClusterException(
                        "No controller in cluster.controller.voters answered on the engine RPC "
                                + "port "
                                + controller.getRpcPort());
            }

            GrpcRpcClient probe =
                    GrpcRpcClient.builder()
                            .setClusterId(clusterId)
                            .setCoordinatorDirectory(new StaticCoordinatorDirectory(false, null))
                            .build();
            HandshakeResponse handshake;
            try {
                handshake = probe.handshake(reachableAddress);
            } finally {
                probe.close();
            }
            if (handshake.getCoordinatorAddress() == null) {
                throw new ClusterException(
                        "Controller "
                                + reachableAddress
                                + " knows no ready coordinator yet; retry registration once one "
                                + "is elected");
            }

            GrpcRpcClient client =
                    GrpcRpcClient.builder()
                            .setClusterId(clusterId)
                            .setCoordinatorDirectory(
                                    new StaticCoordinatorDirectory(
                                            true, handshake.getCoordinatorAddress()))
                            .build();
            return new WorkerDiscovery(
                    client,
                    clusterId,
                    handshake.getCoordinatorAddress(),
                    handshake.getGeneration(),
                    workerId(clusterConfig),
                    UUID.randomUUID().toString());
        } finally {
            discovery.close();
        }
    }

    /**
     * Registers this process and starts the heartbeat loop.
     *
     * <p>The discovery's client becomes owned by the membership and is closed with it.
     *
     * @param discovery result of {@link #discover}
     * @param workerAddress address peers use to reach this worker's engine RPC listener
     * @param seaTunnelConfig parsed engine configuration
     * @return the registered membership, owned by the caller
     */
    public static QuorumWorkerMembership start(
            WorkerDiscovery discovery, String workerAddress, SeaTunnelConfig seaTunnelConfig) {
        Objects.requireNonNull(discovery, "discovery");
        Objects.requireNonNull(workerAddress, "workerAddress");
        ClusterWorkerConfig worker =
                seaTunnelConfig.getEngineConfig().getClusterConfig().getWorker();
        WorkerLeaseConfig leaseConfig =
                new WorkerLeaseConfig(
                        worker.getLeaseTimeoutMillis(),
                        0.8d,
                        worker.getRpcFailureThreshold(),
                        SAFETY_MARGIN_MILLIS);
        QuorumWorkerMembership membership =
                new QuorumWorkerMembership(
                        discovery.getClient(),
                        discovery.getClusterId(),
                        discovery.getWorkerId(),
                        discovery.getProcessInstanceId(),
                        workerAddress,
                        discovery.getCoordinatorAddress(),
                        discovery.getGeneration(),
                        new SelfIsolationPolicy(leaseConfig),
                        worker.getHeartbeatIntervalMillis());
        try {
            membership.register();
        } catch (RuntimeException e) {
            membership.close();
            throw e;
        }
        return membership;
    }

    /**
     * Discovers and registers in one step.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @param workerAddress address peers use to reach this worker's engine RPC listener
     * @return the registered membership, owned by the caller
     * @throws Exception when discovery fails
     */
    public static QuorumWorkerMembership start(
            SeaTunnelConfig seaTunnelConfig, String workerAddress) throws Exception {
        WorkerDiscovery discovery = discover(seaTunnelConfig);
        try {
            return start(discovery, workerAddress, seaTunnelConfig);
        } catch (RuntimeException e) {
            discovery.close();
            throw e;
        }
    }

    private static GrpcRpcClient discoveryClient() {
        return GrpcRpcClient.builder()
                .setClusterId("")
                .setCoordinatorDirectory(new StaticCoordinatorDirectory(false, null))
                .build();
    }

    private static String workerId(ClusterConfig clusterConfig) throws Exception {
        String nodeId = clusterConfig.getNodeId();
        if (nodeId != null && !nodeId.trim().isEmpty()) {
            return nodeId;
        }
        return InetAddress.getLocalHost().getHostName() + "-worker";
    }

    private synchronized void register() {
        MembershipRpc.RegisterWorkerResponse registered =
                MembershipRpc.decodeRegisterWorkerResponse(
                        client.call(
                                controlPlaneAddress,
                                MembershipRpc.REGISTER_WORKER,
                                0,
                                MembershipRpc.encodeRegisterWorkerRequest(
                                        workerId, processInstanceId, workerAddress)));
        if (!registered.isAccepted()) {
            throw new ClusterException(
                    "Worker "
                            + workerId
                            + " was not registered: "
                            + registered.getRejectionReason());
        }
        epoch.set(registered.getEpoch());
        lastSuccessfulHeartbeatNanos.set(System.nanoTime());
        LOG.info(
                "Worker {} process {} registered at {} with epoch {}",
                workerId,
                processInstanceId,
                workerAddress,
                registered.getEpoch());
    }

    private void heartbeat() {
        if (isolated) {
            return;
        }
        long sentEpoch = epoch.get();
        try {
            MembershipRpc.HeartbeatResponse heartbeat =
                    MembershipRpc.decodeHeartbeatResponse(
                            client.call(
                                    controlPlaneAddress,
                                    MembershipRpc.WORKER_HEARTBEAT,
                                    0,
                                    MembershipRpc.encodeHeartbeatRequest(
                                            workerId, processInstanceId, sentEpoch)));
            if (heartbeat.isAccepted()) {
                lastSuccessfulHeartbeatNanos.set(System.nanoTime());
                return;
            }
            if (heartbeat.getCurrentEpoch() > sentEpoch) {
                // A restarted process took this worker id; register again to learn its epoch.
                register();
                return;
            }
            LOG.warn(
                    "Heartbeat rejected for worker {} epoch {}: {}",
                    workerId,
                    sentEpoch,
                    heartbeat.getRejectionReason());
            if (sentEpoch >= 0 && heartbeat.getCurrentEpoch() == sentEpoch) {
                // The coordinator knows this registration and still rejects it, so its lease can
                // never be renewed again and its tasks may already have replacements.
                isolate();
            }
        } catch (Exception e) {
            if (isolationPolicy.shouldIsolate(
                    System.nanoTime(), lastSuccessfulHeartbeatNanos.get())) {
                LOG.error(
                        "Worker {} could not renew its lease within {} ms and isolates itself; "
                                + "stopping its tasks before the coordinator fences it",
                        workerId,
                        isolationPolicy.isolationTimeoutMillis(),
                        e);
                isolate();
            } else {
                LOG.warn("Heartbeat for worker {} failed: {}", workerId, e.getMessage());
            }
        }
    }

    private void isolate() {
        isolated = true;
        scheduler.shutdown();
        try {
            isolationListener.run();
        } catch (RuntimeException listenerFailure) {
            LOG.warn(
                    "The isolation listener of worker {} failed; its tasks may still run",
                    workerId,
                    listenerFailure);
        }
    }

    /** @return registered epoch, or {@code -1} before registration */
    public long getEpoch() {
        return epoch.get();
    }

    /** @return whether the worker isolated itself and the data plane must stop */
    public boolean isIsolated() {
        return isolated;
    }

    /**
     * Installs the action that stops the data plane when the lease cannot be renewed.
     *
     * <p>It runs on the heartbeat thread once, after the heartbeat loop has stopped. An exception
     * is logged and swallowed so it cannot hide the isolation itself.
     *
     * @param isolationListener callback that cancels local tasks, or {@code null} to only log
     */
    public void setIsolationListener(Runnable isolationListener) {
        this.isolationListener =
                isolationListener == null
                        ? () ->
                                LOG.error(
                                        "The worker isolated itself; no isolation listener is "
                                                + "installed")
                        : isolationListener;
    }

    /** @return cluster id the controllers report in their handshakes */
    public String getClusterId() {
        return clusterId;
    }

    /** @return coordinator the worker registered with */
    public String getCoordinatorAddress() {
        return controlPlaneAddress;
    }

    /** @return coordinator generation observed during discovery */
    public long getCoordinatorGeneration() {
        return coordinatorGeneration;
    }

    /** @return stable worker identity */
    public String getWorkerId() {
        return workerId;
    }

    /** @return address this worker registered with */
    public String getWorkerAddress() {
        return workerAddress;
    }

    /** @return client that follows the coordinator; closed with this membership */
    public GrpcRpcClient getClient() {
        return client;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        client.close();
    }

    /**
     * Result of {@link #discover}: everything a worker needs before it registers.
     *
     * <p>The cluster id is needed to start the worker's own engine RPC listener, and the
     * coordinator address and generation are needed to send reports.
     */
    public static final class WorkerDiscovery implements AutoCloseable {

        private final GrpcRpcClient client;
        private final String clusterId;
        private final String coordinatorAddress;
        private final long generation;
        private final String workerId;
        private final String processInstanceId;
        private boolean handedOver;

        private WorkerDiscovery(
                GrpcRpcClient client,
                String clusterId,
                String coordinatorAddress,
                long generation,
                String workerId,
                String processInstanceId) {
            this.client = client;
            this.clusterId = clusterId;
            this.coordinatorAddress = coordinatorAddress;
            this.generation = generation;
            this.workerId = workerId;
            this.processInstanceId = processInstanceId;
        }

        public String getClusterId() {
            return clusterId;
        }

        public String getCoordinatorAddress() {
            return coordinatorAddress;
        }

        public long getGeneration() {
            return generation;
        }

        public String getWorkerId() {
            return workerId;
        }

        public String getProcessInstanceId() {
            return processInstanceId;
        }

        GrpcRpcClient getClient() {
            handedOver = true;
            return client;
        }

        /**
         * Closes the client when it has not been handed to a membership.
         *
         * <p>After a successful {@link #start} the membership owns the client, so closing the
         * discovery again is a no-op.
         */
        @Override
        public void close() {
            if (!handedOver) {
                handedOver = true;
                client.close();
            }
        }
    }
}
