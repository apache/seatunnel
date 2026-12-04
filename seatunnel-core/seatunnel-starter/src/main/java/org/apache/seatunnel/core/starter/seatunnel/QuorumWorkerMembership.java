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
 * <p>When the lease can no longer be renewed within the worker-side timeout, {@link
 * SelfIsolationPolicy} fires: the membership stops heartbeating and reports {@link #isIsolated()},
 * which is the signal for the data plane to stop its tasks before the coordinator fences the
 * worker. A rejected heartbeat that carries a newer epoch re-registers, so a worker that lost the
 * race to a restarted process rejoins with the current generation instead of using a stale one.
 */
public final class QuorumWorkerMembership implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumWorkerMembership.class);
    private static final long SAFETY_MARGIN_MILLIS = 1_000L;

    private final GrpcRpcClient client;
    private final String workerId;
    private final String processInstanceId;
    private final String controlPlaneAddress;
    private final SelfIsolationPolicy isolationPolicy;
    private final ScheduledExecutorService scheduler;
    private final AtomicLong epoch = new AtomicLong(-1L);
    private final AtomicLong lastSuccessfulHeartbeatNanos = new AtomicLong(-1L);
    private volatile boolean isolated;

    private QuorumWorkerMembership(
            GrpcRpcClient client,
            String workerId,
            String processInstanceId,
            String controlPlaneAddress,
            SelfIsolationPolicy isolationPolicy,
            long heartbeatIntervalMillis) {
        this.client = client;
        this.workerId = workerId;
        this.processInstanceId = processInstanceId;
        this.controlPlaneAddress = controlPlaneAddress;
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
     * Discovers the coordinator, registers this process and starts the heartbeat loop.
     *
     * @param seaTunnelConfig parsed engine configuration
     * @return the registered membership, owned by the caller
     * @throws Exception when no controller is reachable or the registration is rejected
     */
    public static QuorumWorkerMembership start(SeaTunnelConfig seaTunnelConfig) throws Exception {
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
            ClusterWorkerConfig worker = clusterConfig.getWorker();
            WorkerLeaseConfig leaseConfig =
                    new WorkerLeaseConfig(
                            worker.getLeaseTimeoutMillis(),
                            0.8d,
                            worker.getRpcFailureThreshold(),
                            SAFETY_MARGIN_MILLIS);
            QuorumWorkerMembership membership =
                    new QuorumWorkerMembership(
                            client,
                            workerId(clusterConfig),
                            UUID.randomUUID().toString(),
                            handshake.getCoordinatorAddress(),
                            new SelfIsolationPolicy(leaseConfig),
                            worker.getHeartbeatIntervalMillis());
            membership.register();
            return membership;
        } finally {
            discovery.close();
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
                                        workerId, processInstanceId, controlPlaneAddress)));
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
                "Worker {} process {} registered with epoch {}",
                workerId,
                processInstanceId,
                registered.getEpoch());
    }

    private void heartbeat() {
        if (isolated) {
            return;
        }
        try {
            MembershipRpc.HeartbeatResponse heartbeat =
                    MembershipRpc.decodeHeartbeatResponse(
                            client.call(
                                    controlPlaneAddress,
                                    MembershipRpc.WORKER_HEARTBEAT,
                                    0,
                                    MembershipRpc.encodeHeartbeatRequest(
                                            workerId, processInstanceId, epoch.get())));
            if (heartbeat.isAccepted()) {
                lastSuccessfulHeartbeatNanos.set(System.nanoTime());
                return;
            }
            if (heartbeat.getCurrentEpoch() > epoch.get()) {
                // A restarted process took this worker id; register again to learn its epoch.
                register();
                return;
            }
            LOG.warn(
                    "Heartbeat rejected for worker {} epoch {}: {}",
                    workerId,
                    epoch.get(),
                    heartbeat.getRejectionReason());
        } catch (Exception e) {
            if (isolationPolicy.shouldIsolate(
                    System.nanoTime(), lastSuccessfulHeartbeatNanos.get())) {
                isolated = true;
                scheduler.shutdown();
                LOG.error(
                        "Worker {} could not renew its lease within {} ms and isolates itself; "
                                + "stop its tasks before the coordinator fences it",
                        workerId,
                        isolationPolicy.isolationTimeoutMillis(),
                        e);
            } else {
                LOG.warn("Heartbeat for worker {} failed: {}", workerId, e.getMessage());
            }
        }
    }

    /** @return registered epoch, or {@code -1} before registration */
    public long getEpoch() {
        return epoch.get();
    }

    /** @return whether the worker-side timeout fired and the data plane must stop */
    public boolean isIsolated() {
        return isolated;
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        client.close();
    }
}
