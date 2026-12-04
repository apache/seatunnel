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

import org.apache.seatunnel.engine.cluster.lease.WorkerLeaseConfig;
import org.apache.seatunnel.engine.cluster.metadata.MetadataDirectoryFormat;
import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Paths;
import java.util.List;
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

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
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
     * Evaluates leases often enough to fence before the worker's self-isolation window closes,
     * without spinning when the heartbeat interval is large.
     */
    private static long leaseExpiryInterval(ClusterWorkerConfig worker) {
        long interval =
                Math.min(worker.getHeartbeatIntervalMillis(), worker.getLeaseTimeoutMillis() / 4);
        return Math.max(100L, interval);
    }
}
