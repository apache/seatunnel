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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ClusterWorkerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.runtime.ControlPlaneCapabilities;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;

import java.util.HashSet;
import java.util.Set;

/**
 * Rejects cluster configurations the selected control plane cannot honour.
 *
 * <p>The check uses control-plane capabilities rather than its concrete type, so adding another
 * backend does not change this class. Startup fails loudly instead of silently falling back:
 * running a cluster in shared mode after an operator asked for dedicated workers would hide that
 * jobs are not isolated, and running a controller without its voter list or metadata directory
 * would fail later with a less actionable error.
 */
public final class ClusterConfigurationValidator {
    private ClusterConfigurationValidator() {}

    /**
     * Validates the engine configuration before any cluster member starts.
     *
     * <p>Local mode runs a single process, does not read {@code worker-mode}, and performs no
     * worker provisioning, so it is never rejected here.
     *
     * @param engineConfig parsed engine configuration
     * @throws IllegalStateException when the configuration cannot be served by the backend
     */
    public static void validate(EngineConfig engineConfig) {
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            return;
        }
        validateQuorumConfig(engineConfig);
        if (engineConfig.getWorkerMode() != WorkerMode.DEDICATED) {
            return;
        }
        ControlPlaneCapabilities capabilities = engineConfig.getClusterConfig().capabilities();
        if (!capabilities.supportsDedicatedWorkers()) {
            throw new IllegalStateException(
                    "worker-mode=dedicated requires a control plane that can launch workers for a "
                            + "single job, but the "
                            + capabilities.name()
                            + " control plane provides only shared workers. "
                            + "Set seatunnel.engine.worker-mode to shared, or select the Raft "
                            + "control plane.");
        }
    }

    /**
     * Rejects starting a Hazelcast member when the quorum control plane is selected.
     *
     * <p>The quorum control plane runs in controller and worker processes assembled by the starter,
     * not in a Hazelcast member. A Hazelcast member started with {@code cluster.backend=raft} would
     * silently serve a second, unreplicated control plane, so it is refused.
     *
     * @param engineConfig parsed engine configuration
     * @throws IllegalStateException when the quorum control plane is selected
     */
    public static void requireRuntimeSupport(EngineConfig engineConfig) {
        if (engineConfig.getMode() == ExecutionMode.LOCAL) {
            return;
        }
        if (engineConfig.getClusterConfig().getBackend() == ClusterBackend.RAFT) {
            throw new IllegalStateException(
                    "cluster.backend=raft does not start a Hazelcast member. Start controller and "
                            + "worker processes with seatunnel-cluster.sh (its role flags select the "
                            + "quorum component), seatunnel-quorum-controller.sh or "
                            + "seatunnel-quorum-worker.sh; set cluster.backend=hazelcast only to "
                            + "keep the Hazelcast control plane.");
        }
    }

    /**
     * Checks the quorum section when the Raft control plane is selected.
     *
     * <p>The Hazelcast backend ignores this section, so an existing deployment that already has
     * unrelated keys under {@code cluster} is not affected.
     *
     * @param engineConfig parsed engine configuration
     */
    private static void validateQuorumConfig(EngineConfig engineConfig) {
        ClusterConfig clusterConfig = engineConfig.getClusterConfig();
        if (clusterConfig.getBackend() != ClusterBackend.RAFT) {
            return;
        }
        ControllerConfig controller = clusterConfig.getController();
        if (controller.getVoters().isEmpty()) {
            throw new IllegalStateException(
                    "cluster.backend=raft requires cluster.controller.voters; list every voting "
                            + "controller as id@host:port. If this installation used the "
                            + "Hazelcast control plane before, either add "
                            + "cluster.backend: hazelcast to seatunnel.yaml to keep it, or run "
                            + "seatunnel-config-convert.sh --input hazelcast.yaml "
                            + "--metadata-dir <dir> to translate the Hazelcast members into "
                            + "controller voters.");
        }
        Set<String> ids = new HashSet<>();
        Set<String> addresses = new HashSet<>();
        for (ControllerVoter voter : controller.getVoters()) {
            if (!ids.add(voter.getId())) {
                throw new IllegalStateException(
                        "Duplicate controller voter id '"
                                + voter.getId()
                                + "' in cluster.controller.voters");
            }
            if (!addresses.add(voter.address())) {
                throw new IllegalStateException(
                        "Duplicate controller voter address '"
                                + voter.address()
                                + "' in cluster.controller.voters");
            }
        }

        EngineConfig.ClusterRole role = engineConfig.getClusterRole();
        if (role != EngineConfig.ClusterRole.WORKER) {
            String nodeId = clusterConfig.getNodeId();
            if (nodeId == null || nodeId.trim().isEmpty()) {
                throw new IllegalStateException(
                        "A controller node under cluster.backend=raft requires cluster.node-id");
            }
            if (controller.voter(nodeId) == null) {
                throw new IllegalStateException(
                        "cluster.node-id '"
                                + nodeId
                                + "' is not listed in cluster.controller.voters");
            }
            if (controller.getMetadataDirectory() == null
                    || controller.getMetadataDirectory().trim().isEmpty()) {
                throw new IllegalStateException(
                        "A controller node under cluster.backend=raft requires "
                                + "cluster.controller.metadata-dir");
            }
            if (role == EngineConfig.ClusterRole.MASTER_AND_WORKER
                    && controller.getVoters().size() > 1) {
                throw new IllegalStateException(
                        "cluster.backend=raft with more than one controller does not support "
                                + "role=master_and_worker: a data-plane stall on a combined node "
                                + "causes repeated leader elections. Run controllers and workers "
                                + "as separate processes, or keep cluster.backend=hazelcast for a "
                                + "hybrid cluster.");
            }
        }

        ClusterWorkerConfig worker = clusterConfig.getWorker();
        if (worker.getHeartbeatIntervalMillis() >= worker.getLeaseTimeoutMillis()) {
            throw new IllegalStateException(
                    "cluster.worker.heartbeat-interval ("
                            + worker.getHeartbeatIntervalMillis()
                            + "ms) must be shorter than cluster.worker.lease-timeout ("
                            + worker.getLeaseTimeoutMillis()
                            + "ms)");
        }
        if (controller.getElectionTimeoutMillis() >= worker.getLeaseTimeoutMillis()) {
            throw new IllegalStateException(
                    "cluster.controller.election-timeout ("
                            + controller.getElectionTimeoutMillis()
                            + "ms) must be shorter than cluster.worker.lease-timeout ("
                            + worker.getLeaseTimeoutMillis()
                            + "ms)");
        }
    }
}
