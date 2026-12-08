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

import org.apache.seatunnel.engine.cluster.raft.RatisControlPlane;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Runs one cluster process of the quorum control plane until the JVM stops.
 *
 * <p>{@code seatunnel-cluster.sh} keeps its role flags. In a cluster whose {@code cluster.backend}
 * is {@code raft} the role selects which quorum component this process runs: a master starts a
 * controller, a worker starts a data-plane worker, and master_and_worker starts both in one process
 * for a single-controller installation. The dedicated {@code seatunnel-quorum-controller.sh} and
 * {@code seatunnel-quorum-worker.sh} launchers start the same components directly.
 */
public final class QuorumClusterProcess {

    private static final Logger LOG = LoggerFactory.getLogger(QuorumClusterProcess.class);

    private QuorumClusterProcess() {}

    /**
     * Starts the components selected by the configured cluster role and blocks until they stop.
     *
     * @param seaTunnelConfig parsed engine configuration with {@code cluster.backend: raft}
     * @throws Exception when a component cannot start
     */
    public static void run(SeaTunnelConfig seaTunnelConfig) throws Exception {
        EngineConfig engineConfig = seaTunnelConfig.getEngineConfig();
        EngineConfig.ClusterRole role = engineConfig.getClusterRole();
        List<AutoCloseable> resources = new ArrayList<>();
        CountDownLatch stopped = new CountDownLatch(1);
        Thread shutdownHook =
                new Thread(
                        () -> {
                            closeReversed(resources);
                            stopped.countDown();
                        },
                        "seatunnel-quorum-cluster-shutdown");
        Runtime.getRuntime().addShutdownHook(shutdownHook);
        try {
            if (role == EngineConfig.ClusterRole.MASTER
                    || role == EngineConfig.ClusterRole.MASTER_AND_WORKER) {
                RatisControlPlane plane = SeaTunnelQuorumController.start(seaTunnelConfig);
                resources.add(plane);
                resources.add(SeaTunnelQuorumController.startRpc(seaTunnelConfig, plane));
            }
            if (role == EngineConfig.ClusterRole.WORKER
                    || role == EngineConfig.ClusterRole.MASTER_AND_WORKER) {
                // Starting the controller pins the role to MASTER. Restore the requested merged
                // role so the worker of the same process may register with it.
                engineConfig.setClusterRole(role);
                resources.add(QuorumWorkerNode.start(seaTunnelConfig));
            }
        } catch (Throwable t) {
            closeReversed(resources);
            removeShutdownHook(shutdownHook);
            throw t;
        }
        LOG.info("Quorum cluster process started with role {}", role);
        stopped.await();
        LOG.info("Quorum cluster process stopped");
    }

    private static void closeReversed(List<AutoCloseable> resources) {
        List<AutoCloseable> reversed = new LinkedList<>(resources);
        java.util.Collections.reverse(reversed);
        for (AutoCloseable resource : reversed) {
            try {
                resource.close();
            } catch (Exception e) {
                LOG.warn("Closing a quorum component failed", e);
            }
        }
    }

    private static void removeShutdownHook(Thread hook) {
        try {
            Runtime.getRuntime().removeShutdownHook(hook);
        } catch (IllegalStateException e) {
            // The JVM is already shutting down, so the hook that was just registered will run.
        }
    }
}
