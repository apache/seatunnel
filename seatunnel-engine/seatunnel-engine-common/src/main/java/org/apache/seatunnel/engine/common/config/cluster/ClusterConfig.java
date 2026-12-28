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

package org.apache.seatunnel.engine.common.config.cluster;

import org.apache.seatunnel.engine.common.runtime.ControlPlaneCapabilities;

import java.util.Objects;

/**
 * The {@code seatunnel.engine.cluster} section.
 *
 * <p>{@code backend} selects the control plane; everything else describes the quorum plane and is
 * ignored by the Hazelcast plane, which keeps reading {@code hazelcast*.yaml}. The default is
 * {@code raft}: a deployment that upgrades an existing multi-node Hazelcast cluster must declare
 * {@code backend: hazelcast} explicitly, otherwise it fails validation instead of silently becoming
 * a set of single-node quorum clusters.
 */
public class ClusterConfig {

    private ClusterBackend backend = ClusterBackend.RAFT;
    private String name = "seatunnel";
    private String nodeId;
    private ControllerConfig controller = new ControllerConfig();
    private ClusterWorkerConfig worker = new ClusterWorkerConfig();

    public ClusterBackend getBackend() {
        return backend;
    }

    /**
     * Selects the control plane.
     *
     * @param backend configured backend
     */
    public void setBackend(ClusterBackend backend) {
        this.backend = Objects.requireNonNull(backend, "backend");
    }

    public String getName() {
        return name;
    }

    /**
     * Sets the cluster name. Two nodes with different names never join the same cluster.
     *
     * @param name non-empty cluster name
     */
    public void setName(String name) {
        if (name == null || name.trim().isEmpty()) {
            throw new IllegalArgumentException("Cluster name must not be empty");
        }
        this.name = name.trim();
    }

    /** @return id of this node in the controller voter list, null when unspecified */
    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId == null ? null : nodeId.trim();
    }

    public ControllerConfig getController() {
        return controller;
    }

    public void setController(ControllerConfig controller) {
        this.controller = Objects.requireNonNull(controller, "controller");
    }

    public ClusterWorkerConfig getWorker() {
        return worker;
    }

    public void setWorker(ClusterWorkerConfig worker) {
        this.worker = Objects.requireNonNull(worker, "worker");
    }

    /** @return capabilities declared by the selected backend */
    public ControlPlaneCapabilities capabilities() {
        return backend.capabilities();
    }
}
