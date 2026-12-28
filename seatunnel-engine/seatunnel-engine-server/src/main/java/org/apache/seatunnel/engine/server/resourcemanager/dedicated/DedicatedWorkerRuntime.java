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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.ProcessResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.process.WorkerAgentRegistry;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import java.util.Objects;

/**
 * Cluster-wide dedicated-worker state shared by every job on one coordinator.
 *
 * <p>Host capacity and agent reachability belong to the cluster, not to a job: two jobs must see
 * the same ledger, and every job's driver must use the same agent registry. This holder owns those
 * two objects and hands each job only the pieces it may use, so a job can neither create a private
 * ledger nor launch on a host the coordinator does not know.
 *
 * <p>The coordinator creates one instance when dedicated worker mode is enabled and passes it to
 * job preparation. It owns no worker and no driver itself: per-job resources are created from the
 * returned factory and closed with the job.
 */
@Experimental
public final class DedicatedWorkerRuntime {

    private final DedicatedHostAllocator allocator = new DedicatedHostAllocator();
    private final WorkerAgentRegistry agents;
    private final DedicatedWorkerConfig config;
    private final long pollIntervalMillis;

    /**
     * Creates the runtime for one coordinator.
     *
     * @param agents agents reachable from this coordinator
     * @param config cluster defaults and limits for dedicated workers
     * @param pollIntervalMillis interval used to observe worker exits; zero disables polling
     */
    public DedicatedWorkerRuntime(
            WorkerAgentRegistry agents, DedicatedWorkerConfig config, long pollIntervalMillis) {
        this.agents = Objects.requireNonNull(agents, "agents");
        this.config = Objects.requireNonNull(config, "config");
        if (pollIntervalMillis < 0) {
            throw new IllegalArgumentException(
                    "pollIntervalMillis must be non-negative, got " + pollIntervalMillis);
        }
        this.pollIntervalMillis = pollIntervalMillis;
    }

    /**
     * Registers or updates the memory capacity of one host.
     *
     * @param hostId host identity, normally the agent's host address
     * @param capacityMb memory available to dedicated workers on that host
     */
    public void registerHost(String hostId, int capacityMb) {
        allocator.registerHost(hostId, capacityMb);
    }

    /**
     * Removes a host and every reservation placed on it.
     *
     * @param hostId host identity
     * @return number of reservations removed
     */
    public int unregisterHost(String hostId) {
        return allocator.unregisterHost(hostId);
    }

    /** @return the cluster-wide host-capacity ledger */
    public DedicatedHostAllocator getAllocator() {
        return allocator;
    }

    /** @return cluster defaults and limits shared by every job */
    public DedicatedWorkerConfig getConfig() {
        return config;
    }

    /**
     * Creates the driver factory for one job.
     *
     * <p>Every driver is bound to the passed job id and uses the shared agent registry, so a job
     * cannot launch on a host outside the cluster's view or read another job's workers.
     *
     * @return factory that creates one process driver per job
     */
    public ResourceManagerDriverFactory<ResourceID> driverFactory() {
        return jobId -> new ProcessResourceManagerDriver(jobId, agents, pollIntervalMillis);
    }
}
