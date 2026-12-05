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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.Objects;

/**
 * What a coordinator asks an agent to launch.
 *
 * <p>The request carries only numeric requirements and the worker's identity. The agent builds the
 * command from its local installation, so nothing from a job configuration can become part of a
 * process command line.
 */
@Experimental
public final class WorkerLaunchRequest {

    private final long jobId;
    private final String resourceId;
    private final int memoryMb;
    private final int cpuCores;
    private final int slots;
    private final int rpcPort;

    /**
     * Creates a launch request.
     *
     * @param jobId job the worker belongs to
     * @param resourceId platform identity allocated by the coordinator
     * @param memoryMb total memory of the child process
     * @param cpuCores value for {@code -XX:ActiveProcessorCount}
     * @param slots fixed execution slots the worker exposes
     */
    public WorkerLaunchRequest(
            long jobId, String resourceId, int memoryMb, int cpuCores, int slots) {
        this(jobId, resourceId, memoryMb, cpuCores, slots, 0);
    }

    /**
     * Creates a launch request with the inbound port chosen by the agent.
     *
     * @param jobId job the worker belongs to
     * @param resourceId platform identity allocated by the coordinator
     * @param memoryMb total memory of the child process
     * @param cpuCores value for {@code -XX:ActiveProcessorCount}
     * @param slots fixed execution slots the worker exposes
     * @param rpcPort inbound engine RPC port, or {@code 0} to let the operating system choose
     */
    public WorkerLaunchRequest(
            long jobId, String resourceId, int memoryMb, int cpuCores, int slots, int rpcPort) {
        if (memoryMb <= 0 || cpuCores <= 0 || slots <= 0) {
            throw new IllegalArgumentException(
                    "Worker memory, CPU cores and slots must be positive");
        }
        if (rpcPort < 0 || rpcPort > 65535) {
            throw new IllegalArgumentException(
                    "Worker RPC port must be between 0 and 65535, got " + rpcPort);
        }
        this.jobId = jobId;
        this.resourceId = requireText(resourceId, "resourceId");
        this.memoryMb = memoryMb;
        this.cpuCores = cpuCores;
        this.slots = slots;
        this.rpcPort = rpcPort;
    }

    /**
     * Returns a copy of this request bound to an inbound port.
     *
     * <p>The coordinator sends only the specification; the agent assigns the port from the host's
     * configured range and starts the process with it.
     *
     * @param port inbound engine RPC port, or {@code 0} for an operating-system assigned port
     * @return request carrying the assigned port
     */
    public WorkerLaunchRequest withRpcPort(int port) {
        return new WorkerLaunchRequest(jobId, resourceId, memoryMb, cpuCores, slots, port);
    }

    public long getJobId() {
        return jobId;
    }

    public String getResourceId() {
        return resourceId;
    }

    public int getMemoryMb() {
        return memoryMb;
    }

    public int getCpuCores() {
        return cpuCores;
    }

    public int getSlots() {
        return slots;
    }

    public int getRpcPort() {
        return rpcPort;
    }

    @Override
    public String toString() {
        return "WorkerLaunchRequest(job="
                + jobId
                + ", resource="
                + resourceId
                + ", memoryMb="
                + memoryMb
                + ", cpuCores="
                + cpuCores
                + ", slots="
                + slots
                + ", rpcPort="
                + rpcPort
                + ")";
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }
}
