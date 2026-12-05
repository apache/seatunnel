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

/**
 * Worker heartbeat and lease settings under the quorum control plane.
 *
 * <p>The defaults follow the design: a five-second heartbeat, a sixty-second lease, and a
 * two-failure threshold for explicit transport rejections. A worker isolates itself at 0.8 times
 * the lease, strictly before the coordinator fences it after the lease plus a safety margin.
 */
public class ClusterWorkerConfig {

    private long heartbeatIntervalMillis = 5_000L;
    private long leaseTimeoutMillis = 60_000L;
    private int rpcFailureThreshold = 2;
    private String host;
    private int rpcPort;

    /**
     * Returns the address workers advertise to the coordinator.
     *
     * @return configured host, or {@code null} when the node derives it from the local host
     */
    public String getHost() {
        return host;
    }

    /**
     * Sets the host workers advertise to the coordinator.
     *
     * <p>It is also the interface the worker's engine RPC listener binds when it is set, so a
     * multi-homed host can pick the network the cluster runs on. Leaving it unset binds every
     * interface and advertises the local host name.
     *
     * @param host advertised host; blank clears it
     */
    public void setHost(String host) {
        this.host = host == null || host.trim().isEmpty() ? null : host.trim();
    }

    /**
     * Returns the worker's engine RPC port.
     *
     * @return configured port, {@code 0} meaning an OS-assigned port
     */
    public int getRpcPort() {
        return rpcPort;
    }

    /**
     * Sets the worker's engine RPC port.
     *
     * <p>{@code 0} lets the OS pick a free port; the coordinator learns the actual port from the
     * address the worker registers with. A fixed port suits firewalls that cannot open a range.
     *
     * @param rpcPort port between 0 and 65535
     */
    public void setRpcPort(int rpcPort) {
        if (rpcPort < 0 || rpcPort > 65535) {
            throw new IllegalArgumentException(
                    "Worker RPC port must be between 0 and 65535, got " + rpcPort);
        }
        this.rpcPort = rpcPort;
    }

    public long getHeartbeatIntervalMillis() {
        return heartbeatIntervalMillis;
    }

    public void setHeartbeatIntervalMillis(long heartbeatIntervalMillis) {
        if (heartbeatIntervalMillis <= 0) {
            throw new IllegalArgumentException(
                    "Heartbeat interval must be positive, got " + heartbeatIntervalMillis);
        }
        this.heartbeatIntervalMillis = heartbeatIntervalMillis;
    }

    public long getLeaseTimeoutMillis() {
        return leaseTimeoutMillis;
    }

    public void setLeaseTimeoutMillis(long leaseTimeoutMillis) {
        if (leaseTimeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "Lease timeout must be positive, got " + leaseTimeoutMillis);
        }
        this.leaseTimeoutMillis = leaseTimeoutMillis;
    }

    public int getRpcFailureThreshold() {
        return rpcFailureThreshold;
    }

    public void setRpcFailureThreshold(int rpcFailureThreshold) {
        if (rpcFailureThreshold <= 0) {
            throw new IllegalArgumentException(
                    "RPC failure threshold must be positive, got " + rpcFailureThreshold);
        }
        this.rpcFailureThreshold = rpcFailureThreshold;
    }
}
