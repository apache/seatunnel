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

package org.apache.seatunnel.engine.cluster.hazelcast;

import com.hazelcast.config.Config;
import com.hazelcast.config.JoinConfig;

/** Applies the legacy member configuration required by session and application deployments. */
public final class HazelcastMemberSettings {
    private HazelcastMemberSettings() {}

    /**
     * Replaces inherited session discovery with a TCP cluster dedicated to one application. A
     * worker must reach its configured master before joining. The master starts without discovery
     * peers.
     *
     * @param config caller-owned configuration to change before starting the member
     * @param clusterName identity shared by the members of one application
     * @param masterAddress advertised master endpoint for workers, or null for the master
     * @throws IllegalArgumentException if a worker is given an empty master address
     */
    public static void configureApplication(
            Config config, String clusterName, String masterAddress) {
        boolean worker = masterAddress != null;
        JoinConfig join = new JoinConfig();
        join.getAutoDetectionConfig().setEnabled(false);
        join.getMulticastConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true);
        if (worker) {
            if (masterAddress.trim().isEmpty()) {
                throw new IllegalArgumentException("An application master address is required");
            }
            join.getTcpIpConfig()
                    .addMember(masterAddress)
                    .setRequiredMember(masterAddress)
                    .setConnectionTimeoutSeconds(10);
        }
        config.setClusterName(clusterName).setLiteMember(worker);
        config.getNetworkConfig().setJoin(join).setPublicAddress(null);
        config.setProperty("hazelcast.shutdownhook.enabled", "false");
        config.setProperty("hazelcast.discovery.enabled", "false");
        config.setProperty("hazelcast.graceful.shutdown.max.wait", "10");
        config.setProperty("hazelcast.max.join.seconds", "60");
    }

    /**
     * Binds an application master to the deployment's fixed service port.
     *
     * @param config caller-owned configuration before startup
     * @param port listening port advertised to workers and clients
     * @param publicAddress optional externally reachable host and port
     */
    public static void setMasterEndpoint(Config config, int port, String publicAddress) {
        config.getNetworkConfig().setPort(port).setPortAutoIncrement(false);
        if (publicAddress != null) {
            config.getNetworkConfig().setPublicAddress(publicAddress);
        }
    }

    /** Enables automatic port selection and graceful JVM shutdown for a worker process. */
    public static void configureWorkerProcess(Config config) {
        config.getNetworkConfig().setPortAutoIncrement(true);
        config.setProperty("hazelcast.shutdownhook.enabled", "true");
        config.setProperty("hazelcast.shutdownhook.policy", "GRACEFUL");
    }
}
