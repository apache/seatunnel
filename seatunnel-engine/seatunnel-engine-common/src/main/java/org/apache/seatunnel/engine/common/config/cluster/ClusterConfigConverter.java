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

import java.util.ArrayList;
import java.util.List;

/**
 * Translates a Hazelcast cluster view into the quorum control-plane configuration.
 *
 * <p>The input is the information a Hazelcast deployment already carries: the cluster name and the
 * explicit {@code tcp-ip} member list. Each member becomes one voting controller, numbered in list
 * order. Hazelcast has no separate Raft transport port, so the controller port is supplied by the
 * caller instead of being guessed from the member port, which is the Hazelcast port and disappears
 * when the quorum plane takes over.
 *
 * <p>The converter does not read files and has no Hazelcast dependency, so the mapping rules can be
 * tested and reused by the conversion command, by documentation tooling and by a future in-place
 * migration.
 */
public final class ClusterConfigConverter {

    /** Suggested Raft transport port when the caller has no preference. */
    public static final int DEFAULT_CONTROLLER_PORT = 5803;

    private ClusterConfigConverter() {}

    /**
     * Builds the quorum configuration for a Hazelcast cluster.
     *
     * @param clusterName Hazelcast cluster name, kept so the new cluster has the same identity
     * @param members explicit tcp-ip members, each {@code host}, {@code host:port} or {@code
     *     [ipv6]:port}; the port is ignored
     * @param metadataDirectory directory for this controller's metadata log
     * @param controllerPort Raft transport port used for every voter
     * @return the quorum configuration
     * @throws IllegalArgumentException when the input cannot describe a working quorum
     */
    public static ClusterConfig fromHazelcastCluster(
            String clusterName,
            List<String> members,
            String metadataDirectory,
            int controllerPort) {
        if (clusterName == null || clusterName.trim().isEmpty()) {
            throw new IllegalArgumentException("Hazelcast cluster name must not be empty");
        }
        if (metadataDirectory == null || metadataDirectory.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "A metadata directory is required; each controller needs its own");
        }
        if (controllerPort <= 0 || controllerPort > 65535) {
            throw new IllegalArgumentException(
                    "Controller port must be in 1..65535, got " + controllerPort);
        }
        if (members == null || members.isEmpty()) {
            throw new IllegalArgumentException(
                    "No tcp-ip members to translate: list every controller explicitly in "
                            + "hazelcast.yaml, or write the controller voters by hand");
        }

        List<ControllerVoter> voters = new ArrayList<>(members.size());
        for (int i = 0; i < members.size(); i++) {
            String member = members.get(i);
            if (member == null || member.trim().isEmpty()) {
                throw new IllegalArgumentException("tcp-ip member " + (i + 1) + " is empty");
            }
            voters.add(new ControllerVoter(String.valueOf(i + 1), hostOf(member), controllerPort));
        }

        ClusterConfig config = new ClusterConfig();
        config.setBackend(ClusterBackend.RAFT);
        config.setName(clusterName);
        config.getController().setVoters(voters);
        config.getController().setMetadataDirectory(metadataDirectory.trim());
        return config;
    }

    /**
     * Renders the configuration as the {@code seatunnel.engine.cluster} YAML section.
     *
     * @param config converted or hand-written quorum configuration
     * @return YAML that can be pasted under {@code seatunnel.engine} in {@code seatunnel.yaml}
     */
    public static String toYaml(ClusterConfig config) {
        StringBuilder yaml = new StringBuilder(256);
        yaml.append("seatunnel:\n");
        yaml.append("  engine:\n");
        yaml.append("    cluster:\n");
        yaml.append("      backend: ").append(config.getBackend().id()).append('\n');
        yaml.append("      name: ").append(config.getName()).append('\n');
        if (config.getNodeId() != null) {
            yaml.append("      node-id: ").append(config.getNodeId()).append('\n');
        }
        yaml.append("      controller:\n");
        yaml.append("        voters:\n");
        for (ControllerVoter voter : config.getController().getVoters()) {
            yaml.append("          - \"").append(voter.getId()).append('@');
            yaml.append(voter.address()).append("\"\n");
        }
        if (config.getController().getMetadataDirectory() != null) {
            yaml.append("        metadata-dir: ")
                    .append(config.getController().getMetadataDirectory())
                    .append('\n');
        }
        yaml.append("        election-timeout: ")
                .append(config.getController().getElectionTimeoutMillis())
                .append("ms\n");
        yaml.append("      worker:\n");
        yaml.append("        heartbeat-interval: ")
                .append(config.getWorker().getHeartbeatIntervalMillis())
                .append("ms\n");
        yaml.append("        lease-timeout: ")
                .append(config.getWorker().getLeaseTimeoutMillis())
                .append("ms\n");
        yaml.append("        rpc-failure-threshold: ")
                .append(config.getWorker().getRpcFailureThreshold())
                .append('\n');
        return yaml.toString();
    }

    /**
     * Extracts the host from a member address, dropping a port if present.
     *
     * @param member configured member address
     * @return the host
     */
    static String hostOf(String member) {
        String value = member.trim();
        if (value.startsWith("[")) {
            int end = value.indexOf(']');
            if (end <= 1) {
                throw new IllegalArgumentException(
                        "Malformed IPv6 member address '" + member + "'");
            }
            return value.substring(1, end).trim();
        }
        int colon = value.indexOf(':');
        if (colon > 0) {
            value = value.substring(0, colon);
        }
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException("Malformed tcp-ip member address '" + member + "'");
        }
        return value.trim();
    }
}
