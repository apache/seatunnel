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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.cluster.ClusterBackend;
import org.apache.seatunnel.engine.common.config.cluster.ClusterConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerConfig;
import org.apache.seatunnel.engine.common.config.cluster.ControllerVoter;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigurationValidatorTest {

    @TempDir Path tempDir;

    @Test
    void sharedModeIsAcceptedByHazelcastControlPlane() {
        EngineConfig config = new EngineConfig();
        config.getClusterConfig().setBackend(ClusterBackend.HAZELCAST);
        config.setWorkerMode(WorkerMode.SHARED);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void dedicatedModeIsRejectedByHazelcastControlPlane() {
        EngineConfig config = new EngineConfig();
        config.getClusterConfig().setBackend(ClusterBackend.HAZELCAST);
        config.setWorkerMode(WorkerMode.DEDICATED);

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("worker-mode=dedicated"));
        assertTrue(failure.getMessage().contains("hazelcast"));
        assertTrue(failure.getMessage().contains("shared workers"));
    }

    @Test
    void dedicatedModeIsAcceptedWhenControlPlaneDeclaresSupport() {
        EngineConfig config = raftConfig("1", "1@host1:5803");
        config.setWorkerMode(WorkerMode.DEDICATED);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void localModeIgnoresWorkerMode() {
        EngineConfig config = new EngineConfig();
        config.setMode(ExecutionMode.LOCAL);
        config.setWorkerMode(WorkerMode.DEDICATED);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void singleControllerMergedModeIsAccepted() {
        EngineConfig config = raftConfig("1", "1@host1:5803");

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void multiControllerWorkerIsAccepted() {
        EngineConfig config = raftConfig("w1", "1@host1:5803", "2@host2:5803", "3@host3:5803");
        config.setClusterRole(EngineConfig.ClusterRole.WORKER);

        assertDoesNotThrow(() -> ClusterConfigurationValidator.validate(config));
    }

    @Test
    void multiControllerMergedModeIsRejected() {
        EngineConfig config = raftConfig("1", "1@host1:5803", "2@host2:5803", "3@host3:5803");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("master_and_worker"));
    }

    @Test
    void raftWithoutVotersIsRejected() {
        EngineConfig config = raftConfig("1");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("cluster.controller.voters"));
    }

    @Test
    void duplicateVoterIdsAreRejected() {
        EngineConfig config = raftConfig("1", "1@host1:5803", "1@host2:5803");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("Duplicate controller voter id"));
    }

    @Test
    void controllerWithoutNodeIdIsRejected() {
        EngineConfig config = raftConfig(null, "1@host1:5803");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("cluster.node-id"));
    }

    @Test
    void controllerNodeIdMustBeAVoter() {
        EngineConfig config = raftConfig("2", "1@host1:5803");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("is not listed"));
    }

    @Test
    void controllerWithoutMetadataDirectoryIsRejected() {
        EngineConfig config = raftConfig("1", "1@host1:5803");
        config.getClusterConfig().getController().setMetadataDirectory(null);

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("metadata-dir"));
    }

    @Test
    void heartbeatMustBeShorterThanTheLease() {
        EngineConfig config = raftConfig("1", "1@host1:5803");
        config.getClusterConfig().getWorker().setHeartbeatIntervalMillis(60_000L);

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("heartbeat-interval"));
    }

    @Test
    void electionTimeoutMustBeShorterThanTheLease() {
        EngineConfig config = raftConfig("1", "1@host1:5803");
        config.getClusterConfig().getController().setElectionTimeoutMillis(60_000L);

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () -> ClusterConfigurationValidator.validate(config));

        assertTrue(failure.getMessage().contains("election-timeout"));
    }

    @Test
    void legacyTcpIpJoinIsRejectedWhenTheBackendIsImplicit() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile(
                "hazelcast.yaml",
                "hazelcast:\n"
                        + "  network:\n"
                        + "    join:\n"
                        + "      tcp-ip:\n"
                        + "        enabled: true\n"
                        + "        member-list:\n"
                        + "          - host1\n"
                        + "          - host2\n");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                        configFile, new EngineConfig()));

        assertTrue(failure.getMessage().contains("hazelcast.yaml"));
        assertTrue(failure.getMessage().contains("tcp-ip members [host1, host2]"));
        assertTrue(failure.getMessage().contains("cluster.backend: hazelcast"));
        assertTrue(failure.getMessage().contains("seatunnel-config-convert.sh"));
    }

    @Test
    void packagedDefaultJoinIsAcceptedWhenTheBackendIsImplicit() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile("hazelcast.yaml", tcpIpJoin("localhost"));
        writeFile("hazelcast-master.yaml", tcpIpJoin("localhost:5801", "localhost:5802"));
        writeFile("hazelcast-worker.yaml", tcpIpJoin("localhost:5801", "localhost:5802"));

        assertDoesNotThrow(
                () ->
                        ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                configFile, new EngineConfig()));
    }

    @Test
    void explicitHazelcastBackendSkipsTheLegacyJoinCheck() throws IOException {
        Path configFile =
                writeFile(
                        "seatunnel.yaml",
                        "seatunnel:\n  engine:\n    cluster:\n      backend: hazelcast\n");
        writeFile("hazelcast.yaml", tcpIpJoin("host1"));

        assertDoesNotThrow(
                () ->
                        ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                configFile, new EngineConfig()));
    }

    @Test
    void multicastJoinIsRejectedWhenTheBackendIsImplicit() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile(
                "hazelcast.yaml",
                "hazelcast:\n"
                        + "  network:\n"
                        + "    join:\n"
                        + "      multicast:\n"
                        + "        enabled: true\n");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                        configFile, new EngineConfig()));

        assertTrue(failure.getMessage().contains("multicast"));
    }

    @Test
    void kubernetesDiscoveryIsRejectedWhenTheBackendIsImplicit() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile(
                "hazelcast.yaml",
                "hazelcast:\n"
                        + "  network:\n"
                        + "    join:\n"
                        + "      kubernetes:\n"
                        + "        enabled: true\n");

        IllegalStateException failure =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                        configFile, new EngineConfig()));

        assertTrue(failure.getMessage().contains("kubernetes discovery"));
    }

    @Test
    void legacyJoinIsIgnoredInLocalMode() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: LOCAL\n");
        writeFile("hazelcast.yaml", tcpIpJoin("host1"));
        EngineConfig config = new EngineConfig();
        config.setMode(ExecutionMode.LOCAL);

        assertDoesNotThrow(() -> ClusterUpgradeGuard.rejectLegacyHazelcastJoin(configFile, config));
    }

    @Test
    void clientConfigIsNotTreatedAsAMemberConfig() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile(
                "hazelcast-client.yaml",
                "hazelcast-client:\n"
                        + "  network:\n"
                        + "    cluster-members:\n"
                        + "      - host1:5801\n");

        assertDoesNotThrow(
                () ->
                        ClusterUpgradeGuard.rejectLegacyHazelcastJoin(
                                configFile, new EngineConfig()));
    }

    @Test
    void configProviderRejectsALegacyJoinNextToTheSelectedConfigFile() throws IOException {
        Path configFile = writeFile("seatunnel.yaml", "seatunnel:\n  engine:\n    mode: CLUSTER\n");
        writeFile("hazelcast.yaml", tcpIpJoin("host1"));
        String previous = System.getProperty(Constant.SYSPROP_SEATUNNEL_CONFIG);
        System.setProperty(Constant.SYSPROP_SEATUNNEL_CONFIG, configFile.toString());
        try {
            IllegalStateException failure =
                    assertThrows(
                            IllegalStateException.class,
                            ConfigProvider::locateAndGetSeaTunnelConfig);
            assertTrue(failure.getMessage().contains("cluster.backend: hazelcast"));
        } finally {
            if (previous == null) {
                System.clearProperty(Constant.SYSPROP_SEATUNNEL_CONFIG);
            } else {
                System.setProperty(Constant.SYSPROP_SEATUNNEL_CONFIG, previous);
            }
        }
    }

    private Path writeFile(String name, String content) throws IOException {
        Path file = tempDir.resolve(name);
        Files.write(file, content.getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private static String tcpIpJoin(String... members) {
        StringBuilder yaml =
                new StringBuilder("hazelcast:\n")
                        .append("  network:\n")
                        .append("    join:\n")
                        .append("      tcp-ip:\n")
                        .append("        enabled: true\n")
                        .append("        member-list:\n");
        for (String member : members) {
            yaml.append("          - ").append(member).append('\n');
        }
        return yaml.toString();
    }

    private static EngineConfig raftConfig(String nodeId, String... voters) {
        EngineConfig config = new EngineConfig();
        ClusterConfig cluster = new ClusterConfig();
        cluster.setBackend(ClusterBackend.RAFT);
        cluster.setNodeId(nodeId);
        ControllerConfig controller = new ControllerConfig();
        List<ControllerVoter> parsed = new ArrayList<>();
        for (String voter : voters) {
            parsed.add(ControllerVoter.parse(voter));
        }
        controller.setVoters(parsed);
        controller.setMetadataDirectory("/tmp/seatunnel-metadata");
        cluster.setController(controller);
        config.setClusterConfig(cluster);
        return config;
    }
}
