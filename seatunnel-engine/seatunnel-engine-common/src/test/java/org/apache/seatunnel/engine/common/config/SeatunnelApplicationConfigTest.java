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

import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;

import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.config.JoinConfig;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SeatunnelApplicationConfigTest {
    @TempDir Path temporary;

    @Test
    void defersUnresolvableJobVariablesToTheRuntimeEnvironment() throws Exception {
        Path jobConfig = temporary.resolve("job.conf");
        Files.write(
                jobConfig,
                ("env {\n"
                                + "  job.mode = BATCH\n"
                                + "  parallelism = 2\n"
                                + "}\n"
                                + "source {\n"
                                + "  parallelism = ${env.parallelism}\n"
                                + "  password = ${RUNTIME_SECRET}\n"
                                + "}")
                        .getBytes(StandardCharsets.UTF_8));
        ApplicationSpecification specification =
                SeatunnelApplicationConfig.parse(jobConfig, new HashMap<>());
        assertTrue(specification.getJobConfig().contains("parallelism"));
        assertTrue(specification.getJobConfig().contains("${RUNTIME_SECRET}"));
    }

    /**
     * Normalizing the job here is what made the master expand the plugin blocks a second time and
     * lose every plugin key.
     */
    @Test
    void carriesTheJobFileVerbatim() throws Exception {
        String job =
                "env {\n"
                        + "  job.mode = BATCH\n"
                        + "}\n"
                        + "source {\n"
                        + "  FakeSource {\n"
                        + "    plugin_output = \"fake\"\n"
                        + "  }\n"
                        + "}\n"
                        + "sink {\n"
                        + "  Console {\n"
                        + "    plugin_input = \"fake\"\n"
                        + "  }\n"
                        + "}";
        Path jobConfig = temporary.resolve("job.conf");
        Files.write(jobConfig, job.getBytes(StandardCharsets.UTF_8));

        assertEquals(
                job, SeatunnelApplicationConfig.parse(jobConfig, new HashMap<>()).getJobConfig());
    }

    @Test
    void unparsableJobFileIsRejectedAtSubmission() throws Exception {
        Path jobConfig = temporary.resolve("job.conf");
        Files.write(jobConfig, "not valid {".getBytes(StandardCharsets.UTF_8));

        assertThrows(
                ConfigException.class,
                () -> SeatunnelApplicationConfig.parse(jobConfig, new HashMap<>()));
    }

    @Test
    void applicationRetentionPreservesNativeCheckpointSettings() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        CheckpointConfig original = new CheckpointConfig();
        original.setCheckpointInterval(1500);
        original.setCheckpointTimeout(9000);
        original.setCheckpointMinPause(700);
        original.setMonitorHistorySize(128);
        original.setSchemaChangeCheckpointTimeout(12000);
        original.setCheckpointEnable(false);
        original.setRetainAfterJobCancelled(false);
        CheckpointStorageConfig storage = new CheckpointStorageConfig();
        storage.setMaxRetainedCheckpoints(7);
        Map<String, String> options = new HashMap<>();
        options.put("namespace", "/persistent-checkpoints");
        options.put("seatunnel.hadoop.dfs.client.socket-timeout", "8000");
        storage.setStoragePluginConfig(options);
        original.setStorage(storage);
        config.getEngineConfig().setCheckpointConfig(original);

        SeatunnelApplicationConfig.configureCheckpointRetention(config);

        CheckpointConfig actual = config.getEngineConfig().getCheckpointConfig();
        assertEquals(1500, actual.getCheckpointInterval());
        assertEquals(9000, actual.getCheckpointTimeout());
        assertEquals(700, actual.getCheckpointMinPause());
        assertEquals(128, actual.getMonitorHistorySize());
        assertEquals(12000, actual.getSchemaChangeCheckpointTimeout());
        assertFalse(actual.isCheckpointEnable());
        assertTrue(actual.isRetainAfterJobCancelled());
        assertEquals(storage, actual.getStorage());
        assertFalse(original.isRetainAfterJobCancelled());
        actual.getStorage().getStoragePluginConfig().put("namespace", "/different");
        assertEquals("/persistent-checkpoints", options.get("namespace"));
    }

    @Test
    void retainsFullNativeStorageConfigurationWithoutInterpretingBackends() {
        for (String type : new String[] {"local", "hdfs", "oss", "s3", "cos", "custom"}) {
            SeaTunnelConfig config = new SeaTunnelConfig();
            CheckpointConfig checkpoint = new CheckpointConfig();
            CheckpointStorageConfig storage = new CheckpointStorageConfig();
            storage.setStorage(type.equals("custom") ? "custom-plugin" : "hdfs");
            Map<String, String> options = new HashMap<>();
            options.put("storage.type", type);
            options.put("namespace", "/persistent/checkpoints/");
            options.put(type + ".bucket", type + "://bucket");
            options.put("fs." + type + ".endpoint", "object-storage.internal");
            options.put("fs." + type + ".access.key", "test-key");
            options.put("fs." + type + ".secret.key", "test-secret");
            storage.setStoragePluginConfig(options);
            checkpoint.setStorage(storage);
            config.getEngineConfig().setCheckpointConfig(checkpoint);

            SeatunnelApplicationConfig.configureCheckpointRetention(config);

            CheckpointConfig actual = config.getEngineConfig().getCheckpointConfig();
            assertEquals(storage.getStorage(), actual.getStorage().getStorage());
            assertEquals(options, actual.getStorage().getStoragePluginConfig());
            assertTrue(actual.isRetainAfterJobCancelled());
            assertFalse(checkpoint.isRetainAfterJobCancelled());
        }
    }

    @Test
    void isolatesMasterFromExistingSessionDiscovery() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        config.getHazelcastConfig()
                .getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .addMember("session-master:5801");
        config.getHazelcastConfig()
                .getNetworkConfig()
                .getJoin()
                .getKubernetesConfig()
                .setEnabled(true);
        SeatunnelApplicationConfig.configure(config, "unique-application", null, 2);
        JoinConfig join = config.getHazelcastConfig().getNetworkConfig().getJoin();
        assertFalse(join.getMulticastConfig().isEnabled());
        assertFalse(join.getAutoDetectionConfig().isEnabled());
        assertTrue(join.getTcpIpConfig().isEnabled());
        assertTrue(join.getTcpIpConfig().getMembers().isEmpty());
        assertNull(join.getTcpIpConfig().getRequiredMember());
        assertFalse(join.getKubernetesConfig().isEnabled());
        assertEquals("unique-application", config.getHazelcastConfig().getClusterName());
        assertEquals(EngineConfig.ClusterRole.MASTER, config.getEngineConfig().getClusterRole());
        assertEquals(0, config.getEngineConfig().getBackupCount());
        assertFalse(config.getHazelcastConfig().isLiteMember());
    }

    @Test
    void workerRequiresMasterAndUsesFixedSlots() {
        SeaTunnelConfig config = new SeaTunnelConfig();
        SeatunnelApplicationConfig.configure(config, "unique-application", "master:5801", 3);
        JoinConfig join = config.getHazelcastConfig().getNetworkConfig().getJoin();
        assertTrue(join.getTcpIpConfig().isEnabled());
        assertEquals("master:5801", join.getTcpIpConfig().getRequiredMember());
        assertEquals(1, join.getTcpIpConfig().getMembers().size());
        assertTrue(config.getHazelcastConfig().isLiteMember());
        assertEquals(EngineConfig.ClusterRole.WORKER, config.getEngineConfig().getClusterRole());
        assertFalse(config.getEngineConfig().getSlotServiceConfig().isDynamicSlot());
        assertEquals(3, config.getEngineConfig().getSlotServiceConfig().getSlotNum());
        assertThrows(
                IllegalArgumentException.class,
                () -> SeatunnelApplicationConfig.configure(config, "app", "", 1));
    }

    @Test
    void preservesMasterHttpConfigAndValidatesServicePort() {
        Map<String, String> enabledOptions = new HashMap<>();
        enabledOptions.put("application.master.port", "5901");
        enabledOptions.put("application.worker.slots", "4");
        enabledOptions.put("application.master.http-port", "18080");
        ApplicationSpecification enabledSpec =
                SeatunnelApplicationConfig.parse("source {}", enabledOptions);

        SeaTunnelConfig matchingMaster = new SeaTunnelConfig();
        HttpConfig matchingHttp = new HttpConfig();
        matchingHttp.setEnabled(true);
        matchingHttp.setPort(18080);
        matchingHttp.setEnableDynamicPort(false);
        matchingHttp.setPortRange(50);
        matchingHttp.setContextPath("/st");
        matchingHttp.setEnableHttps(true);
        matchingHttp.setHttpsPort(18443);
        matchingHttp.setKeyStorePath("/tmp/ks");
        matchingHttp.setKeyStorePassword("ksp");
        matchingHttp.setKeyManagerPassword("kmp");
        matchingHttp.setTrustStorePath("/tmp/ts");
        matchingHttp.setTrustStorePassword("tsp");
        matchingHttp.setEnableBasicAuth(true);
        matchingHttp.setBasicAuthUsername("admin");
        matchingHttp.setBasicAuthPassword("secret");
        matchingHttp.setUploadMaxFileSizeMb(20);
        matchingHttp.setUploadMaxRequestSizeMb(30);
        matchingHttp.setLogResponseMaxSizeMb(128);
        matchingMaster.getEngineConfig().setHttpConfig(matchingHttp);

        SeatunnelApplicationConfig.configureMaster(
                matchingMaster, "unique-application", enabledSpec);
        assertEquals("unique-application", matchingMaster.getHazelcastConfig().getClusterName());
        assertEquals(
                EngineConfig.ClusterRole.MASTER, matchingMaster.getEngineConfig().getClusterRole());
        assertEquals(4, matchingMaster.getEngineConfig().getSlotServiceConfig().getSlotNum());
        assertTrue(
                matchingMaster.getEngineConfig().getCheckpointConfig().isRetainAfterJobCancelled());
        assertEquals(5901, matchingMaster.getHazelcastConfig().getNetworkConfig().getPort());
        assertFalse(matchingMaster.getHazelcastConfig().getNetworkConfig().isPortAutoIncrement());
        HttpConfig configuredMasterHttp = matchingMaster.getEngineConfig().getHttpConfig();
        assertTrue(configuredMasterHttp.isEnabled());
        assertEquals(18080, configuredMasterHttp.getPort());
        assertFalse(configuredMasterHttp.isEnableDynamicPort());
        assertEquals(50, configuredMasterHttp.getPortRange());
        assertEquals("/st", configuredMasterHttp.getContextPath());
        assertTrue(configuredMasterHttp.isEnableHttps());
        assertEquals(18443, configuredMasterHttp.getHttpsPort());
        assertEquals("/tmp/ks", configuredMasterHttp.getKeyStorePath());
        assertEquals("ksp", configuredMasterHttp.getKeyStorePassword());
        assertEquals("kmp", configuredMasterHttp.getKeyManagerPassword());
        assertEquals("/tmp/ts", configuredMasterHttp.getTrustStorePath());
        assertEquals("tsp", configuredMasterHttp.getTrustStorePassword());
        assertTrue(configuredMasterHttp.isEnableBasicAuth());
        assertEquals("admin", configuredMasterHttp.getBasicAuthUsername());
        assertEquals("secret", configuredMasterHttp.getBasicAuthPassword());
        assertEquals(20, configuredMasterHttp.getUploadMaxFileSizeMb());
        assertEquals(30, configuredMasterHttp.getUploadMaxRequestSizeMb());
        assertEquals(128, configuredMasterHttp.getLogResponseMaxSizeMb());
        assertFalse(ServerConfigOptions.MasterServerConfigOptions.HTTP.defaultValue().isEnabled());
        assertEquals(
                8080, ServerConfigOptions.MasterServerConfigOptions.HTTP.defaultValue().getPort());

        // When HTTP is enabled in seatunnel.yaml and application.master.http-port is unset, the
        // master keeps listening on its YAML-configured port while the Service omits the http port.
        ApplicationSpecification unsetServicePortSpec =
                SeatunnelApplicationConfig.parse("source {}", new HashMap<>());
        SeaTunnelConfig yamlEnabledMaster = new SeaTunnelConfig();
        HttpConfig enabledInYaml = new HttpConfig();
        enabledInYaml.setEnabled(true);
        enabledInYaml.setPort(18080);
        enabledInYaml.setEnableDynamicPort(true);
        enabledInYaml.setEnableHttps(true);
        enabledInYaml.setHttpsPort(8443);
        yamlEnabledMaster.getEngineConfig().setHttpConfig(enabledInYaml);
        SeatunnelApplicationConfig.configureMaster(
                yamlEnabledMaster, "unique-application", unsetServicePortSpec);
        assertTrue(yamlEnabledMaster.getEngineConfig().getHttpConfig().isEnabled());
        assertEquals(18080, yamlEnabledMaster.getEngineConfig().getHttpConfig().getPort());
        assertTrue(yamlEnabledMaster.getEngineConfig().getHttpConfig().isEnableDynamicPort());
        assertTrue(yamlEnabledMaster.getEngineConfig().getHttpConfig().isEnableHttps());
        assertEquals(8443, yamlEnabledMaster.getEngineConfig().getHttpConfig().getHttpsPort());

        // Direct master configure() also preserves the YAML HttpConfig.
        SeaTunnelConfig directMaster = new SeaTunnelConfig();
        HttpConfig directMasterHttp = new HttpConfig();
        directMasterHttp.setEnabled(true);
        directMasterHttp.setPort(18081);
        directMasterHttp.setEnableHttps(true);
        directMaster.getEngineConfig().setHttpConfig(directMasterHttp);
        SeatunnelApplicationConfig.configure(directMaster, "unique-application", null, 2);
        assertTrue(directMaster.getEngineConfig().getHttpConfig().isEnabled());
        assertEquals(18081, directMaster.getEngineConfig().getHttpConfig().getPort());
        assertTrue(directMaster.getEngineConfig().getHttpConfig().isEnableHttps());
    }

    @Test
    void preservesWorkerHttpAndHttpsSettings() {
        SeaTunnelConfig worker = new SeaTunnelConfig();
        HttpConfig http = new HttpConfig();
        http.setEnabled(true);
        http.setPort(18080);
        http.setEnableHttps(true);
        http.setHttpsPort(18443);
        http.setEnableBasicAuth(true);
        worker.getEngineConfig().setHttpConfig(http);

        SeatunnelApplicationConfig.configure(worker, "unique-application", "master:5801", 3);

        HttpConfig configured = worker.getEngineConfig().getHttpConfig();
        assertTrue(configured.isEnabled());
        assertEquals(18080, configured.getPort());
        assertTrue(configured.isEnableHttps());
        assertEquals(18443, configured.getHttpsPort());
        assertTrue(configured.isEnableBasicAuth());
    }

    @Test
    void keepsDisabledWorkerListenersOff() {
        SeaTunnelConfig worker = new SeaTunnelConfig();
        HttpConfig http = new HttpConfig();
        http.setEnabled(false);
        http.setEnableHttps(false);
        worker.getEngineConfig().setHttpConfig(http);

        SeatunnelApplicationConfig.configure(worker, "unique-application", "master:5801", 3);

        assertFalse(worker.getEngineConfig().getHttpConfig().isEnabled());
        assertFalse(worker.getEngineConfig().getHttpConfig().isEnableHttps());
    }

    @Test
    void rejectsMismatchedOrCollidingMasterHttpConfiguration() {
        Map<String, String> options = new HashMap<>();
        options.put("application.master.port", "5901");
        options.put("application.master.http-port", "18080");
        ApplicationSpecification withHttpPort =
                SeatunnelApplicationConfig.parse("source {}", options);

        SeaTunnelConfig disabledHttpMaster = new SeaTunnelConfig();
        HttpConfig disabledHttp = new HttpConfig();
        disabledHttp.setEnabled(false);
        disabledHttp.setPort(18080);
        disabledHttpMaster.getEngineConfig().setHttpConfig(disabledHttp);
        IllegalArgumentException disabledFailure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                SeatunnelApplicationConfig.configureMaster(
                                        disabledHttpMaster, "unique-application", withHttpPort));
        assertTrue(
                disabledFailure.getMessage().contains("application.master.http-port"),
                disabledFailure.getMessage());
        assertFalse(disabledHttp.isEnabled());

        SeaTunnelConfig mismatchedPortMaster = new SeaTunnelConfig();
        HttpConfig mismatchedHttp = new HttpConfig();
        mismatchedHttp.setEnabled(true);
        mismatchedHttp.setPort(8080);
        mismatchedPortMaster.getEngineConfig().setHttpConfig(mismatchedHttp);
        IllegalArgumentException mismatchFailure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                SeatunnelApplicationConfig.configureMaster(
                                        mismatchedPortMaster, "unique-application", withHttpPort));
        assertTrue(
                mismatchFailure.getMessage().contains("18080")
                        && mismatchFailure.getMessage().contains("8080"),
                mismatchFailure.getMessage());
        assertEquals(8080, mismatchedHttp.getPort());

        SeaTunnelConfig dynamicPortMaster = new SeaTunnelConfig();
        HttpConfig dynamicHttp = new HttpConfig();
        dynamicHttp.setEnabled(true);
        dynamicHttp.setPort(18080);
        dynamicHttp.setEnableDynamicPort(true);
        dynamicPortMaster.getEngineConfig().setHttpConfig(dynamicHttp);
        IllegalArgumentException dynamicFailure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                SeatunnelApplicationConfig.configureMaster(
                                        dynamicPortMaster, "unique-application", withHttpPort));
        assertTrue(
                dynamicFailure.getMessage().contains("enable-dynamic-port"),
                dynamicFailure.getMessage());
        assertTrue(dynamicHttp.isEnableDynamicPort());

        ApplicationSpecification unsetHttpPort =
                SeatunnelApplicationConfig.parse(
                        "source {}", Collections.singletonMap("application.master.port", "5901"));
        SeaTunnelConfig collidingHttpMaster = new SeaTunnelConfig();
        HttpConfig collidingHttp = new HttpConfig();
        collidingHttp.setEnabled(true);
        collidingHttp.setPort(5901);
        collidingHttpMaster.getEngineConfig().setHttpConfig(collidingHttp);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SeatunnelApplicationConfig.configureMaster(
                                collidingHttpMaster, "unique-application", unsetHttpPort));

        SeaTunnelConfig collidingHttpsMaster = new SeaTunnelConfig();
        HttpConfig collidingHttps = new HttpConfig();
        collidingHttps.setEnabled(false);
        collidingHttps.setEnableHttps(true);
        collidingHttps.setHttpsPort(5901);
        collidingHttpsMaster.getEngineConfig().setHttpConfig(collidingHttps);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        SeatunnelApplicationConfig.configureMaster(
                                collidingHttpsMaster, "unique-application", unsetHttpPort));
    }
}
