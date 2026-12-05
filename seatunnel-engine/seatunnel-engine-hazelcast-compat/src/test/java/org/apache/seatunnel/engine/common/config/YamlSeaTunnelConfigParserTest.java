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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.config.InvalidConfigurationException;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static com.hazelcast.internal.config.DeclarativeConfigUtil.YAML_ACCEPTED_SUFFIXES;

public class YamlSeaTunnelConfigParserTest {

    @Test
    void isolatesDefaultHttpConfigurationBetweenMembers() {
        String yaml = "seatunnel:\n  engine: {}\n";
        HttpConfig first =
                ConfigProvider.locateAndGetSeaTunnelConfigFromString(yaml)
                        .getEngineConfig()
                        .getHttpConfig();
        HttpConfig second =
                ConfigProvider.locateAndGetSeaTunnelConfigFromString(yaml)
                        .getEngineConfig()
                        .getHttpConfig();

        Assertions.assertNotSame(first, second);
        first.setEnabled(true);
        Assertions.assertFalse(second.isEnabled());
    }

    @Test
    public void testBackendSelection() {
        EngineConfig defaults = parseBackends("    cluster: {}\n");
        Assertions.assertEquals("hazelcast", defaults.getClusterBackend());
        Assertions.assertEquals("hazelcast", defaults.getStoreBackend());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parseBackends("    store:\n      backend: external-store\n"));
        Assertions.assertThrows(
                InvalidConfigurationException.class,
                () -> parseBackends("    store:\n      task-metrics-backend: external-store\n"));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parseBackends("    cluster:\n      backend: uninstalled-cluster\n"));
    }

    @Test
    void derivesRpcTransportFromTheCoordinationBackend() {
        EngineConfig defaults = parseBackends("    cluster:\n      backend: hazelcast\n");
        Assertions.assertEquals("hazelcast", defaults.getRpcTransport());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parseBackends("    rpc:\n      transport: external-transport\n"));
        EngineConfig selected =
                parseBackends("    rpc:\n      port: 6101\n      request-timeout-millis: 1200\n");
        Assertions.assertEquals("hazelcast", selected.getRpcTransport());
        Assertions.assertEquals("hazelcast", selected.getStoreBackend());
        Assertions.assertEquals(6101, selected.getRpcPort());
        Assertions.assertEquals(1200, selected.getRpcRequestTimeoutMillis());
        Assertions.assertThrows(
                InvalidConfigurationException.class,
                () -> parseBackends("    rpc:\n      unknown-option: value\n"));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> parseBackends("    rpc:\n      port: 65536\n"));
    }

    private EngineConfig parseBackends(String sections) {
        String yaml = "seatunnel:\n  engine:\n" + sections;
        return new YamlSeaTunnelConfigBuilder(
                        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                .build()
                .getEngineConfig();
    }

    @Test
    public void testSeaTunnelConfig() {
        YamlSeaTunnelConfigLocator yamlConfigLocator = new YamlSeaTunnelConfigLocator();
        SeaTunnelConfig config;
        if (yamlConfigLocator.locateInWorkDirOrOnClasspath()) {
            // 2. Try loading YAML config from the working directory or from the classpath
            config = new YamlSeaTunnelConfigBuilder(yamlConfigLocator).setProperties(null).build();
        } else {
            throw new RuntimeException("can't find yaml in resources");
        }
        Assertions.assertNotNull(config);

        Assertions.assertEquals(1, config.getEngineConfig().getBackupCount());

        Assertions.assertEquals(2, config.getEngineConfig().getPrintExecutionInfoInterval());

        Assertions.assertFalse(config.getEngineConfig().getSlotServiceConfig().isDynamicSlot());

        Assertions.assertEquals(5, config.getEngineConfig().getSlotServiceConfig().getSlotNum());

        Assertions.assertEquals(
                6000, config.getEngineConfig().getCheckpointConfig().getCheckpointInterval());

        Assertions.assertEquals(
                7000, config.getEngineConfig().getCheckpointConfig().getCheckpointTimeout());

        Assertions.assertEquals(
                64, config.getEngineConfig().getCheckpointConfig().getMonitorHistorySize());

        Assertions.assertEquals(
                "hdfs", config.getEngineConfig().getCheckpointConfig().getStorage().getStorage());

        Assertions.assertEquals(
                3,
                config.getEngineConfig()
                        .getCheckpointConfig()
                        .getStorage()
                        .getMaxRetainedCheckpoints());
        Assertions.assertEquals(
                "file:///",
                config.getEngineConfig()
                        .getCheckpointConfig()
                        .getStorage()
                        .getStoragePluginConfig()
                        .get("fs.defaultFS"));

        Assertions.assertFalse(
                config.getEngineConfig().getTelemetryConfig().getMetric().isEnabled());
        Assertions.assertTrue(config.getEngineConfig().getHttpConfig().isEnabled());
        Assertions.assertTrue(config.getEngineConfig().getHttpConfig().isEnableDynamicPort());
        Assertions.assertEquals(8080, config.getEngineConfig().getHttpConfig().getPort());
        Assertions.assertEquals(200, config.getEngineConfig().getHttpConfig().getPortRange());
        Assertions.assertEquals(8443, config.getEngineConfig().getHttpConfig().getHttpsPort());
        // An http option without a matching branch in parseHttpConfig is silently dropped with an
        // "Unrecognized element" warning, so parsing it is worth asserting explicitly.
        Assertions.assertEquals(
                32, config.getEngineConfig().getHttpConfig().getLogResponseMaxSizeMb());
        Assertions.assertEquals(
                32L * 1024 * 1024,
                config.getEngineConfig().getHttpConfig().getLogResponseMaxSizeBytes());
        Assertions.assertEquals(
                30, config.getEngineConfig().getCoordinatorServiceConfig().getCoreThreadNum());
        Assertions.assertEquals(
                1000, config.getEngineConfig().getCoordinatorServiceConfig().getMaxThreadNum());
    }

    @Test
    public void testLogResponseLimitByteConversion() {
        HttpConfig httpConfig = new HttpConfig();
        Assertions.assertEquals(64L * 1024 * 1024, httpConfig.getLogResponseMaxSizeBytes());

        for (int unlimited : new int[] {0, -1, Integer.MIN_VALUE}) {
            httpConfig.setLogResponseMaxSizeMb(unlimited);
            Assertions.assertEquals(-1L, httpConfig.getLogResponseMaxSizeBytes());
        }

        httpConfig.setLogResponseMaxSizeMb(Integer.MAX_VALUE);
        Assertions.assertEquals(
                Integer.MAX_VALUE * 1024L * 1024L, httpConfig.getLogResponseMaxSizeBytes());
    }

    @Test
    public void testCustomizeClientConfig() throws IOException {
        YamlClientConfigBuilder yamlClientConfigBuilder =
                new YamlClientConfigBuilder("customize-client.yaml");
        ClientConfig clientConfig = yamlClientConfigBuilder.build();

        Assertions.assertEquals("customize", clientConfig.getClusterName());
        Assertions.assertEquals(
                3000L,
                clientConfig
                        .getConnectionStrategyConfig()
                        .getConnectionRetryConfig()
                        .getClusterConnectTimeoutMillis());
    }

    @Test
    public void testCustomizeSeaTunnelYaml() throws IOException {
        YamlSeaTunnelConfigLocator yamlConfigLocator =
                new YamlSeaTunnelConfigLocator() {
                    @Override
                    protected boolean locateInWorkDir() {
                        return loadFromWorkingDirectory(
                                "customize-seatunnel", YAML_ACCEPTED_SUFFIXES);
                    }

                    @Override
                    protected boolean locateOnClasspath() {
                        return loadConfigurationFromClasspath(
                                "customize-seatunnel", YAML_ACCEPTED_SUFFIXES);
                    }
                };
        SeaTunnelConfig config;
        if (yamlConfigLocator.locateInWorkDirOrOnClasspath()) {
            // 2. Try loading YAML config from the working directory or from the classpath
            config = new YamlSeaTunnelConfigBuilder(yamlConfigLocator).setProperties(null).build();
        } else {
            throw new RuntimeException("can't find yaml in resources");
        }

        Assertions.assertFalse(config.getEngineConfig().getSlotServiceConfig().isDynamicSlot());
        // test the default slot number should be 2 * availableProcessors
        Assertions.assertEquals(
                Runtime.getRuntime().availableProcessors() * 2,
                config.getEngineConfig().getSlotServiceConfig().getSlotNum());
        // This yaml has no checkpoint block at all, so it pins the default that
        // keeps behaviour identical to the previously hard-coded value.
        Assertions.assertEquals(
                ServerConfigOptions.MasterServerConfigOptions.CHECKPOINT_MONITOR_HISTORY_SIZE
                        .defaultValue()
                        .intValue(),
                config.getEngineConfig().getCheckpointConfig().getMonitorHistorySize());
        Assertions.assertEquals(
                32, config.getEngineConfig().getCheckpointConfig().getMonitorHistorySize());
    }

    @Test
    public void testCheckpointMonitorHistorySizeIsBounded() {
        CheckpointConfig checkpointConfig = new CheckpointConfig();
        int max = ServerConfigOptions.MasterServerConfigOptions.MAX_CHECKPOINT_MONITOR_HISTORY_SIZE;

        // The bounds exist because the history lives in the cluster-wide
        // checkpoint overview IMap, whose whole value is re-serialised on every
        // checkpoint event -- an oversized window would multiply master CPU and
        // replication traffic silently.
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> checkpointConfig.setMonitorHistorySize(0));
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> checkpointConfig.setMonitorHistorySize(-1));
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> checkpointConfig.setMonitorHistorySize(max + 1));

        checkpointConfig.setMonitorHistorySize(1);
        Assertions.assertEquals(1, checkpointConfig.getMonitorHistorySize());
        checkpointConfig.setMonitorHistorySize(max);
        Assertions.assertEquals(max, checkpointConfig.getMonitorHistorySize());
    }

    @Test
    public void testCustomizeHttpsServerConfig() throws IOException {
        YamlSeaTunnelConfigLocator yamlConfigLocator = new YamlSeaTunnelConfigLocator();
        ReflectionUtils.invoke(
                yamlConfigLocator, "loadDefaultConfigurationFromClasspath", "seatunnel-https.yaml");
        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(yamlConfigLocator).setProperties(null).build();
        Assertions.assertTrue(config.getEngineConfig().getHttpConfig().isEnableHttps());
        Assertions.assertEquals(18443, config.getEngineConfig().getHttpConfig().getHttpsPort());
        Assertions.assertEquals(
                "/seatunnel/seatunnel.keystore",
                config.getEngineConfig().getHttpConfig().getKeyStorePath());
        Assertions.assertEquals(
                "123456", config.getEngineConfig().getHttpConfig().getKeyStorePassword());
    }
}
