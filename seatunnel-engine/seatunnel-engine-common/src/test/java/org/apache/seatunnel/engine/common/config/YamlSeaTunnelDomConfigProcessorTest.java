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

import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link YamlSeaTunnelDomConfigProcessor} focusing on Metadata config parsing. */
public class YamlSeaTunnelDomConfigProcessorTest {

    @Test
    public void testParseMetadataConfigWithNestedProvider() throws Exception {
        String configPath =
                Paths.get(
                                YamlSeaTunnelDomConfigProcessorTest.class
                                        .getResource("/conf/datasource-nested-config.yaml")
                                        .toURI())
                        .toString();

        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(new FileInputStream(configPath)).build();
        MetadataConfig metadataConfig = config.getEngineConfig().getMetadataConfig();

        // Verify basic settings
        assertTrue(metadataConfig.isEnabled());
        assertEquals("test_kind", metadataConfig.getKind());

        // Verify nested provider properties are parsed correctly
        assertEquals(3, metadataConfig.getProperties().size());
        assertEquals("http://127.0.0.1:8090", metadataConfig.getProperties().get("test_config1"));
        assertEquals("test_metalake", metadataConfig.getProperties().get("test_config2"));
        assertEquals("test", metadataConfig.getProperties().get("test_config3"));
    }

    /**
     * The deprecated {@code job-metrics-partition-count} option is documented as ignored, so no
     * value of it may abort the configuration load: a non-numeric value fails inside the parse, and
     * a non-positive one fails inside the deprecated setter.
     */
    @Test
    public void testDeprecatedJobMetricsPartitionCountNeverFailsTheConfigLoad() {
        int defaultValue =
                ServerConfigOptions.MasterServerConfigOptions.JOB_METRICS_PARTITION_COUNT
                        .defaultValue();

        assertEquals(
                defaultValue,
                buildEngineConfig("job-metrics-partition-count: abc")
                        .getEngineConfig()
                        .getJobMetricsPartitionCount(),
                "A non-numeric value of an ignored option must not fail the configuration load");
        assertEquals(
                defaultValue,
                buildEngineConfig("job-metrics-partition-count: 0")
                        .getEngineConfig()
                        .getJobMetricsPartitionCount(),
                "A non-positive value of an ignored option must not fail the configuration load");
        assertEquals(
                10,
                buildEngineConfig("job-metrics-partition-count: 10")
                        .getEngineConfig()
                        .getJobMetricsPartitionCount(),
                "A valid value must still be readable through the deprecated getter");
    }

    private static SeaTunnelConfig buildEngineConfig(String engineOption) {
        String yaml = "seatunnel:\n  engine:\n    " + engineOption + "\n";
        return new YamlSeaTunnelConfigBuilder(
                        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                .build();
    }
}
