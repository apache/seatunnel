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
import org.apache.seatunnel.engine.common.config.server.DedicatedWorkerConfig;
import org.apache.seatunnel.engine.common.config.server.WorkerMode;

import org.junit.jupiter.api.Test;

import java.io.FileInputStream;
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

    @Test
    public void testParseWorkerModeAndDedicatedWorkerConfig() throws Exception {
        String configPath =
                Paths.get(
                                YamlSeaTunnelDomConfigProcessorTest.class
                                        .getResource("/conf/dedicated-worker-config.yaml")
                                        .toURI())
                        .toString();

        SeaTunnelConfig config =
                new YamlSeaTunnelConfigBuilder(new FileInputStream(configPath)).build();
        DedicatedWorkerConfig dedicated = config.getEngineConfig().getDedicatedWorkerConfig();

        assertEquals(WorkerMode.DEDICATED, config.getEngineConfig().getWorkerMode());
        assertEquals(3072, dedicated.getDefaultMemoryMb());
        assertEquals(2, dedicated.getDefaultCpuCores());
        assertEquals(4, dedicated.getDefaultSlots());
        assertEquals(60000, dedicated.getStartupTimeoutMillis());
        assertEquals(10, dedicated.getMaxCountPerJob());
        assertEquals(8192, dedicated.getMaxMemoryMbPerWorker());
        assertEquals(16384, dedicated.getMaxMemoryMbPerHost());
        assertEquals(3, dedicated.getMaxConcurrentLaunchesPerHost());
        assertEquals(2000, dedicated.getRestartBackoffMillis());
        assertEquals(60000, dedicated.getRestartBackoffMaxMillis());
        assertEquals(5, dedicated.getMaxConsecutiveStartupFailures());
        assertEquals("5804-5810", dedicated.getPortRange());
    }
}
