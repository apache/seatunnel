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

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Unit tests for {@link YamlSeaTunnelDomConfigProcessor} focusing on Metadata config parsing. */
public class YamlSeaTunnelDomConfigProcessorTest {

    @Test
    void jobProcessesRequireExplicitCapacity() {
        EngineConfig defaults = new EngineConfig();
        assertEquals("", defaults.getJobProcessCgroupRoot());
        assertEquals(0, defaults.getJobProcessCpuMillis());
        assertEquals(0, defaults.getJobProcessMemoryMb());
        assertEquals(0, defaults.getJobProcessLimit());
        assertEquals(512, defaults.jobProcessHeapLimitMb());
        assertEquals(512, defaults.getJobProcessHeapMb());
        assertThrows(IllegalArgumentException.class, () -> defaults.setJobProcessLimit(-1));
        assertThrows(IllegalArgumentException.class, () -> defaults.setJobProcessHeapMb(0));

        String yaml =
                "seatunnel:\n  engine:\n    job-process-limit: 2\n    job-process-heap-mb: 384\n"
                        + "    job-process-max-heap-mb: 640\n"
                        + "    job-process-cgroup-root: /sys/fs/cgroup/jobs\n"
                        + "    job-process-cpu-millis: 750\n    job-process-memory-mb: 768\n"
                        + "    job-process-total-memory-mb: 1536\n    job-process-total-cpu-millis: 1500\n"
                        + "    job-process-max-concurrent-starts: 1\n    job-process-max-slots: 3\n"
                        + "    worker-load-protection:\n      enabled: true\n"
                        + "      max-system-cpu-usage: 0.71\n      max-jvm-heap-usage: 0.72\n"
                        + "      max-system-memory-usage: 0.73\n      max-disk-usage: 0.74\n"
                        + "      min-available-memory-mb: 256\n";
        EngineConfig parsed =
                new YamlSeaTunnelConfigBuilder(
                                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                        .build()
                        .getEngineConfig();
        assertEquals(2, parsed.getJobProcessLimit());
        assertEquals(640, parsed.jobProcessHeapLimitMb());
        assertEquals(384, parsed.getJobProcessHeapMb());
        assertEquals("/sys/fs/cgroup/jobs", parsed.getJobProcessCgroupRoot());
        assertEquals(750, parsed.getJobProcessCpuMillis());
        assertEquals(768, parsed.getJobProcessMemoryMb());
        assertEquals(1536, parsed.getJobProcessTotalMemoryMb());
        assertEquals(1500, parsed.getJobProcessTotalCpuMillis());
        assertEquals(1, parsed.getJobProcessMaxConcurrentStarts());
        assertEquals(3, parsed.getJobProcessMaxSlots());
        assertTrue(parsed.isWorkerLoadEnabled());
        assertEquals(0.71, parsed.getWorkerLoadMaxSystemCpuUsage());
        assertEquals(0.72, parsed.getWorkerLoadMaxJvmHeapUsage());
        assertEquals(0.73, parsed.getWorkerLoadMaxSystemMemoryUsage());
        assertEquals(0.74, parsed.getWorkerLoadMaxDiskUsage());
        assertEquals(256, parsed.getWorkerLoadMinAvailableMemoryMb());
    }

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
}
