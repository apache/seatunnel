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
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;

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
    void applicationDeploymentIsNotAWorkerExecutionMode() {
        String key = WorkerServerConfigOptions.WORKER_RESOURCE_MANAGER.key();
        String yaml = "seatunnel:\n  engine:\n    " + key + ": kubernetes\n";
        YamlSeaTunnelConfigBuilder builder =
                new YamlSeaTunnelConfigBuilder(
                        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, builder::build);
        assertTrue(failure.getMessage().contains(key));
        assertTrue(failure.getMessage().contains("kubernetes"));
    }

    @Test
    void processWorkersRequirePositiveCapacityAndHeap() {
        EngineConfig defaults = new EngineConfig();
        assertEquals(WorkerExecutionMode.STANDALONE, defaults.getWorkerResourceManager());
        assertEquals(1, defaults.getJobProcessLimit());
        assertEquals(512, defaults.getJobProcessHeapMb());
        assertEquals(0, defaults.getJobProcessMaxSlots());
        assertThrows(IllegalArgumentException.class, () -> defaults.setJobProcessMaxSlots(-1));
        assertThrows(IllegalArgumentException.class, () -> defaults.setJobProcessLimit(0));
        assertThrows(IllegalArgumentException.class, () -> defaults.setJobProcessHeapMb(0));
        String yaml =
                "seatunnel:\n  engine:\n    "
                        + WorkerServerConfigOptions.WORKER_RESOURCE_MANAGER.key()
                        + ": process\n    "
                        + WorkerServerConfigOptions.JOB_PROCESS_LIMIT.key()
                        + ": 3\n    "
                        + WorkerServerConfigOptions.JOB_PROCESS_MAX_SLOTS.key()
                        + ": 4\n    "
                        + WorkerServerConfigOptions.JOB_PROCESS_HEAP_MB.key()
                        + ": 768\n";
        EngineConfig config =
                new YamlSeaTunnelConfigBuilder(
                                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                        .build()
                        .getEngineConfig();
        assertEquals(WorkerExecutionMode.PROCESS, config.getWorkerResourceManager());
        assertEquals(3, config.getJobProcessLimit());
        assertEquals(768, config.getJobProcessHeapMb());
        assertEquals(4, config.getJobProcessMaxSlots());
    }

    @Test
    void processBudgetsAndLoadThresholdsAreParsedFromWorkerSettings() {
        String yaml =
                "seatunnel:\n  engine:\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_MAX_HEAP_MB.key()
                        + ": 1024\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_CGROUP_ROOT.key()
                        + ": /sys/fs/cgroup/seatunnel\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_CPU_MILLIS.key()
                        + ": 750\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_MEMORY_MB.key()
                        + ": 1536\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_TOTAL_CPU_MILLIS.key()
                        + ": 2000\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_TOTAL_MEMORY_MB.key()
                        + ": 4096\n"
                        + "    "
                        + WorkerServerConfigOptions.JOB_PROCESS_MAX_CONCURRENT_STARTS.key()
                        + ": 2\n"
                        + "    "
                        + WorkerServerConfigOptions.WORKER_LOAD_PROTECTION.key()
                        + ":\n"
                        + "      "
                        + "sample-interval-ms: 2500\n"
                        + "      "
                        + WorkerServerConfigOptions.WORKER_LOAD_MAX_SYSTEM_CPU_USAGE.key()
                        + ": 0.71\n"
                        + "      "
                        + WorkerServerConfigOptions.WORKER_LOAD_MAX_SYSTEM_MEMORY_USAGE.key()
                        + ": 0.72\n"
                        + "      "
                        + WorkerServerConfigOptions.WORKER_LOAD_MAX_JVM_HEAP_USAGE.key()
                        + ": 0.73\n"
                        + "      "
                        + WorkerServerConfigOptions.WORKER_LOAD_MAX_DISK_USAGE.key()
                        + ": 0.84\n"
                        + "      "
                        + WorkerServerConfigOptions.WORKER_LOAD_MIN_AVAILABLE_MEMORY_MB.key()
                        + ": 128\n"
                        + "    job-process-ipc:\n      max-pending-requests: 512\n      heap-ratio: 0.4\n"
                        + "    job-process-flow-control:\n      max-concurrent-split-requests: 5\n";
        EngineConfig config =
                new YamlSeaTunnelConfigBuilder(
                                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                        .build()
                        .getEngineConfig();
        assertEquals(1024, config.getJobProcessMaxHeapMb());
        assertEquals("/sys/fs/cgroup/seatunnel", config.getJobProcessCgroupRoot());
        assertEquals(750, config.getJobProcessCpuMillis());
        assertEquals(1536, config.getJobProcessMemoryMb());
        assertEquals(2000, config.getJobProcessTotalCpuMillis());
        assertEquals(4096, config.getJobProcessTotalMemoryMb());
        assertEquals(2, config.getJobProcessMaxConcurrentStarts());
        assertEquals(2500, config.getWorkerLoadSampleIntervalMs());
        assertEquals(512, config.getJobProcessIpcConfig().getMaxPendingRequests());
        assertEquals(0.4, config.getJobProcessIpcConfig().getHeapRatio());
        assertEquals(5, config.getJobProcessIpcConfig().getMaxConcurrentSplitRequests());
        assertEquals(16, config.getJobProcessIpcConfig().getMaxConcurrentBarriers());
        assertEquals(0.71, config.getWorkerLoadMaxSystemCpuUsage());
        assertEquals(0.72, config.getWorkerLoadMaxSystemMemoryUsage());
        assertEquals(0.73, config.getWorkerLoadMaxJvmHeapUsage());
        assertEquals(0.84, config.getWorkerLoadMaxDiskUsage());
        assertEquals(128, config.getWorkerLoadMinAvailableMemoryMb());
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
