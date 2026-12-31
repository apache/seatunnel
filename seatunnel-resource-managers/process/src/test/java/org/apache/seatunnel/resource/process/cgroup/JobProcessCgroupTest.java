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

package org.apache.seatunnel.resource.process.cgroup;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.config.ProcessSpecification;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.worker.lifecycle.ProcessLauncher;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises the delegated cgroup v2 subtree supplied by a Linux test host. */
@EnabledOnOs(OS.LINUX)
@EnabledIfEnvironmentVariable(named = "SEATUNNEL_TEST_CGROUP_ROOT", matches = ".+")
class JobProcessCgroupTest {
    @Test
    void childStartsInItsOwnCgroupAndReleasesItOnExit() throws Exception {
        EngineConfig config = new EngineConfig();
        config.setJobProcessCgroupRoot(System.getenv("SEATUNNEL_TEST_CGROUP_ROOT"));
        config.setJobProcessCpuMillis(500);
        config.setJobProcessHeapMb(192);
        config.setJobProcessMemoryMb(512);
        CgroupManager groups = CgroupManager.from(config).orElseThrow();
        ProcessSpecification spec =
                new ProcessSpecification(
                        31L,
                        192,
                        1,
                        15000L,
                        IpcSettings.resolve(
                                config, Runtime.getRuntime().maxMemory(), 1, 192L << 20));
        InternalSerializationService serializer =
                (InternalSerializationService) new DefaultSerializationServiceBuilder().build();
        try {
            TaskExecutorProcess child =
                    new ProcessLauncher(config, serializer, 5801, Optional.of(groups)).launch(spec);
            Path leaf = groups.current(31L).path();
            try {
                assertNotNull(leaf);
                assertEquals("50000 100000", Files.readString(leaf.resolve("cpu.max")).trim());
                assertEquals("536870912", Files.readString(leaf.resolve("memory.max")).trim());
                String pid = Long.toString(child.getProcess().pid());
                await().atMost(5, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        Files.readAllLines(leaf.resolve("cgroup.procs"))
                                                .contains(pid));
            } finally {
                child.release().get(15, TimeUnit.SECONDS);
            }
            assertFalse(Files.exists(leaf));
            assertTrue(groups.snapshot().isEmpty());
        } finally {
            serializer.dispose();
        }
    }
}
