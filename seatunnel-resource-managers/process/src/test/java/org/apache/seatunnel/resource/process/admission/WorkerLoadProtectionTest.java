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

package org.apache.seatunnel.resource.process.admission;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.client.JobProcessCgroup;
import org.apache.seatunnel.resource.process.config.JobHeap;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerLoadProtectionTest {
    @Test
    void pressureRecoversOnlyAfterHealthySamplesAndPendingMemoryIsCharged() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(8);
        config.setJobProcessTotalCpuMillis(2000);
        config.setJobProcessTotalMemoryMb(3072);
        config.setJobProcessMemoryMb(1024);
        config.setJobProcessCpuMillis(1000);
        assertEquals(2, WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(1023);
        assertThrows(IllegalArgumentException.class, () -> WorkerLoadProtection.capacity(config));
        config.setJobProcessTotalMemoryMb(3072);
        config.setWorkerLoadEnabled(true);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        assertNotNull(gate.busy());
        long available = 1536L * 1024 * 1024;
        for (int i = 0; i < 3; i++) {
            gate.update(.9, .2, .4, .5, false, available, Map.of());
        }
        assertEquals("CPU load", gate.busy());
        for (int i = 0; i < 5; i++) {
            gate.update(.2, .2, .4, .5, false, available, Map.of());
        }
        assertNotNull(gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        assertNull(gate.busy());
        assertEquals(1L, gate.remaining(0, 0, 0));
        assertEquals(0L, gate.remaining(1, 1, 0));
        assertEquals(1L, gate.remaining(1, 0, 512L * 1024 * 1024));
        gate.update(.2, .2, .95, .5, false, available, Map.of());
        assertEquals("system memory", gate.busy());
        assertTrue(gate.remaining(1, 0, available) < 0);
    }

    @Test
    void jobHeapRespectsWorkerAndCgroupLimitsWithoutChangingDefaults() {
        EngineConfig config = new EngineConfig();
        String key = EnvCommonOptions.JOB_PROCESS_HEAP_MB.key();
        assertEquals(512, JobHeap.resolve(config, Map.of()));
        assertEquals(192, JobHeap.resolve(config, Map.of(key, 192)));
        assertThrows(
                IllegalArgumentException.class, () -> JobHeap.resolve(config, Map.of(key, 513)));
        config.setJobProcessMaxHeapMb(1024);
        assertEquals(1024, JobHeap.resolve(config, Map.of(key, "1024")));
        assertEquals(512, JobHeap.resolve(config, Map.of()));
        for (Object value : List.of(0, -1, 1025, "2g", 1.5, 4294967297L)) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> JobHeap.resolve(config, Map.of(key, value)));
        }
        config.setJobProcessLimit(1);
        config.setJobProcessCpuMillis(500);
        config.setJobProcessCgroupRoot("/sys/fs/cgroup/jobs");
        config.setJobProcessMemoryMb(1024);
        assertThrows(IllegalArgumentException.class, () -> JobProcessCgroup.from(config));
        config.setJobProcessMaxHeapMb(256);
        assertThrows(IllegalArgumentException.class, config::jobProcessHeapLimitMb);
    }
}
