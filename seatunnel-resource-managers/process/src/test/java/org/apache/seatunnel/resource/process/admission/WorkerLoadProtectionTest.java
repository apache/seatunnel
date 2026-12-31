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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.client.JobProcessCgroup;
import org.apache.seatunnel.resource.process.config.JobHeap;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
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
        assertEquals(available, gate.availableBytes());
        assertEquals(1024L << 20, gate.pendingBytes(192, 0, null));
        Path leaf = Path.of("job");
        gate.update(.2, .2, .4, .5, false, available, Map.of(leaf, 512L << 20));
        assertEquals(512L << 20, gate.pendingBytes(192, 0, leaf));
        gate.update(.2, .2, .95, .5, false, available, Map.of());
        assertEquals("system memory", gate.busy());
        assertTrue(gate.availableBytes() < 0);
    }

    @Test
    void startupChargeNeedsASampleTakenAfterTheFirstSuccessfulDeployment() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessMaxHeapMb(16384);
        config.setWorkerLoadMinAvailableMemoryMb(256);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        gate.update(.2, .2, .4, .5, false, 4096L << 20, Map.of());
        long deployed = System.nanoTime();
        assertEquals(3840L << 20, gate.availableBytes());
        assertEquals(2048L << 20, gate.pendingBytes(2048, 0, null));
        assertEquals(2048L << 20, gate.pendingBytes(2048, deployed, null));
        gate.update(.2, .2, .4, .5, false, 2048L << 20, Map.of());
        assertEquals(0, gate.pendingBytes(2048, deployed, null));
        assertEquals(1792L << 20, gate.availableBytes());
        assertEquals(512L << 20, gate.pendingBytes(512, 0, null));
    }

    @Test
    void customProtectionCountsRequireConsecutiveSamplesAndGcPausesImmediately() {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadOverloadSamples(2);
        config.setWorkerLoadRecoverySamples(2);
        WorkerLoadProtection gate = new WorkerLoadProtection(config);
        long available = 2048L << 20;
        gate.update(.2, .95, .4, .5, false, available, Map.of());
        assertNull(gate.busy());
        gate.update(.2, .95, .4, .5, false, available, Map.of());
        assertEquals("worker heap", gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        gate.update(.2, .2, .4, .5, true, available, Map.of());
        assertEquals("worker GC", gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        assertNotNull(gate.busy());
        gate.update(.2, .2, .4, .5, false, available, Map.of());
        assertNull(gate.busy());
        config.setWorkerLoadMaxSampleAgeMs(config.getWorkerLoadSampleIntervalMs());
        assertThrows(IllegalArgumentException.class, () -> WorkerLoadProtection.capacity(config));
        config.setWorkerLoadMaxSampleAgeMs(30000);
        config.setWorkerLoadMaxIpcByteUsage(Double.NaN);
        assertThrows(IllegalArgumentException.class, () -> WorkerLoadProtection.capacity(config));
    }

    @Test
    void jobHeapRespectsWorkerAndCgroupLimitsWithoutChangingDefaults() {
        EngineConfig config = new EngineConfig();

        assertEquals(512, JobHeap.resolve(config, 0));
        assertEquals(192, JobHeap.resolve(config, 192));
        assertThrows(IllegalArgumentException.class, () -> JobHeap.resolve(config, 513));
        config.setJobProcessMaxHeapMb(1024);
        assertEquals(1024, JobHeap.resolve(config, 1024));
        assertEquals(512, JobHeap.resolve(config, 0));
        for (int value : List.of(-1, 1025)) {
            assertThrows(IllegalArgumentException.class, () -> JobHeap.resolve(config, value));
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
