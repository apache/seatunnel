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
import org.apache.seatunnel.resource.process.config.AdmissionSettings;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Memory;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkerLoadProtectionTest {
    private static final long FREE = 1536L << 20;

    @Test
    void cpuPressureRecoversOnlyAfterConsecutiveHealthyHeartbeats() {
        WorkerLoadProtection gate =
                new WorkerLoadProtection(AdmissionSettings.resolve(new EngineConfig()));
        assertNotNull(gate.busy());
        for (int i = 0; i < 3; i++) {
            gate.update(sample(.9, .2, .4, .5, 0));
        }
        assertEquals("CPU load", gate.busy());
        for (int i = 0; i < 5; i++) {
            gate.update(sample(.2, .2, .4, .5, 0));
        }
        gate.refreshMemory(memory(FREE, .2));
        assertEquals("CPU load", gate.busy());
        gate.update(sample(.2, .2, .4, .5, 0));
        assertNull(gate.busy());
        assertEquals(FREE, gate.availableBytes());
    }

    @Test
    void launchCheckCanOnlyTightenUnboundedHeadroomUntilTheNextHeartbeat() {
        WorkerLoadProtection gate =
                new WorkerLoadProtection(AdmissionSettings.resolve(new EngineConfig()));
        gate.update(sample(.2, .2, .4, .5, 0));
        long started = gate.sampledAt();
        gate.refreshMemory(memory(FREE / 2, .6));
        gate.refreshMemory(memory(FREE, .3));
        assertEquals(FREE / 2, gate.availableBytes());
        assertEquals(started, gate.sampledAt());
        gate.refreshMemory(memory(FREE, .99));
        gate.refreshMemory(memory(FREE, .3));
        assertEquals("system memory", gate.busy());
        assertTrue(gate.availableBytes() < 0);
        gate.update(sample(.2, .2, .4, .5, 0));
        assertEquals(FREE, gate.availableBytes());
    }

    @Test
    void freshMemoryCannotReplaceAFailedOrExpiredHeartbeat() {
        AdmissionSettings settings = AdmissionSettings.resolve(new EngineConfig());
        WorkerLoadProtection gate = new WorkerLoadProtection(settings);
        gate.update(
                new WorkerLoadSnapshot(
                        System.nanoTime() - settings.maxAgeNanos() - 1,
                        .2,
                        .2,
                        .5,
                        0,
                        memory(FREE, .4)));
        gate.refreshMemory(memory(FREE, .1));
        assertEquals("load sample missing or stale", gate.busy());
        assertNull(gate.systemLoad());
        assertTrue(gate.availableBytes() < 0);
        gate.update(sample(.2, .2, .4, .5, 0));
        gate.invalidate();
        gate.refreshMemory(memory(FREE, .1));
        assertEquals(-1, gate.sampleAgeMillis());
        assertNotNull(gate.busy());
        gate.update(sample(.2, .2, .4, .5, 0));
        assertNull(gate.busy());
        assertNotNull(gate.systemLoad());
    }

    @Test
    void diskAndMemoryPressurePauseImmediately() {
        WorkerLoadProtection gate =
                new WorkerLoadProtection(AdmissionSettings.resolve(new EngineConfig()));
        gate.update(sample(.2, .2, .4, .99, 0));
        assertEquals("disk usage", gate.busy());
        assertTrue(gate.availableBytes() < 0);
        gate.update(sample(.2, .2, .95, .5, 0));
        assertEquals("system memory", gate.busy());
        assertTrue(gate.availableBytes() < 0);
    }

    @Test
    void gcRestartsRecoveryAndHeapPressureRequiresConsecutiveSamples() {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadOverloadSamples(2);
        config.setWorkerLoadRecoverySamples(2);
        AdmissionSettings settings = AdmissionSettings.resolve(config);
        WorkerLoadProtection gate = new WorkerLoadProtection(settings);
        gate.update(sample(.2, .95, .4, .5, 0));
        assertNull(gate.busy());
        gate.update(sample(.2, .95, .4, .5, 0));
        assertEquals("worker heap", gate.busy());
        gate.update(sample(.2, .2, .4, .5, 0));
        gate.update(sample(.2, .2, .4, .5, settings.maxGcMillis()));
        assertEquals("worker GC", gate.busy());
        gate.update(sample(.2, .2, .4, .5, 0));
        assertNotNull(gate.busy());
        gate.update(sample(.2, .2, .4, .5, 0));
        assertNull(gate.busy());
    }

    private static WorkerLoadSnapshot sample(
            double cpu, double heap, double used, double disk, long gc) {
        return new WorkerLoadSnapshot(System.nanoTime(), cpu, heap, disk, gc, memory(FREE, used));
    }

    private static Memory memory(long available, double used) {
        return new Memory(available, used, List.of(), Map.of());
    }
}
