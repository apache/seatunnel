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
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Limit;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Memory;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ProcessCapacityTest {
    @Test
    void subtractOnlyTheUnusedPortionOfTheCgroupLimit() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessLimit(8);
        config.setJobProcessMemoryMb(1024);
        config.setJobProcessCpuMillis(1000);
        config.setJobProcessTotalCpuMillis(2000);
        config.setJobProcessTotalMemoryMb(3072);
        AdmissionSettings limits = AdmissionSettings.resolve(config);
        assertEquals(2, limits.processLimit());
        ProcessCapacity capacity = new ProcessCapacity(limits, 1, 192, 10, 1536L << 20);
        capacity.reserve(192, 0, 512L << 20);
        assertEquals(1024L << 20, capacity.remainingBytes());
        assertEquals(1, capacity.available());
        ProcessCapacity starting = new ProcessCapacity(limits, 1, 192, 10, 1536L << 20);
        starting.reserve(192, 0, 0);
        assertEquals(512L << 20, starting.remainingBytes());
        assertEquals(0, starting.available());
        config.setJobProcessTotalMemoryMb(1023);
        assertThrows(IllegalArgumentException.class, () -> AdmissionSettings.resolve(config));
    }

    @Test
    void startupChargeNeedsASampleTakenAfterTheFirstSuccessfulDeployment() {
        EngineConfig config = new EngineConfig();
        config.setJobProcessMaxHeapMb(16384);
        config.setWorkerLoadMinAvailableMemoryMb(256);
        AdmissionSettings limits = AdmissionSettings.resolve(config);
        long free =
                ProcessCapacity.headroom(limits, new Memory(4096L << 20, .4, List.of(), Map.of()));
        assertEquals(3840L << 20, free);
        ProcessCapacity before = new ProcessCapacity(limits, 1, 512, 10, free);
        before.reserve(2048, 11, 0);
        assertEquals(1792L << 20, before.remainingBytes());
        ProcessCapacity after = new ProcessCapacity(limits, 1, 512, 12, 1792L << 20);
        after.reserve(2048, 11, 0);
        assertEquals(1792L << 20, after.remainingBytes());
        after.reserve(512, 0, 0);
        assertEquals(1280L << 20, after.remainingBytes());
    }

    @Test
    void mostRestrictiveContainerWinsWithoutDoubleChargingItsReserve() {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadMinAvailableMemoryMb(256);
        config.setWorkerLoadMaxSystemMemoryUsage(.75);
        AdmissionSettings settings = AdmissionSettings.resolve(config);
        Memory memory =
                new Memory(
                        8192L << 20,
                        .6,
                        List.of(
                                new Limit(4096L << 20, 2048L << 20),
                                new Limit(2048L << 20, 896L << 20)),
                        Map.of());
        assertEquals(384L << 20, ProcessCapacity.headroom(settings, memory));
    }
}
