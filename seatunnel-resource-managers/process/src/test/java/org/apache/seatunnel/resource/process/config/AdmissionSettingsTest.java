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

package org.apache.seatunnel.resource.process.config;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class AdmissionSettingsTest {
    @Test
    void rejectStaleIntervalsAndInvalidRatios() {
        EngineConfig config = new EngineConfig();
        config.setWorkerLoadMaxSampleAgeMs(config.getWorkerLoadSampleIntervalMs());
        assertThrows(IllegalArgumentException.class, () -> AdmissionSettings.resolve(config));
        config.setWorkerLoadMaxSampleAgeMs(30000);
        config.setWorkerLoadMaxIpcByteUsage(Double.NaN);
        assertThrows(IllegalArgumentException.class, () -> AdmissionSettings.resolve(config));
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
        assertThrows(IllegalArgumentException.class, () -> CgroupManager.from(config));
        config.setJobProcessMaxHeapMb(256);
        assertThrows(IllegalArgumentException.class, config::jobProcessHeapLimitMb);
    }
}
