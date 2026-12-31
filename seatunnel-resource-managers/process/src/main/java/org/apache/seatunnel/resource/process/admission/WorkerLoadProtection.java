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

import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.resource.process.cgroup.JobProcessCgroup;
import org.apache.seatunnel.resource.process.config.AdmissionSettings;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Memory;

import lombok.extern.slf4j.Slf4j;

import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Decides whether worker pressure pauses new allocations. The allocation monitor guards all state,
 * including the memory reading used by the next capacity calculation.
 */
@Slf4j
public final class WorkerLoadProtection {
    private final AdmissionSettings settings;
    private long sampledAt;
    private double cpu;
    private Memory memory;
    private long available;
    private int high;
    private int low;
    private String pressure;
    private boolean memoryExhausted;
    private boolean diskExhausted;

    public WorkerLoadProtection(AdmissionSettings settings) {
        this.settings = settings;
    }

    /** Only a full heartbeat advances the overload and recovery counters. */
    public void update(WorkerLoadSnapshot sample) {
        sampledAt = sample.startedAt();
        memory = sample.memory();
        available = ProcessCapacity.headroom(settings, memory);
        cpu = sample.cpu();
        memoryExhausted = memory.used() > settings.memoryLimit();
        diskExhausted = sample.disk() > settings.diskLimit();
        boolean gcPressure = sample.gcMillis() >= settings.maxGcMillis();
        boolean hot = cpu > settings.cpuLimit() || sample.heap() > settings.heapLimit();
        boolean cool =
                cpu < lower(settings.cpuLimit(), .10)
                        && sample.heap() < lower(settings.heapLimit(), .10)
                        && memory.used() < lower(settings.memoryLimit(), .10)
                        && sample.disk() < lower(settings.diskLimit(), .05)
                        && !gcPressure;
        high = hot ? high + 1 : 0;
        low = cool ? low + 1 : 0;
        String previous = pressure;
        if (memoryExhausted) {
            pressure = "system memory";
        } else if (diskExhausted) {
            pressure = "disk usage";
        } else if (gcPressure) {
            pressure = "worker GC";
        } else if (high >= settings.overloadSamples()) {
            pressure = cpu > settings.cpuLimit() ? "CPU load" : "worker heap";
        } else if (low >= settings.recoverySamples()) {
            pressure = null;
        }
        if (!Objects.equals(previous, pressure)) {
            log.info("Worker load protection: {} -> {}", previous, pressure);
        }
    }

    /**
     * A launch check cannot renew a stale heartbeat or clear a pause. Without per-generation
     * measurements, only a full sample may replenish the available memory.
     */
    public void refreshMemory(Memory reading) {
        if (memory == null) {
            return;
        }
        memory = reading;
        long headroom = ProcessCapacity.headroom(settings, reading);
        available = settings.processMemoryMb() == 0 ? Math.min(available, headroom) : headroom;
        memoryExhausted |= reading.used() > settings.memoryLimit();
    }

    /** Discard the failed sample and require a full heartbeat before admitting work again. */
    public void invalidate() {
        memory = null;
        high = 0;
        low = 0;
    }

    private static double lower(double threshold, double margin) {
        return Math.max(threshold / 2, threshold - margin);
    }

    private boolean stale() {
        return memory == null || System.nanoTime() - sampledAt > settings.maxAgeNanos();
    }

    public long sampledAt() {
        return sampledAt;
    }

    public long sampleAgeMillis() {
        return memory == null ? -1 : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sampledAt);
    }

    public SystemLoadInfo systemLoad() {
        return stale() ? null : new SystemLoadInfo(memory.used(), cpu);
    }

    public String busy() {
        if (stale()) {
            return "load sample missing or stale";
        }
        if (available < 0) {
            return "minimum available memory";
        }
        return memoryExhausted ? "system memory" : pressure;
    }

    public long availableBytes() {
        return stale() || memoryExhausted || diskExhausted ? -1 : available;
    }

    public long usageBytes(JobProcessCgroup group) {
        return memory == null ? 0 : memory.usageBytes(group);
    }

    public boolean full(JobProcessCgroup group) {
        return usageBytes(group)
                > ((long) settings.processMemoryMb() << 20) * settings.memoryLimit();
    }
}
