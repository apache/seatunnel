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
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Worker-local pressure gate. Heartbeat sampling may block on the OS, so allocation and lease
 * handlers consult only the last immutable sample. This gate never stops an existing process.
 */
@Slf4j
public final class WorkerLoadProtection {

    private static final long MIB = 1024L * 1024;
    private final long maxAge;

    private final EngineConfig config;
    private final WorkerLoadSampler sampler;
    private final long perProcess;
    private volatile LoadSample latest;
    // An OS read may span a grant. Publish under the same short monitor as admission so
    // headroom and per-leaf credits always come from the same sampling round.
    private final Object publicationLock;
    // Only the sampler changes the hysteresis counters.
    private int high;
    private int low;
    private String pressure;
    private boolean sampleFailed;

    WorkerLoadProtection(EngineConfig config) {
        this(config, new Object());
    }

    public WorkerLoadProtection(EngineConfig config, Object publicationLock) {
        this.publicationLock = publicationLock;
        this.config = config;
        this.sampler = new WorkerLoadSampler(config);
        this.maxAge = TimeUnit.MILLISECONDS.toNanos(config.getWorkerLoadMaxSampleAgeMs());
        this.perProcess = config.getJobProcessMemoryMb() * MIB;
    }

    /** Charge the full cgroup limit or the actual child heap when running without a cgroup. */
    public long reservationBytes(int heapMb) {
        return perProcess == 0 ? heapMb * MIB : perProcess;
    }

    /** Serialize the deltas across sampling rounds. No OS access holds the allocation lock. */
    public synchronized void sample(Map<Long, Path> leaves, SamplingTrigger trigger) {
        try {
            WorkerLoadSampler.Reading reading = sampler.read(leaves, trigger);
            if (trigger == SamplingTrigger.HEARTBEAT) {
                update(
                        reading.cpu,
                        reading.heap,
                        reading.used,
                        reading.disk,
                        reading.gcPressure,
                        reading.available,
                        reading.usage,
                        reading.startedAt);
                sampleFailed = false;
            } else {
                refreshMemory(reading, trigger);
            }
        } catch (IOException | RuntimeException ex) {
            if (!sampleFailed) {
                log.warn("Pausing new worker allocations: cannot sample load", ex);
            }
            sampleFailed = true;
            high = 0;
            synchronized (publicationLock) {
                latest = null;
            }
            low = 0;
        }
    }

    /** A pre-fork memory check must never renew or clear a stale or unhealthy heartbeat. */
    private void refreshMemory(WorkerLoadSampler.Reading reading, SamplingTrigger trigger) {
        synchronized (publicationLock) {
            LoadSample previous = latest;
            if (previous == null) {
                return;
            }
            long available = reading.available;
            // Without a cgroup only a full heartbeat or a confirmed exit can replenish capacity.
            if (trigger == SamplingTrigger.LAUNCH && perProcess == 0) {
                available = Math.min(available, previous.available);
            }
            boolean exhausted = reading.used > config.getWorkerLoadMaxSystemMemoryUsage();
            latest =
                    new LoadSample(
                            previous.timestamp,
                            exhausted ? "system memory" : previous.reason,
                            exhausted || previous.unsafeToStart,
                            available,
                            reading.usage,
                            previous.cpu,
                            reading.used);
        }
    }

    // A sample started before the deployment acknowledgement can still contain pre-launch
    // free memory, even if it was published after the acknowledgement.
    public boolean observed(long readyAt) {
        LoadSample view = latest;
        return view != null && view.timestamp - readyAt >= 0;
    }

    public long sampleAgeMillis() {
        LoadSample view = latest;
        return view == null
                ? -1
                : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - view.timestamp);
    }

    /**
     * Memory exhaustion is immediate. Consecutive hot CPU/heap samples pause admission and healthy
     * samples below the lower thresholds restore it. GC time is per sample interval.
     */
    void update(
            double cpu,
            double heap,
            double used,
            double disk,
            boolean gcPressure,
            long available,
            Map<Path, Long> usage) {
        update(
                cpu,
                heap,
                used,
                disk,
                gcPressure,
                available - config.getWorkerLoadMinAvailableMemoryMb() * MIB,
                usage,
                System.nanoTime());
    }

    private void update(
            double cpu,
            double heap,
            double used,
            double disk,
            boolean gcPressure,
            long available,
            Map<Path, Long> usage,
            long startedAt) {
        double cpuLimit = config.getWorkerLoadMaxSystemCpuUsage();
        double heapLimit = config.getWorkerLoadMaxJvmHeapUsage();
        double memoryLimit = config.getWorkerLoadMaxSystemMemoryUsage();
        double diskLimit = config.getWorkerLoadMaxDiskUsage();
        boolean hot = cpu > cpuLimit || heap > heapLimit;
        boolean cool =
                cpu < lower(cpuLimit, .10)
                        && heap < lower(heapLimit, .10)
                        && used < lower(memoryLimit, .10)
                        && disk < lower(diskLimit, .05)
                        && !gcPressure;
        high = hot ? high + 1 : 0;
        low = cool ? low + 1 : 0;
        String previous = pressure;
        if (used > memoryLimit) {
            pressure = "system memory";
        } else if (disk > diskLimit) {
            pressure = "disk usage";
        } else if (gcPressure) {
            pressure = "worker GC";
        } else if (high >= config.getWorkerLoadOverloadSamples()) {
            pressure = cpu > cpuLimit ? "CPU load" : "worker heap";
        } else if (low >= config.getWorkerLoadRecoverySamples()) {
            pressure = null;
        }
        if (!Objects.equals(previous, pressure)) {
            log.info("Worker load protection: {} -> {}", previous, pressure);
        }
        synchronized (publicationLock) {
            latest =
                    new LoadSample(
                            startedAt,
                            pressure,
                            used > memoryLimit || disk > diskLimit,
                            available,
                            usage,
                            cpu,
                            used);
        }
    }

    private static double lower(double threshold, double margin) {
        return Math.max(threshold / 2, threshold - margin);
    }

    public SystemLoadInfo systemLoad() {
        LoadSample view = latest;
        return view == null || System.nanoTime() - view.timestamp > maxAge
                ? null
                : new SystemLoadInfo(view.used, view.cpu);
    }

    public String busy() {
        LoadSample view = latest;
        if (view == null || System.nanoTime() - view.timestamp > maxAge) {
            return "load sample missing or stale";
        }
        return view.available < 0 ? "minimum available memory" : view.reason;
    }

    /** Available bytes before outstanding grants. Never use stale samples to authorize a launch. */
    public long availableBytes() {
        LoadSample view = latest;
        return view == null || view.unsafeToStart || System.nanoTime() - view.timestamp > maxAge
                ? -1
                : view.available;
    }

    /** A fresh sample already includes running JVMs. For cgroups reserve the unused portion too. */
    public long pendingBytes(int heapMb, long readyAt, Path leaf) {
        if (perProcess > 0) {
            return perProcess - usage(leaf);
        }
        return readyAt == 0 || !observed(readyAt) ? reservationBytes(heapMb) : 0;
    }

    public long usage(Path leaf) {
        LoadSample view = latest;
        return view == null || leaf == null ? 0 : view.usage.getOrDefault(leaf, 0L);
    }

    public boolean full(Path leaf) {
        return usage(leaf) > perProcess * config.getWorkerLoadMaxSystemMemoryUsage();
    }
}
