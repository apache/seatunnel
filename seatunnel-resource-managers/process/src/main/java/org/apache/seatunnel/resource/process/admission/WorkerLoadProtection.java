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

import com.sun.management.OperatingSystemMXBean;
import lombok.extern.slf4j.Slf4j;
import oshi.SystemInfo;
import oshi.hardware.GlobalMemory;

import java.io.IOException;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashMap;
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
    private final GlobalMemory memory;
    private final long perProcess;
    private volatile LoadSample latest;
    // An OS read may span a grant. Publish under the same short monitor as admission so
    // headroom and per-leaf credits always come from the same sampling round.
    private final Object publicationLock;
    // Only the sampler changes the hysteresis counters.
    private int high;
    private int low;
    private String pressure;
    private long lastGcMillis = -1;
    private boolean sampleFailed;
    private Map<Path, CpuSample> previousCpu = Map.of();

    WorkerLoadProtection(EngineConfig config) {
        this(config, new Object());
    }

    public WorkerLoadProtection(EngineConfig config, Object publicationLock) {
        this.publicationLock = publicationLock;
        this.config = config;
        this.memory = new SystemInfo().getHardware().getMemory();
        this.maxAge = TimeUnit.MILLISECONDS.toNanos(config.getWorkerLoadMaxSampleAgeMs());
        this.perProcess = config.getJobProcessMemoryMb() * MIB;
    }

    /** Charge the full cgroup limit or the actual child heap when running without a cgroup. */
    public long reservationBytes(int heapMb) {
        return perProcess == 0 ? heapMb * MIB : perProcess;
    }

    /** Aggregate budgets use full per-process cgroup limits, never heap or free slot counts. */
    public static int capacity(EngineConfig config) {
        int totalMemory = config.getJobProcessTotalMemoryMb();
        int totalCpu = config.getJobProcessTotalCpuMillis();
        int limit = config.getJobProcessLimit();
        config.jobProcessHeapLimitMb();
        if (config.getWorkerLoadSampleIntervalMs() <= 0
                || config.getWorkerLoadMaxSampleAgeMs() <= config.getWorkerLoadSampleIntervalMs()
                || config.getWorkerLoadMaxGcTimeMs() <= 0
                || config.getWorkerLoadOverloadSamples() <= 0
                || config.getWorkerLoadRecoverySamples() <= 0) {
            throw new IllegalArgumentException(
                    "worker-load-protection requires positive intervals and counts, with max-sample-age-ms greater than sample-interval-ms");
        }
        if (totalMemory < 0
                || totalCpu < 0
                || config.getJobProcessMaxConcurrentStarts() < 0
                || config.getJobProcessMaxSlots() < 0
                || config.getWorkerLoadMinAvailableMemoryMb() < 0) {
            throw new IllegalArgumentException("Worker admission limits must not be negative");
        }
        if (totalMemory > 0) {
            limit = Math.min(limit, totalMemory / Math.max(1, config.getJobProcessMemoryMb()));
        }
        if (totalCpu > 0) {
            limit = Math.min(limit, totalCpu / Math.max(1, config.getJobProcessCpuMillis()));
        }
        if ((totalMemory > 0 || totalCpu > 0)
                && (config.getJobProcessMemoryMb() <= 0
                        || config.getJobProcessCpuMillis() <= 0
                        || limit < 1)) {
            throw new IllegalArgumentException(
                    "Aggregate budgets require cgroup limits and room for at least one job process");
        }
        for (double value :
                new double[] {
                    config.getWorkerLoadMaxSystemCpuUsage(),
                    config.getWorkerLoadMaxSystemMemoryUsage(),
                    config.getWorkerLoadMaxJvmHeapUsage(),
                    config.getWorkerLoadMaxDiskUsage(),
                    config.getWorkerLoadMaxIpcPendingRatio(),
                    config.getWorkerLoadMaxIpcByteUsage()
                }) {
            if (!(value > 0 && value <= 1)) {
                throw new IllegalArgumentException("Worker load thresholds must be in (0, 1]");
            }
        }
        return limit;
    }

    /**
     * Account for each existing leaf by its unique path. A replacement at the same job ID must not
     * receive credit for memory already used by the old generation.
     */
    public synchronized void sample(Map<Long, Path> leaves, SamplingTrigger trigger) {
        try {
            long startedAt = System.nanoTime();
            long total = memory.getTotal();
            long available = memory.getAvailable();
            if (total <= 0 || available < 0) {
                throw new IOException("Memory or disk usage unavailable");
            }
            Map<Path, Long> usage = new HashMap<>();
            double used = 1.0 - (double) available / total;
            available -= config.getWorkerLoadMinAvailableMemoryMb() * MIB;
            // OSHI can see the entire node even when the worker and its children share a
            // container limit. The JVM can see this limit without a delegated job cgroup.
            OperatingSystemMXBean os =
                    ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
            long limitBytes = os.getTotalPhysicalMemorySize();
            if (limitBytes > 0 && limitBytes < total) {
                long free = os.getFreePhysicalMemorySize();
                if (free < 0) {
                    throw new IOException("Container memory usage unavailable");
                }
                available = Math.min(available, headroom(limitBytes, free));
                used = Math.max(used, 1.0 - (double) free / limitBytes);
            }
            double quotaLoad = 0;
            if (!config.getJobProcessCgroupRoot().isEmpty()) {
                Map<Path, CpuSample> currentCpu = new HashMap<>();
                Path root = Path.of(config.getJobProcessCgroupRoot()).toRealPath();
                for (Path path = root;
                        path != null
                                && (path.equals(root)
                                        || Files.exists(path.resolve("cgroup.controllers")));
                        path = path.getParent()) {
                    if (trigger == SamplingTrigger.HEARTBEAT) {
                        CpuSample cpu = CpuSample.read(path);
                        if (cpu != null) {
                            currentCpu.put(path, cpu);
                            quotaLoad = Math.max(quotaLoad, cpu.loadSince(previousCpu.get(path)));
                        }
                    }
                    Path max = path.resolve("memory.max");
                    if (Files.notExists(max) && !path.equals(root)) {
                        continue;
                    }
                    String limit = Files.readString(max).trim();
                    if (!"max".equals(limit)) {
                        long bytes = Long.parseLong(limit);
                        long current = currentBytes(path);
                        available =
                                Math.min(available, headroom(bytes, Math.max(0, bytes - current)));
                        double fraction = bytes == 0 ? 1 : (double) current / bytes;
                        used = Math.max(used, fraction);
                    }
                }
                if (trigger == SamplingTrigger.HEARTBEAT) {
                    previousCpu = currentCpu;
                }
                for (Path leaf : leaves.values()) {
                    try {
                        usage.put(leaf, Math.min(perProcess, currentBytes(leaf)));
                    } catch (NoSuchFileException missing) {
                        // Exit can remove this generation after the registry snapshot. A
                        // missing controller on an existing leaf still invalidates the sample.
                        if (!Files.notExists(leaf)) {
                            throw missing;
                        }
                    }
                }
            }
            if (trigger != SamplingTrigger.HEARTBEAT) {
                // A memory refresh cannot turn a stale or unhealthy worker healthy.
                synchronized (publicationLock) {
                    LoadSample previous = latest;
                    if (previous != null) {
                        // Without per-child accounting a fork check may tighten the last grant
                        // budget, but only a heartbeat or a confirmed exit can replenish it.
                        if (trigger == SamplingTrigger.LAUNCH
                                && config.getJobProcessMemoryMb() == 0) {
                            available = Math.min(available, previous.available);
                        }
                        boolean exhausted = used > config.getWorkerLoadMaxSystemMemoryUsage();
                        String reason = previous.reason;
                        if (exhausted) {
                            reason = "system memory";
                        }
                        latest =
                                new LoadSample(
                                        previous.timestamp,
                                        reason,
                                        exhausted || previous.unsafeToStart,
                                        available,
                                        usage,
                                        previous.cpu,
                                        used);
                    }
                }
                return;
            }
            double cpu = os.getSystemCpuLoad();
            double processCpu = os.getProcessCpuLoad();
            if (!(cpu >= 0 && cpu <= 1 && processCpu >= 0 && processCpu <= 1)) {
                throw new IOException("CPU load unavailable");
            }
            Runtime runtime = Runtime.getRuntime();
            double heap =
                    (double) (runtime.totalMemory() - runtime.freeMemory()) / runtime.maxMemory();
            double diskUsed = diskUsage(Path.of("."));
            String logs = System.getProperty("seatunnel.logs.path");
            if (logs != null && !logs.isBlank()) {
                diskUsed = Math.max(diskUsed, diskUsage(Path.of(logs)));
            }
            if (!Double.isFinite(diskUsed)) {
                throw new IOException("Disk usage unavailable");
            }
            long gc =
                    ManagementFactory.getGarbageCollectorMXBeans().stream()
                            .mapToLong(GarbageCollectorMXBean::getCollectionTime)
                            .filter(time -> time > 0)
                            .sum();
            boolean gcPressure =
                    lastGcMillis >= 0 && gc - lastGcMillis >= config.getWorkerLoadMaxGcTimeMs();
            lastGcMillis = gc;
            update(
                    Math.max(quotaLoad, Math.max(cpu, processCpu)),
                    heap,
                    used,
                    diskUsed,
                    gcPressure,
                    available,
                    usage,
                    startedAt);
            sampleFailed = false;
        } catch (IOException | RuntimeException ex) {
            if (!sampleFailed) {
                log.warn("Pausing new worker allocations: cannot sample load", ex);
            }
            sampleFailed = true;
            if (trigger == SamplingTrigger.HEARTBEAT) {
                previousCpu = Map.of();
            }
            high = 0;
            synchronized (publicationLock) {
                latest = null;
            }
            low = 0;
        }
    }

    // Do not spend the container's safety margin on parallel cold starts. The percentage
    // threshold and the explicit free-memory reserve describe overlapping headroom.
    private long headroom(long limit, long free) {
        long reserve = config.getWorkerLoadMinAvailableMemoryMb() * MIB;
        long ceiling = (long) (config.getWorkerLoadMaxSystemMemoryUsage() * limit);
        return Math.min(free - reserve, Math.max(0, free - (limit - ceiling)));
    }

    private static double diskUsage(Path directory) throws IOException {
        FileStore disk = Files.getFileStore(directory.toRealPath());
        return 1.0 - (double) disk.getUsableSpace() / disk.getTotalSpace();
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

    private static long currentBytes(Path directory) throws IOException {
        return Long.parseLong(Files.readString(directory.resolve("memory.current")).trim());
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
