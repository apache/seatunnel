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

package org.apache.seatunnel.engine.server.process.resource;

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
    public enum Trigger {
        HEARTBEAT,
        LAUNCH,
        EXIT
    }

    private static final long MIB = 1024L * 1024;
    // Three missed five-second heartbeats invalidate the load sample.
    private static final long MAX_AGE = TimeUnit.SECONDS.toNanos(15);

    private final EngineConfig config;
    private final GlobalMemory memory;
    private final long perProcess;
    private volatile Sample latest;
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

    public WorkerLoadProtection(EngineConfig config) {
        this(config, new Object());
    }

    public WorkerLoadProtection(EngineConfig config, Object publicationLock) {
        this.publicationLock = publicationLock;
        this.config = config;
        this.memory =
                config.isWorkerLoadEnabled() ? new SystemInfo().getHardware().getMemory() : null;
        // A slot reservation precedes deployment. Charge the largest allowed job once per JVM.
        this.perProcess =
                Math.max(config.getJobProcessMemoryMb(), config.jobProcessHeapLimitMb()) * MIB;
    }

    /** Aggregate budgets use full per-process cgroup limits, never heap or free slot counts. */
    public static int capacity(EngineConfig config) {
        int totalMemory = config.getJobProcessTotalMemoryMb();
        int totalCpu = config.getJobProcessTotalCpuMillis();
        int limit = config.getJobProcessLimit();
        if (totalMemory < 0
                || totalCpu < 0
                || config.getJobProcessMaxConcurrentStarts() < 0
                || config.getJobProcessMaxSlots() < 0
                || config.getWorkerLoadMinAvailableMemoryMb() < 0) {
            throw new IllegalArgumentException("Worker admission limits must not be negative");
        }
        if (limit == 0
                && (totalMemory > 0
                        || totalCpu > 0
                        || config.getJobProcessMaxSlots() > 0
                        || config.getJobProcessMaxConcurrentStarts() > 0
                        || config.isWorkerLoadEnabled())) {
            throw new IllegalArgumentException(
                    "Process admission requires a positive job-process-limit");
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
                    config.getWorkerLoadMaxDiskUsage()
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
    public synchronized void sample(Map<Long, Path> leaves, Trigger trigger) {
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
                    if (trigger == Trigger.HEARTBEAT) {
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
                        used = Math.max(used, bytes == 0 ? 1 : (double) current / bytes);
                    }
                }
                if (trigger == Trigger.HEARTBEAT) {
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
            if (trigger != Trigger.HEARTBEAT) {
                // A memory refresh cannot turn a stale or unhealthy worker healthy.
                synchronized (publicationLock) {
                    Sample previous = latest;
                    if (previous != null) {
                        // Without per-child accounting a fork check may tighten the last grant
                        // budget, but only a heartbeat or a confirmed exit can replenish it.
                        if (trigger == Trigger.LAUNCH && config.getJobProcessMemoryMb() == 0) {
                            available = Math.min(available, previous.available);
                        }
                        boolean exhausted = used > config.getWorkerLoadMaxSystemMemoryUsage();
                        latest =
                                new Sample(
                                        previous.timestamp,
                                        exhausted ? "system memory" : previous.reason,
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
            boolean gcPressure = lastGcMillis >= 0 && gc - lastGcMillis >= 1000;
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
            if (trigger == Trigger.HEARTBEAT) {
                previousCpu = Map.of();
            }
            high = 0;
            synchronized (publicationLock) {
                latest = null;
            }
            low = 0;
        }
    }

    // A worker can live in an unlimited control group alongside the delegated jobs.
    // Calculate the fraction of each shared quota from two heartbeats on that same group.
    private static final class CpuSample {
        private final long nanos;
        private final long micros;
        private final double cores;

        private CpuSample(long micros, double cores) {
            this.nanos = System.nanoTime();
            this.micros = micros;
            this.cores = cores;
        }

        private static CpuSample read(Path path) throws IOException {
            Path max = path.resolve("cpu.max");
            if (Files.notExists(max)) {
                return null;
            }
            String[] fields = Files.readString(max).trim().split("\\s+");
            if ("max".equals(fields[0])) {
                return null;
            }
            if (fields.length != 2) {
                throw new IOException("Invalid CPU quota in " + max);
            }
            long quota = Long.parseLong(fields[0]);
            long period = Long.parseLong(fields[1]);
            if (quota <= 0 || period <= 0) {
                throw new IOException("Invalid CPU quota in " + max);
            }
            for (String line : Files.readAllLines(path.resolve("cpu.stat"))) {
                if (line.startsWith("usage_usec ")) {
                    long usage = Long.parseLong(line.substring("usage_usec ".length()).trim());
                    if (usage >= 0) {
                        return new CpuSample(usage, (double) quota / period);
                    }
                }
            }
            throw new IOException("Missing CPU usage in " + path);
        }

        private double loadSince(CpuSample previous) {
            if (previous == null
                    || cores != previous.cores
                    || micros < previous.micros
                    || nanos <= previous.nanos) {
                return 0;
            }
            return Math.min(
                    1, (micros - previous.micros) * 1000.0 / (nanos - previous.nanos) / cores);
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
        Sample view = latest;
        return view != null && view.timestamp - readyAt >= 0;
    }

    public long sampleAgeMillis() {
        Sample view = latest;
        return view == null
                ? -1
                : TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - view.timestamp);
    }

    private static long currentBytes(Path directory) throws IOException {
        return Long.parseLong(Files.readString(directory.resolve("memory.current")).trim());
    }

    /**
     * Memory exhaustion is immediate. Three hot CPU/heap samples pause admission and six healthy
     * samples below the lower thresholds restore it. GC time is per sample interval.
     */
    public void update(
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
        } else if (high >= 3) {
            pressure = cpu > cpuLimit ? "CPU load" : "worker heap";
        } else if (low >= 6) {
            pressure = null;
        }
        if (!Objects.equals(previous, pressure)) {
            log.info("Worker load protection: {} -> {}", previous, pressure);
        }
        synchronized (publicationLock) {
            latest =
                    new Sample(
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
        Sample view = latest;
        return view == null || System.nanoTime() - view.timestamp > MAX_AGE
                ? null
                : new SystemLoadInfo(view.used, view.cpu);
    }

    public String busy() {
        if (!config.isWorkerLoadEnabled()) {
            return null;
        }
        Sample view = latest;
        if (view == null || System.nanoTime() - view.timestamp > MAX_AGE) {
            return "load sample missing or stale";
        }
        return view.available < 0 ? "minimum available memory" : view.reason;
    }

    /**
     * In soft mode heap is only a lower bound for a new JVM. In hard mode charge the unused portion
     * of all outstanding budgets against actual free memory, including pending launches.
     */
    public long remaining(int jobs, long unsampledHeapBytes, long credit, int requestedHeapMb) {
        if (!config.isWorkerLoadEnabled()) {
            return Integer.MAX_VALUE;
        }
        Sample view = latest;
        if (view == null
                || view.unsafeToStart
                || System.nanoTime() - view.timestamp > MAX_AGE
                || view.available < 0) {
            return -1;
        }
        if (config.getJobProcessMemoryMb() > 0) {
            return (view.available + credit) / perProcess - jobs;
        }
        return Math.floorDiv(view.available - unsampledHeapBytes, requestedHeapMb * MIB);
    }

    public long usage(Path leaf) {
        Sample view = latest;
        return view == null || leaf == null ? 0 : view.usage.getOrDefault(leaf, 0L);
    }

    public boolean full(Path leaf) {
        return usage(leaf) > perProcess * config.getWorkerLoadMaxSystemMemoryUsage();
    }

    /** Published as one unit so readers never wait for the host metrics provider. */
    private static final class Sample {
        private final long timestamp;
        private final String reason;
        private final boolean unsafeToStart;
        private final long available;
        private final Map<Path, Long> usage;
        private final double cpu;
        private final double used;

        Sample(
                long timestamp,
                String reason,
                boolean unsafeToStart,
                long available,
                Map<Path, Long> usage,
                double cpu,
                double used) {
            this.timestamp = timestamp;
            this.reason = reason;
            this.unsafeToStart = unsafeToStart;
            this.available = available;
            this.usage = usage;
            this.cpu = cpu;
            this.used = used;
        }
    }
}
