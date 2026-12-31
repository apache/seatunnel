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

import com.sun.management.OperatingSystemMXBean;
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

/** Sole owner of blocking OS reads and the deltas spanning successive heartbeats. */
final class WorkerLoadSampler {
    private static final long MIB = 1L << 20;
    private final EngineConfig config;
    private final GlobalMemory memory = new SystemInfo().getHardware().getMemory();
    private final OperatingSystemMXBean os =
            ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
    private final long perProcess;
    private long lastGcMillis = -1;
    private Map<Path, CpuSample> previousCpu = Map.of();

    WorkerLoadSampler(EngineConfig config) {
        this.config = config;
        this.perProcess = config.getJobProcessMemoryMb() * MIB;
    }

    /** Private to a sampling round. Only the resulting LoadSample is published to admission. */
    static final class Reading {
        final long startedAt = System.nanoTime();
        final Map<Path, Long> usage = new HashMap<>();
        long available;
        double used;
        double cpu;
        double heap;
        double disk;
        boolean gcPressure;
    }

    Reading read(Map<Long, Path> leaves, SamplingTrigger trigger) throws IOException {
        Reading reading = new Reading();
        boolean heartbeat = trigger == SamplingTrigger.HEARTBEAT;
        try {
            readMemory(reading);
            if (!config.getJobProcessCgroupRoot().isEmpty()) {
                readCgroups(reading, leaves, heartbeat);
            }
            if (heartbeat) {
                readWorker(reading);
            }
            return reading;
        } catch (IOException | RuntimeException failure) {
            if (heartbeat) {
                previousCpu = Map.of();
            }
            throw failure;
        }
    }

    private void readMemory(Reading reading) throws IOException {
        long total = memory.getTotal();
        long available = memory.getAvailable();
        if (total <= 0 || available < 0) {
            throw new IOException("Memory or disk usage unavailable");
        }
        double used = 1.0 - (double) available / total;
        available -= config.getWorkerLoadMinAvailableMemoryMb() * MIB;
        // OSHI can see the entire node even when the worker and its children share a
        // container limit. The JVM can see this limit without a delegated job cgroup.
        long limitBytes = os.getTotalPhysicalMemorySize();
        if (limitBytes > 0 && limitBytes < total) {
            long free = os.getFreePhysicalMemorySize();
            if (free < 0) {
                throw new IOException("Container memory usage unavailable");
            }
            available = Math.min(available, headroom(limitBytes, free));
            used = Math.max(used, 1.0 - (double) free / limitBytes);
        }
        reading.used = used;
        reading.available = available;
    }

    private void readCgroups(Reading reading, Map<Long, Path> leaves, boolean heartbeat)
            throws IOException {
        Map<Path, CpuSample> currentCpu = new HashMap<>();
        Path root = Path.of(config.getJobProcessCgroupRoot()).toRealPath();
        for (Path path = root;
                path != null
                        && (path.equals(root) || Files.exists(path.resolve("cgroup.controllers")));
                path = path.getParent()) {
            if (heartbeat) {
                CpuSample cpu = CpuSample.read(path);
                if (cpu != null) {
                    currentCpu.put(path, cpu);
                    reading.cpu = Math.max(reading.cpu, cpu.loadSince(previousCpu.get(path)));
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
                reading.available =
                        Math.min(reading.available, headroom(bytes, Math.max(0, bytes - current)));
                double fraction = bytes == 0 ? 1 : (double) current / bytes;
                reading.used = Math.max(reading.used, fraction);
            }
        }
        if (heartbeat) {
            previousCpu = currentCpu;
        }
        for (Path leaf : leaves.values()) {
            try {
                reading.usage.put(leaf, Math.min(perProcess, currentBytes(leaf)));
            } catch (NoSuchFileException missing) {
                // Exit can remove this generation after the registry snapshot. A
                // missing controller on an existing leaf still invalidates the sample.
                if (!Files.notExists(leaf)) {
                    throw missing;
                }
            }
        }
    }

    private void readWorker(Reading reading) throws IOException {
        double cpu = os.getSystemCpuLoad();
        double processCpu = os.getProcessCpuLoad();
        if (!(cpu >= 0 && cpu <= 1 && processCpu >= 0 && processCpu <= 1)) {
            throw new IOException("CPU load unavailable");
        }
        Runtime runtime = Runtime.getRuntime();
        double heap = (double) (runtime.totalMemory() - runtime.freeMemory()) / runtime.maxMemory();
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
        reading.cpu = Math.max(reading.cpu, Math.max(cpu, processCpu));
        reading.heap = heap;
        reading.disk = diskUsed;
        reading.gcPressure = gcPressure;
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

    private static long currentBytes(Path directory) throws IOException {
        return Long.parseLong(Files.readString(directory.resolve("memory.current")).trim());
    }
}
