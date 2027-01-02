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

package org.apache.seatunnel.resource.process.monitor;

import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.cgroup.JobProcessCgroup;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Limit;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot.Memory;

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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Collects raw measurements on the worker I/O threads. Only full heartbeats advance deltas. */
public final class WorkerLoadSampler {
    private final GlobalMemory memory = new SystemInfo().getHardware().getMemory();
    private final OperatingSystemMXBean os =
            ManagementFactory.getPlatformMXBean(OperatingSystemMXBean.class);
    private final Optional<CgroupManager> groups;
    private final List<Path> hierarchy;
    private long lastGcMillis = -1;
    private Map<Path, CpuSample> previousCpu = Map.of();

    public WorkerLoadSampler(Optional<CgroupManager> groups) {
        this.groups = groups;
        this.hierarchy = groups.map(group -> ancestors(group.root())).orElseGet(List::of);
    }

    private static List<Path> ancestors(Path root) {
        List<Path> paths = new ArrayList<>();
        for (Path path = root;
                path != null
                        && (path.equals(root) || Files.exists(path.resolve("cgroup.controllers")));
                path = path.getParent()) {
            paths.add(path);
        }
        return List.copyOf(paths);
    }

    /** Record the start before reading memory, even if publishing this sample takes much longer. */
    public WorkerLoadSnapshot sample() throws IOException {
        long startedAt = System.nanoTime();
        // A failed heartbeat must not stretch the next CPU delta across the missing interval.
        Map<Path, CpuSample> previous = previousCpu;
        previousCpu = Map.of();
        Memory reading = sampleMemory();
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

        long elapsedGc = lastGcMillis < 0 ? 0 : Math.max(0, gc - lastGcMillis);
        double load = Math.max(Math.max(cpu, processCpu), cgroupCpu(previous));
        lastGcMillis = gc;
        return new WorkerLoadSnapshot(startedAt, load, heap, diskUsed, elapsedGc, reading);
    }

    /** An unlimited leaf can share a throttled ancestor with its siblings. */
    private double cgroupCpu(Map<Path, CpuSample> previous) throws IOException {
        if (hierarchy.isEmpty()) {
            return 0;
        }
        Map<Path, CpuSample> current = new HashMap<>();
        double load = 0;
        for (Path path : hierarchy) {
            CpuSample cpu = CpuSample.read(path);
            if (cpu != null) {
                current.put(path, cpu);
                load = Math.max(load, cpu.loadSince(previous.get(path)));
            }
        }
        previousCpu = current;
        return load;
    }

    /** A pre-fork check reads only memory, leaving the last full heartbeat intact. */
    public Memory sampleMemory() throws IOException {
        long total = memory.getTotal();
        long available = memory.getAvailable();
        if (total <= 0 || available < 0) {
            throw new IOException("Host memory usage unavailable");
        }
        double used = 1.0 - (double) available / total;
        List<Limit> limits = new ArrayList<>();
        // OSHI can see the host even when the JVM runs inside a smaller container.
        long container = os.getTotalPhysicalMemorySize();
        if (container > 0 && container < total) {
            long free = os.getFreePhysicalMemorySize();
            if (free < 0) {
                throw new IOException("Container memory usage unavailable");
            }
            limits.add(new Limit(container, free));
            used = Math.max(used, 1.0 - (double) free / container);
        }
        for (Path path : hierarchy) {
            Path max = path.resolve("memory.max");
            if (Files.notExists(max) && !path.equals(hierarchy.get(0))) {
                continue;
            }
            String limit = Files.readString(max).trim();
            if (!"max".equals(limit)) {
                long bytes = Long.parseLong(limit);
                long current = currentBytes(path);
                limits.add(new Limit(bytes, Math.max(0, bytes - current)));
                used = Math.max(used, bytes == 0 ? 1 : (double) current / bytes);
            }
        }
        return new Memory(available, used, limits, readUsage());
    }

    private Map<JobProcessCgroup, Long> readUsage() throws IOException {
        if (groups.isEmpty()) {
            return Map.of();
        }
        Map<JobProcessCgroup, Long> usage = new HashMap<>();
        for (JobProcessCgroup group : groups.get().snapshot()) {
            try {
                usage.put(group, currentBytes(group.path()));
            } catch (NoSuchFileException missing) {
                // A concurrent exit can remove the directory. A missing controller on a live
                // generation still invalidates the whole sample.
                if (!Files.notExists(group.path())) {
                    throw missing;
                }
            }
        }
        return usage;
    }

    private static double diskUsage(Path directory) throws IOException {
        FileStore disk = Files.getFileStore(directory.toRealPath());
        return 1.0 - (double) disk.getUsableSpace() / disk.getTotalSpace();
    }

    private static long currentBytes(Path directory) throws IOException {
        return Long.parseLong(Files.readString(directory.resolve("memory.current")).trim());
    }
}
