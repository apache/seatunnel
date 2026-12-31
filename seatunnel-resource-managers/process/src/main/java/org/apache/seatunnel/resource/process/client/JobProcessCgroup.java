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

package org.apache.seatunnel.resource.process.client;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/** One cgroup v2 leaf per process generation, below a subtree delegated to this worker. */
@Slf4j
public final class JobProcessCgroup {
    private final Map<Long, Path> live = new ConcurrentHashMap<>();
    private final Set<Path> pendingCleanup = ConcurrentHashMap.newKeySet();
    private final Path root;
    private final String cpuMax;
    private final String memoryMax;
    // Only check leaves present at worker startup. A new worker must never signal or
    // remove processes from an unknown generation.
    private final Set<Path> prior = new HashSet<>();
    private volatile boolean priorActive;

    private JobProcessCgroup(Path root, int cpuMillis, int memoryMb) {
        this.root = root;
        // Linux requires at least 1000 microseconds of quota per period.
        this.cpuMax = (cpuMillis * 100L) + " 100000";
        this.memoryMax = Long.toString(memoryMb * 1024L * 1024L);
    }

    /** Partial configurations must never silently fall back to an unbounded process or threads. */
    public static Optional<JobProcessCgroup> from(EngineConfig config) {
        String directory = config.getJobProcessCgroupRoot();
        int cpu = config.getJobProcessCpuMillis();
        int memory = config.getJobProcessMemoryMb();
        if (directory.isEmpty() && cpu == 0 && memory == 0) {
            return Optional.empty();
        }
        Path path = Path.of(directory);
        if (!path.isAbsolute()
                || config.getJobProcessLimit() <= 0
                || cpu < 10
                || memory <= config.jobProcessHeapLimitMb()) {
            throw new IllegalArgumentException(
                    "Hard limits require an absolute "
                            + WorkerServerConfigOptions.JOB_PROCESS_CGROUP_ROOT.key()
                            + ", "
                            + WorkerServerConfigOptions.JOB_PROCESS_CPU_MILLIS.key()
                            + " >= 10 and "
                            + WorkerServerConfigOptions.JOB_PROCESS_MEMORY_MB.key()
                            + " above the maximum job heap");
        }
        try {
            Path root = path.toRealPath();
            if (!Files.getFileStore(root).type().equals("cgroup2")
                    || !Files.isWritable(root)
                    || !List.of(read(root, "cgroup.subtree_control").split("\\s+"))
                            .containsAll(List.of("cpu", "memory"))) {
                throw new IOException(
                        "Expected a writable cgroup v2 subtree with cpu and memory enabled");
            }
            JobProcessCgroup limits = new JobProcessCgroup(root, cpu, memory);
            try (Stream<Path> entries = Files.list(root)) {
                entries.filter(entry -> entry.getFileName().toString().startsWith("seatunnel-"))
                        .forEach(limits.prior::add);
            }
            limits.checkPriorGenerations();
            return Optional.of(limits);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "Invalid "
                            + WorkerServerConfigOptions.JOB_PROCESS_CGROUP_ROOT.key()
                            + " "
                            + path,
                    e);
        }
    }

    /**
     * A parent crash may leave a child alive until its lease expires. Wait for the kernel to
     * confirm that the previous subtree has no processes before admitting new jobs.
     */
    public synchronized void checkPriorGenerations() {
        prior.removeIf(JobProcessCgroup::isEmpty);
        if (!prior.isEmpty() && !priorActive) {
            log.warn("Waiting for prior job cgroups under {} to become empty", root);
        }
        priorActive = !prior.isEmpty();
    }

    static boolean isEmpty(Path leaf) {
        try {
            return Files.notExists(leaf)
                    || read(leaf, "cgroup.events").lines().anyMatch("populated 0"::equals);
        } catch (IOException inaccessible) {
            return false;
        }
    }

    public boolean hasPriorGenerations() {
        return priorActive;
    }

    /** Configure the leaf before starting the launcher so JVM initialization is also charged. */
    Path prepare(long jobId) throws IOException {
        Path leaf =
                Files.createDirectory(root.resolve("seatunnel-" + jobId + "-" + UUID.randomUUID()));
        try {
            set(leaf, "cpu.max", cpuMax);
            set(leaf, "memory.max", memoryMax);
            set(leaf, "memory.swap.max", "0");
            set(leaf, "memory.oom.group", "1");
            if (!Files.isWritable(leaf.resolve("cgroup.kill"))) {
                throw new IOException("Missing writable cgroup.kill in " + leaf);
            }
            log.info(
                    "Job {} prepared {} with cpu.max={} and memory.max={}",
                    jobId,
                    leaf,
                    cpuMax,
                    memoryMax);
            if (live.putIfAbsent(jobId, leaf) != null) {
                throw new IOException("Previous cgroup still active for job " + jobId);
            }
            return leaf;
        } catch (IOException | RuntimeException e) {
            if (!remove(leaf)) {
                pendingCleanup.add(leaf);
            }
            throw e;
        }
    }

    /** Keep blocking cgroup cleanup off the OS process reaper. */
    CompletableFuture<Void> releaseOnExit(long jobId, Path leaf, CompletableFuture<Void> exit) {
        return new CompletableFuture<>(
                exit.thenRunAsync(() -> release(jobId, leaf), CompletableFuture.EXECUTOR));
    }

    /** Only one generation can own a leaf. Keep admission closed after a failed removal. */
    void release(long jobId, Path leaf) {
        if (live.remove(jobId, leaf) && !remove(leaf)) {
            pendingCleanup.add(leaf);
        }
    }

    /** Checks previously failed removals without ever killing a process from another generation. */
    public void retryCleanup() {
        checkPriorGenerations();
        for (Path leaf : pendingCleanup) {
            if (isEmpty(leaf)) {
                try {
                    Files.deleteIfExists(leaf);
                    pendingCleanup.remove(leaf);
                } catch (IOException failure) {
                    log.debug("Job cgroup still busy: {}", leaf, failure);
                }
            }
        }
    }

    /** Reports whether an earlier failed cleanup still blocks new allocations. */
    public boolean cleanupPending() {
        return !pendingCleanup.isEmpty();
    }

    /** Reads only the current generation. A new leaf cannot inherit the old leaf's usage. */
    public Path leaf(long jobId) {
        return live.get(jobId);
    }

    /** Copies the active paths for a load sample outside the allocation lock. */
    public Map<Long, Path> snapshot() {
        return Map.copyOf(live);
    }

    private static String read(Path leaf, String file) throws IOException {
        return Files.readString(leaf.resolve(file)).trim();
    }

    private static void set(Path leaf, String file, String value) throws IOException {
        Files.writeString(leaf.resolve(file), value, StandardOpenOption.WRITE);
        if (!read(leaf, file).equals(value)) {
            throw new IOException("Kernel did not apply " + file + "=" + value + " for " + leaf);
        }
    }

    /** The worker supplied this generation's path over stdin before starting any connector. */
    public static void killOwnGroup(Path leaf, long jobId) {
        try {
            String pid = Long.toString(ProcessHandle.current().pid());
            if (leaf.getFileName().toString().startsWith("seatunnel-" + jobId + "-")
                    && read(leaf, "cgroup.procs").lines().anyMatch(pid::equals)) {
                Files.writeString(leaf.resolve("cgroup.kill"), "1", StandardOpenOption.WRITE);
            }
        } catch (IOException ignored) {
            // Never delay the emergency halt for logging or retries on a broken worker pipe.
        }
    }

    /** A connector may have forked descendants. Only kill processes in this unique generation. */
    static boolean remove(Path leaf) {
        try {
            String events = read(leaf, "memory.events");
            if (!events.lines().anyMatch("oom_kill 0"::equals)) {
                log.warn("Memory events for {}: {}", leaf, events);
            }
        } catch (IOException e) {
            log.warn("Cannot read memory events for {}", leaf, e);
        }
        // An OOM can leave the leaf busy after the job JVM exits while other tasks drain.
        long start = System.nanoTime();
        while (true) {
            try {
                if (read(leaf, "cgroup.events").contains("populated 1")) {
                    Files.writeString(leaf.resolve("cgroup.kill"), "1", StandardOpenOption.WRITE);
                }
                Files.delete(leaf);
                return true;
            } catch (IOException e) {
                if (System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(10)) {
                    log.error("Cannot remove job cgroup {}", leaf, e);
                    return false;
                }
                try {
                    TimeUnit.MILLISECONDS.sleep(50);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    log.error("Interrupted removing job cgroup {}", leaf, interrupted);
                    return false;
                }
            }
        }
    }
}
