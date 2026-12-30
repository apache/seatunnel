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

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

/** One cgroup v2 leaf per process generation, below a subtree delegated to this worker. */
@Slf4j
public final class JobProcessCgroup {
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
    public static JobProcessCgroup from(EngineConfig config) {
        String directory = config.getJobProcessCgroupRoot();
        int cpu = config.getJobProcessCpuMillis();
        int memory = config.getJobProcessMemoryMb();
        if (directory.isEmpty() && cpu == 0 && memory == 0) {
            return null;
        }
        Path path = Path.of(directory);
        if (!path.isAbsolute()
                || config.getJobProcessLimit() <= 0
                || cpu < 10
                || memory <= config.jobProcessHeapLimitMb()) {
            throw new IllegalArgumentException(
                    "Hard limits require an absolute job-process-cgroup-root, positive job-process-limit, job-process-cpu-millis >= 10 and job-process-memory-mb > job-process-heap-mb and job-process-max-heap-mb");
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
            if (config.isWorkerLoadEnabled()
                    || config.getJobProcessTotalMemoryMb() > 0
                    || config.getJobProcessTotalCpuMillis() > 0) {
                try (Stream<Path> entries = Files.list(root)) {
                    entries.filter(entry -> entry.getFileName().toString().startsWith("seatunnel-"))
                            .forEach(limits.prior::add);
                }
                limits.checkPriorGenerations();
            }
            return limits;
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid job-process-cgroup-root " + path, e);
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

    public static boolean isEmpty(Path leaf) {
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

    /**
     * Called only after a local launch record proves its JVM has exited. A startup scan alone
     * cannot distinguish a retired leaf from a new launch awaiting placement. Never signal an old
     * generation. The kernel rejects removal if another process enters before deletion.
     */
    public static boolean removeRetired(Path leaf, Path root) {
        if (!leaf.isAbsolute()
                || leaf.getParent() == null
                || !leaf.equals(leaf.normalize())
                || !leaf.getFileName()
                        .toString()
                        .matches("seatunnel--?[0-9]+-[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")) {
            return false;
        }
        if (Files.notExists(leaf, LinkOption.NOFOLLOW_LINKS)) {
            return true;
        }
        try {
            if (root == null
                    || !root.isAbsolute()
                    || !leaf.getParent().equals(root.toRealPath())
                    || !Files.isDirectory(leaf, LinkOption.NOFOLLOW_LINKS)
                    || !Files.getFileStore(leaf).type().equals("cgroup2")
                    || !isEmpty(leaf)) {
                return false;
            }
            Files.deleteIfExists(leaf);
            return true;
        } catch (IOException busy) {
            log.debug("Cannot retire job cgroup {}", leaf, busy);
            return Files.notExists(leaf, LinkOption.NOFOLLOW_LINKS);
        }
    }

    /** Configure the leaf before starting the launcher so JVM initialization is also charged. */
    public Path prepare(long jobId, Consumer<Path> cleanupFailed) throws IOException {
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
            return leaf;
        } catch (IOException | RuntimeException e) {
            if (!remove(leaf)) {
                cleanupFailed.accept(leaf);
            }
            throw e;
        }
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
    public static boolean remove(Path leaf) {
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
