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

package org.apache.seatunnel.resource.process.cgroup;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions.WorkerServerConfigOptions;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

/** Owns one delegated worker subtree and tracks the current generation of each job. */
@Slf4j
public final class CgroupManager {
    private final Map<Long, JobProcessCgroup> live = new ConcurrentHashMap<>();
    private final Set<Path> pendingCleanup = ConcurrentHashMap.newKeySet();
    private final Path root;
    private final String cpuMax;
    private final String memoryMax;
    // Only check leaves present at worker startup. A new worker must never signal or
    // remove processes from an unknown generation.
    private final Set<Path> prior = new HashSet<>();
    private volatile boolean priorActive;

    CgroupManager(Path root, int cpuMillis, int memoryMb) throws IOException {
        this.root = root;
        // Linux requires at least 1000 microseconds of quota per period.
        this.cpuMax = (cpuMillis * 100L) + " 100000";
        this.memoryMax = Long.toString(memoryMb * 1024L * 1024L);
        try (Stream<Path> entries = Files.list(root)) {
            entries.filter(entry -> entry.getFileName().toString().startsWith("seatunnel-"))
                    .forEach(prior::add);
        }
        checkPriorGenerations();
    }

    /** Partial configurations must never silently fall back to an unbounded process or threads. */
    public static Optional<CgroupManager> from(EngineConfig config) {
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
                    || !List.of(
                                    Files.readString(root.resolve("cgroup.subtree_control"))
                                            .trim()
                                            .split("\\s+"))
                            .containsAll(List.of("cpu", "memory"))) {
                throw new IOException(
                        "Expected a writable cgroup v2 subtree with cpu and memory enabled");
            }
            return Optional.of(new CgroupManager(root, cpu, memory));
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
    private synchronized void checkPriorGenerations() {
        prior.removeIf(JobProcessCgroup::isEmpty);
        if (!prior.isEmpty() && !priorActive) {
            log.warn("Waiting for prior job cgroups under {} to become empty", root);
        }
        priorActive = !prior.isEmpty();
    }

    public Path root() {
        return root;
    }

    public boolean hasPriorGenerations() {
        return priorActive;
    }

    /** Publish a generation only after every controller accepted its limits. */
    public JobProcessCgroup prepare(long jobId) throws IOException {
        JobProcessCgroup group = new JobProcessCgroup(this, jobId);
        try {
            group.configure(cpuMax, memoryMax);
            if (live.putIfAbsent(jobId, group) != null) {
                throw new IOException("Previous cgroup still active for job " + jobId);
            }
            return group;
        } catch (IOException | RuntimeException failure) {
            cleanup(group);
            throw failure;
        }
    }

    /** An exit callback can retire only the generation it started. */
    void release(JobProcessCgroup group) {
        if (live.remove(group.jobId(), group)) {
            cleanup(group);
        }
    }

    private void cleanup(JobProcessCgroup group) {
        if (!group.remove()) {
            pendingCleanup.add(group.path());
        }
    }

    /** Checks previously failed removals without ever killing a process from another generation. */
    public void retryCleanup() {
        checkPriorGenerations();
        for (Path leaf : pendingCleanup) {
            if (JobProcessCgroup.isEmpty(leaf)) {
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

    /** In-memory lookup for admission. A replacement never inherits the old process's usage. */
    public JobProcessCgroup current(long jobId) {
        return live.get(jobId);
    }

    /** Capture the generations to sample before starting any blocking reads. */
    public List<JobProcessCgroup> snapshot() {
        return List.copyOf(live.values());
    }
}
