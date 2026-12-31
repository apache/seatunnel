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

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * One private cgroup v2 directory for one executor generation. Identity is deliberately by instance
 * so a delayed close or sample cannot affect a replacement with the same job ID.
 */
@Slf4j
public final class JobProcessCgroup implements AutoCloseable {
    private final CgroupManager owner;
    private final long jobId;
    private final Path leaf;

    JobProcessCgroup(CgroupManager owner, long jobId) throws IOException {
        this.owner = owner;
        this.jobId = jobId;
        this.leaf =
                Files.createDirectory(
                        owner.root().resolve("seatunnel-" + jobId + "-" + UUID.randomUUID()));
    }

    long jobId() {
        return jobId;
    }

    /** The launcher enters this directory before starting the JVM. */
    public Path path() {
        return leaf;
    }

    void configure(String cpuMax, String memoryMax) throws IOException {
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
    }

    /** The executor has exited, or the fork failed before there was a process to watch. */
    @Override
    public void close() {
        owner.release(this);
    }

    static boolean isEmpty(Path leaf) {
        try {
            return Files.notExists(leaf)
                    || read(leaf, "cgroup.events").lines().anyMatch("populated 0"::equals);
        } catch (IOException inaccessible) {
            return false;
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
    boolean remove() {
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
