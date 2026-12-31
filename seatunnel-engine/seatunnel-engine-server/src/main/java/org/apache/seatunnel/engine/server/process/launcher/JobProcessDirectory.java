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

package org.apache.seatunnel.engine.server.process.launcher;

import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Local evidence for the gap between a Worker crash and the previous child exiting. The directory
 * belongs to one Worker address. An old record can withhold admission, never authorize killing a
 * process. All filesystem and OS inspection runs outside the registry lock.
 */
@Slf4j
public final class JobProcessDirectory {
    static final String SESSION = "-Dseatunnel.job.process.session=";
    private final Path root;
    private final Path cgroupRoot;
    private final Set<Path> pending = new HashSet<>();
    private volatile boolean blocked;

    /**
     * Isolate Workers that share a port on different interfaces. Older records have no host, so
     * inspect the port directory itself but never descend into another Worker's directory.
     */
    public static JobProcessDirectory forWorker(
            String host, int port, Properties properties, Path cgroupRoot) {
        String logs = properties.getProperty("seatunnel.logs.path");
        String base =
                logs == null || logs.isBlank() ? properties.getProperty("java.io.tmpdir") : logs;
        if (base == null || base.isBlank()) {
            throw new IllegalStateException(
                    "Job process records require seatunnel.logs.path or java.io.tmpdir");
        }
        String name = "seatunnel-job-process-" + port;
        Path legacy = Path.of(base, name);
        Path worker = legacy.resolve("worker-" + URLEncoder.encode(host, StandardCharsets.UTF_8));
        /*
         * An explicitly empty property used to resolve relative to the working directory.
         * Check for old records there without creating that directory.
         */
        List<Path> previous = previousDirectories(legacy, logs, name);
        return new JobProcessDirectory(worker, cgroupRoot, previous);
    }

    private static List<Path> previousDirectories(Path legacy, String logs, String name) {
        if (logs == null || !logs.isBlank()) {
            return List.of(legacy);
        }
        try {
            return List.of(legacy, Path.of(logs, name));
        } catch (InvalidPathException unavailable) {
            // Blank values such as " " are not legal path segments on Windows and therefore
            // cannot hold legacy relative records there.
            return List.of(legacy);
        }
    }

    public JobProcessDirectory(Path root, Path cgroupRoot) {
        this(root, cgroupRoot, List.of());
    }

    private JobProcessDirectory(Path root, Path cgroupRoot, List<Path> previous) {
        this.root = root;
        this.cgroupRoot = cgroupRoot;
        try {
            Files.createDirectories(root);
        } catch (IOException unavailable) {
            throw new UncheckedIOException(
                    "Cannot create job process directory " + root, unavailable);
        }
        scan(root);
        for (Path directory : previous) {
            if (!Files.notExists(directory)) {
                scan(directory);
            }
        }
        recheck();
    }

    private void scan(Path directory) {
        try (Stream<Path> files = Files.list(directory)) {
            files.filter(file -> file.getFileName().toString().endsWith(".jvm"))
                    .forEach(pending::add);
        } catch (IOException unavailable) {
            throw new UncheckedIOException(
                    "Cannot inspect job process directory " + directory, unavailable);
        }
    }

    public boolean blocked() {
        return blocked;
    }

    /**
     * Only startup records and failed deletions require a rescan. A normal launch is already
     * charged by its allocation and an OS exit observer owns its record.
     */
    public synchronized void recheck() {
        pending.removeIf(this::retired);
        if (!blocked && !pending.isEmpty()) {
            log.warn("Awaiting previous job process cleanup in {}", root);
        }
        blocked = !pending.isEmpty();
    }

    Path prepare(String session, Path leaf) throws IOException {
        Path record = root.resolve(UUID.randomUUID() + ".jvm");
        publish(record, List.of(session, leaf == null ? "" : leaf.toString()));
        return record;
    }

    synchronized void started(Path record, Process process) throws IOException {
        // A fast exit may already have retired the record. Never recreate it afterwards.
        List<String> fields = Files.readAllLines(record);
        fields.add(Long.toString(process.pid()));
        fields.add(process.info().startInstant().orElse(Instant.EPOCH).toString());
        publish(record, fields);
    }

    /** A crashed Worker must leave either a complete intent or a complete PID record. */
    private void publish(Path record, List<String> fields) throws IOException {
        Path staging = Files.createTempFile(root, "launch-", ".tmp");
        try {
            Files.write(staging, fields);
            Files.move(
                    staging,
                    record,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(staging);
        }
    }

    synchronized void release(Path record, boolean cleaned) {
        if (record == null) {
            return;
        }
        if (cleaned) {
            try {
                Files.deleteIfExists(record);
                return;
            } catch (IOException busy) {
                log.warn("Retrying removal of job process record {}", record, busy);
            }
        }
        pending.add(record);
        blocked = true;
    }

    private static boolean mayOwnLaunch(
            ProcessHandle process, String marker, Optional<String> owner) {
        if (!process.isAlive() || process.equals(ProcessHandle.current())) {
            return false;
        }
        ProcessHandle.Info info = process.info();
        // A job is a child of this account. A hidden command line for a possible child
        // cannot establish its absence. Keep the charge until the evidence is resolved.
        if (info.user().isPresent() && owner.isPresent() && !info.user().equals(owner)) {
            return false;
        }
        if (info.arguments().isPresent()) {
            return Arrays.asList(info.arguments().get()).contains(marker);
        }
        // An opaque launcher may still be executing the pre-Java shell command.
        return info.command()
                .map(
                        command -> {
                            String name = Path.of(command).getFileName().toString();
                            return name.endsWith("sh")
                                    || name.equals("java")
                                    || name.equalsIgnoreCase("java.exe");
                        })
                .orElse(true);
    }

    private boolean retired(Path record) {
        try {
            if (Files.notExists(record)) {
                return true;
            }
            List<String> fields = Files.readAllLines(record);
            if ((fields.size() != 2 && fields.size() != 4) || fields.get(0).isEmpty()) {
                log.warn("Incomplete job process record {}", record);
                return false;
            }
            if (fields.size() == 4) {
                long pid = Long.parseLong(fields.get(2));
                Instant started = Instant.parse(fields.get(3));
                ProcessHandle process = ProcessHandle.of(pid).orElse(null);
                if (process != null && process.isAlive()) {
                    // A different start time proves PID reuse. Missing metadata proves nothing.
                    if (started.equals(Instant.EPOCH)
                            || process.info().startInstant().map(started::equals).orElse(true)) {
                        return false;
                    }
                }
            } else {
                // The parent may have died after fork but before appending the PID.
                String marker = SESSION + fields.get(0);
                Optional<String> owner = ProcessHandle.current().info().user();
                try (Stream<ProcessHandle> processes = ProcessHandle.allProcesses()) {
                    if (processes.anyMatch(process -> mayOwnLaunch(process, marker, owner))) {
                        return false;
                    }
                }
            }
            if (!fields.get(1).isEmpty()
                    && !JobProcessCgroup.removeRetired(Path.of(fields.get(1)), cgroupRoot)) {
                return false;
            }
            Files.deleteIfExists(record);
            return true;
        } catch (IOException | RuntimeException problem) {
            log.warn("Cannot verify old job process record {}", record, problem);
            return false;
        }
    }
}
