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

package org.apache.seatunnel.engine.server.resourcemanager.dedicated.process;

import org.apache.seatunnel.api.annotation.Experimental;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Agent that launches child workers on the local host.
 *
 * <p>It bounds concurrent launches, isolates each worker's logs under {@code
 * <log-root>/<job>/<resource>}, and records {@code resource -> pid} in a small state file. After an
 * agent restart {@link #recover()} adopts the recorded processes that are still alive instead of
 * killing them, so restarting one agent does not fail every streaming job on the host. Dead entries
 * are dropped as they are observed.
 */
@Experimental
public final class LocalWorkerAgent implements WorkerAgent {

    private static final Logger LOG = LoggerFactory.getLogger(LocalWorkerAgent.class);

    private static final String STATE_FILE_NAME = "processes.state";
    private static final long DESTROY_GRACE_MILLIS = 5_000L;

    private final String hostId;
    private final WorkerProcessLauncher launcher;
    private final Path stateDirectory;
    private final Path logRoot;
    private final Semaphore launchSlots;
    private final Map<String, TrackedProcess> processes = new ConcurrentHashMap<>();

    /**
     * Creates the agent.
     *
     * @param hostId address of this host as reported to the coordinator
     * @param launcher process launcher
     * @param stateDirectory directory that holds the pid state file
     * @param logRoot root directory for per-worker logs
     * @param maxConcurrentLaunches bound on simultaneous process starts on this host
     */
    public LocalWorkerAgent(
            String hostId,
            WorkerProcessLauncher launcher,
            Path stateDirectory,
            Path logRoot,
            int maxConcurrentLaunches) {
        this.hostId = requireText(hostId, "hostId");
        this.launcher = Objects.requireNonNull(launcher, "launcher");
        this.stateDirectory = Objects.requireNonNull(stateDirectory, "stateDirectory");
        this.logRoot = Objects.requireNonNull(logRoot, "logRoot");
        if (maxConcurrentLaunches <= 0) {
            throw new IllegalArgumentException(
                    "maxConcurrentLaunches must be positive, got " + maxConcurrentLaunches);
        }
        this.launchSlots = new Semaphore(maxConcurrentLaunches);
    }

    public String getHostId() {
        return hostId;
    }

    @Override
    public void launch(WorkerLaunchRequest request) {
        if (!launchSlots.tryAcquire()) {
            throw new IllegalStateException(
                    "Host '"
                            + hostId
                            + "' reached its limit of concurrent worker launches; retry after a "
                            + "running launch finishes");
        }
        Path logDirectory =
                logRoot.resolve(Long.toString(request.getJobId())).resolve(request.getResourceId());
        try {
            Files.createDirectories(logDirectory);
            LaunchedWorkerProcess process =
                    launcher.launch(
                            request,
                            logDirectory.resolve("stdout.log"),
                            logDirectory.resolve("stderr.log"));
            processes.put(
                    request.getResourceId(),
                    new TrackedProcess(
                            request.getJobId(),
                            process.pid(),
                            process,
                            WorkerProcessInfo.State.LAUNCHING));
            persist();
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed to launch worker "
                            + request.getResourceId()
                            + " for job "
                            + request.getJobId()
                            + " on host "
                            + hostId,
                    e);
        } finally {
            launchSlots.release();
        }
    }

    @Override
    public void terminate(String resourceId) {
        TrackedProcess tracked = resourceId == null ? null : processes.remove(resourceId);
        if (tracked != null) {
            tracked.process.destroy();
            persist();
        }
    }

    @Override
    public List<WorkerProcessInfo> processes() {
        List<WorkerProcessInfo> alive = new ArrayList<>(processes.size());
        boolean removed = false;
        for (Map.Entry<String, TrackedProcess> entry : processes.entrySet()) {
            TrackedProcess tracked = entry.getValue();
            if (tracked.process.isAlive()) {
                alive.add(tracked.toInfo(entry.getKey()));
            } else if (processes.remove(entry.getKey(), tracked)) {
                removed = true;
            }
        }
        if (removed) {
            persist();
        }
        alive.sort(Comparator.comparing(WorkerProcessInfo::getResourceId));
        return Collections.unmodifiableList(alive);
    }

    /**
     * Adopts child processes recorded before an agent restart.
     *
     * <p>Processes whose pid is still alive are put back under management; dead entries are
     * dropped. Nothing is killed here: a restart of the agent must not take down the workers the
     * previous instance started.
     */
    public void recover() {
        Path stateFile = stateFile();
        if (!Files.isRegularFile(stateFile)) {
            return;
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(stateFile, StandardCharsets.UTF_8);
        } catch (IOException e) {
            LOG.warn("Cannot read worker state file {}", stateFile, e);
            return;
        }
        for (String line : lines) {
            String[] parts = line.trim().split("\t");
            if (parts.length != 3) {
                continue;
            }
            try {
                String resourceId = parts[0];
                long jobId = Long.parseLong(parts[1]);
                long pid = Long.parseLong(parts[2]);
                if (resourceId.isEmpty() || processes.containsKey(resourceId)) {
                    continue;
                }
                ProcessHandle handle = ProcessHandle.of(pid).orElse(null);
                if (handle != null && handle.isAlive()) {
                    processes.put(
                            resourceId,
                            new TrackedProcess(
                                    jobId,
                                    pid,
                                    new AdoptedProcess(handle),
                                    WorkerProcessInfo.State.RUNNING));
                }
            } catch (NumberFormatException e) {
                LOG.warn("Ignoring malformed line in worker state file {}: {}", stateFile, line);
            }
        }
        persist();
    }

    private void persist() {
        try {
            Files.createDirectories(stateDirectory);
            List<String> lines = new ArrayList<>(processes.size());
            for (Map.Entry<String, TrackedProcess> entry : processes.entrySet()) {
                TrackedProcess tracked = entry.getValue();
                lines.add(entry.getKey() + "\t" + tracked.jobId + "\t" + tracked.pid);
            }
            lines.sort(Comparator.naturalOrder());
            Path target = stateFile();
            Path temporary = target.resolveSibling(target.getFileName() + ".tmp");
            Files.write(temporary, lines, StandardCharsets.UTF_8);
            try {
                Files.move(
                        temporary,
                        target,
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            LOG.warn(
                    "Cannot persist worker state under {}; adopted processes after an agent "
                            + "restart will be incomplete",
                    stateDirectory,
                    e);
        }
    }

    private Path stateFile() {
        return stateDirectory.resolve(STATE_FILE_NAME);
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value;
    }

    private static final class TrackedProcess {

        private final long jobId;
        private final long pid;
        private final LaunchedWorkerProcess process;
        private final WorkerProcessInfo.State state;

        private TrackedProcess(
                long jobId,
                long pid,
                LaunchedWorkerProcess process,
                WorkerProcessInfo.State state) {
            this.jobId = jobId;
            this.pid = pid;
            this.process = process;
            this.state = state;
        }

        private WorkerProcessInfo toInfo(String resourceId) {
            return new WorkerProcessInfo(resourceId, jobId, pid, state);
        }
    }

    private static final class AdoptedProcess implements LaunchedWorkerProcess {

        private final ProcessHandle handle;

        private AdoptedProcess(ProcessHandle handle) {
            this.handle = handle;
        }

        @Override
        public long pid() {
            return handle.pid();
        }

        @Override
        public boolean isAlive() {
            return handle.isAlive();
        }

        @Override
        public void destroy() {
            handle.destroy();
            try {
                handle.onExit().get(DESTROY_GRACE_MILLIS, TimeUnit.MILLISECONDS);
            } catch (Exception e) {
                if (handle.isAlive()) {
                    handle.destroyForcibly();
                }
            }
        }
    }
}
