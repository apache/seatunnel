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
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceEventHandler;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.HostAwareResourceManagerDriver;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Driver that provisions a job's workers as child processes on hosts that run an agent.
 *
 * <p>One instance serves one job. It launches on the host chosen by the placement ledger, tracks
 * the workers it owns, polls the agents so an unexpected exit reaches the resource manager as a
 * termination event, and reclaims everything on shutdown. It never launches without a host, which
 * keeps placement decisions in one place.
 */
@Experimental
public final class ProcessResourceManagerDriver
        implements HostAwareResourceManagerDriver<ResourceID> {

    private static final Logger LOG = LoggerFactory.getLogger(ProcessResourceManagerDriver.class);

    private final long jobId;
    private final WorkerAgentRegistry agents;
    private final long pollIntervalMillis;
    private final AtomicInteger sequence = new AtomicInteger();
    private final Map<ResourceID, WorkerAgent> owned = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    private volatile ResourceEventHandler<ResourceID> eventHandler;
    private volatile ScheduledFuture<?> polling;

    /**
     * Creates the driver for one job.
     *
     * @param jobId job that owns the launched workers
     * @param agents registry of agents by host
     * @param pollIntervalMillis interval used to observe process exits; zero disables polling
     */
    public ProcessResourceManagerDriver(
            long jobId, WorkerAgentRegistry agents, long pollIntervalMillis) {
        this.jobId = jobId;
        this.agents = Objects.requireNonNull(agents, "agents");
        if (pollIntervalMillis < 0) {
            throw new IllegalArgumentException(
                    "pollIntervalMillis must be non-negative, got " + pollIntervalMillis);
        }
        this.pollIntervalMillis = pollIntervalMillis;
    }

    @Override
    public void initialize(
            ResourceEventHandler<ResourceID> resourceEventHandler,
            ScheduledExecutorService mainThreadExecutor,
            Executor ioExecutor,
            Supplier<String> masterAddress) {
        this.eventHandler = Objects.requireNonNull(resourceEventHandler, "resourceEventHandler");
        if (pollIntervalMillis > 0) {
            polling =
                    mainThreadExecutor.scheduleWithFixedDelay(
                            this::pollAgents,
                            pollIntervalMillis,
                            pollIntervalMillis,
                            TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public CompletableFuture<ResourceID> requestWorker(WorkerSpecification specification) {
        return failed(
                new UnsupportedOperationException(
                        "Dedicated workers must be launched on a host chosen by the placement "
                                + "ledger; call requestWorker(specification, hostId)"));
    }

    @Override
    public CompletableFuture<ResourceID> requestWorker(
            WorkerSpecification specification, String hostId) {
        if (closed.get()) {
            return failed(new IllegalStateException("The driver for job " + jobId + " is closed"));
        }
        WorkerAgent agent = agents.agentFor(hostId).orElse(null);
        if (agent == null) {
            return failed(
                    new IllegalStateException(
                            "No worker agent is registered on host '" + hostId + "'"));
        }
        ResourceID resourceId = new ResourceID(jobId + "-" + sequence.incrementAndGet());
        try {
            agent.launch(
                    new WorkerLaunchRequest(
                            jobId,
                            resourceId.getResourceIdString(),
                            specification.getMemoryMb(),
                            specification.getCpuCores(),
                            specification.getSlots()));
        } catch (RuntimeException e) {
            return failed(e);
        }
        owned.put(resourceId, agent);
        return CompletableFuture.completedFuture(resourceId);
    }

    /**
     * Takes over workers a previous driver instance launched on one host.
     *
     * <p>Only processes the agent still reports are adopted, so a worker that exited while the
     * coordinator was changing is left for the caller to replace instead of being kept as a phantom
     * owned worker. Adopted workers are polled and released like launched ones.
     */
    @Override
    public Set<ResourceID> adoptWorkers(String hostId, Collection<ResourceID> workers) {
        if (closed.get() || workers == null || workers.isEmpty()) {
            return Collections.emptySet();
        }
        WorkerAgent agent = agents.agentFor(hostId).orElse(null);
        if (agent == null) {
            return Collections.emptySet();
        }
        List<WorkerProcessInfo> processes;
        try {
            processes = agent.processes();
        } catch (RuntimeException e) {
            LOG.warn(
                    "Cannot list workers on host {} while adopting job {} workers",
                    hostId,
                    jobId,
                    e);
            return Collections.emptySet();
        }
        Set<ResourceID> adopted = new LinkedHashSet<>();
        for (ResourceID worker : workers) {
            if (worker == null) {
                continue;
            }
            if (contains(processes, worker.getResourceIdString())
                    && owned.putIfAbsent(worker, agent) == null) {
                adopted.add(worker);
            }
        }
        return adopted;
    }

    @Override
    public CompletableFuture<Void> releaseWorker(ResourceID worker) {
        if (worker == null) {
            return CompletableFuture.completedFuture(null);
        }
        WorkerAgent agent = owned.remove(worker);
        if (agent != null) {
            try {
                agent.terminate(worker.getResourceIdString());
            } catch (RuntimeException e) {
                return failed(e);
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void stopWorkers() {
        RuntimeException failure = terminateAll();
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> current = polling;
        if (current != null) {
            current.cancel(false);
        }
        RuntimeException failure = terminateAll();
        if (failure != null) {
            LOG.warn("Failed to reclaim every worker of job {}", jobId, failure);
        }
    }

    /** @return workers this driver currently owns */
    public int ownedWorkers() {
        return owned.size();
    }

    private void pollAgents() {
        for (Map.Entry<ResourceID, WorkerAgent> entry : owned.entrySet()) {
            ResourceID resourceId = entry.getKey();
            try {
                List<WorkerProcessInfo> processes = entry.getValue().processes();
                if (!contains(processes, resourceId.getResourceIdString())) {
                    if (owned.remove(resourceId) != null) {
                        ResourceEventHandler<ResourceID> handler = eventHandler;
                        if (handler != null) {
                            handler.onWorkerTerminated(
                                    resourceId,
                                    "Worker process "
                                            + resourceId.getResourceIdString()
                                            + " is no longer running on the agent");
                        }
                    }
                }
            } catch (RuntimeException e) {
                ResourceEventHandler<ResourceID> handler = eventHandler;
                if (handler != null) {
                    handler.onError(e);
                } else {
                    LOG.warn("Worker agent check failed for {}", resourceId, e);
                }
            }
        }
    }

    private RuntimeException terminateAll() {
        RuntimeException failure = null;
        for (Map.Entry<ResourceID, WorkerAgent> entry : owned.entrySet()) {
            try {
                entry.getValue().terminate(entry.getKey().getResourceIdString());
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        owned.clear();
        return failure;
    }

    private static boolean contains(List<WorkerProcessInfo> processes, String resourceId) {
        for (WorkerProcessInfo process : processes) {
            if (process.getResourceId().equals(resourceId)) {
                return true;
            }
        }
        return false;
    }

    private static <T> CompletableFuture<T> failed(Throwable failure) {
        CompletableFuture<T> future = new CompletableFuture<>();
        future.completeExceptionally(failure);
        return future;
    }
}
