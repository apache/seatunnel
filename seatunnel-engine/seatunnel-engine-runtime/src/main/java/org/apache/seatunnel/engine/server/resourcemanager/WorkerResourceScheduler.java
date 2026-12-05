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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.rpc.ResourceManagerGateway;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.LoadBasedSlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomWorkerSelection;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.WorkerSelection;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/** Worker registration, allocation and rollback for an engine coordinator. */
@Slf4j
public abstract class WorkerResourceScheduler<W extends WorkerResources>
        implements WorkerResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    protected final ConcurrentMap<MemberEndpoint, W> workers = new ConcurrentHashMap<>();

    final ResourceManagerGateway gateway;
    private final java.util.function.Function<WorkerResources, W> registryValue;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    @Getter private final WorkerSelection workerSelection;

    // Track master-side slot request cost without changing allocation behavior.
    private final AtomicLong requestSlotOperationSuccessCount = new AtomicLong();
    private final AtomicLong requestSlotOperationNoSlotCount = new AtomicLong();
    private final AtomicLong requestSlotOperationFailureCount = new AtomicLong();
    private final AtomicLong requestSlotOperationLastInvocationLatencyMs = new AtomicLong();
    private final AtomicLong requestSlotOperationMaxInvocationLatencyMs = new AtomicLong();

    protected WorkerResourceScheduler(
            EngineConfig engineConfig,
            ResourceManagerGateway gateway,
            WorkerSelection strategy,
            java.util.function.Function<WorkerResources, W> registryValue) {
        this.registryValue = Objects.requireNonNull(registryValue, "registryValue");
        this.gateway = Objects.requireNonNull(gateway, "gateway");
        this.engineConfig = engineConfig;
        this.mode = engineConfig.getMode();

        this.workerSelection = Objects.requireNonNull(strategy, "strategy");
    }

    /**
     * Creates the scheduling policy used for all allocation and registerWorker callbacks on this
     * coordinator.
     */
    protected static WorkerSelection createDefaultAllocationStrategy(EngineConfig engineConfig) {
        switch (engineConfig.getSlotServiceConfig().getAllocateStrategy()) {
            case SYSTEM_LOAD:
                return new LoadBasedSlotAllocation<>(WorkerResources::endpoint);
            case SLOT_RATIO:
                return new SlotRatioAllocation<>(WorkerResources::endpoint);
            case RANDOM:
            default:
                return new RandomWorkerSelection();
        }
    }

    @Override
    public void init() {
        if (!isRunning) {
            throw new IllegalStateException("Resource manager has already been closed");
        }
        syncExistingWorkerProfiles();
    }

    /**
     * Synchronizes profiles from Engine workers that are already cluster members when this resource
     * manager starts.
     *
     * <p>This method does not request or create worker processes. Kubernetes resource managers
     * launch those processes through their platform drivers. Newly joined workers register later
     * through the normal worker registerWorker path; this startup synchronization only prevents an
     * existing member from being absent from the master-side registry until its next
     * registerWorker.
     */
    protected void syncExistingWorkerProfiles() {
        log.info("Synchronizing existing worker profiles");
        List<MemberEndpoint> aliveNode = gateway.memberEndpoints();
        log.info("init live nodes: {}", aliveNode);
        List<CompletableFuture<Void>> futures =
                aliveNode.stream()
                        .map(
                                node ->
                                        gateway.syncWorker(node)
                                                .thenAccept(
                                                        p -> {
                                                            if (p != null) {
                                                                workers.put(
                                                                        node,
                                                                        registryValue.apply(p));
                                                                log.info(
                                                                        "received new worker register: "
                                                                                + p.endpoint());
                                                            }
                                                        }))
                        .collect(Collectors.toList());
        futures.forEach(CompletableFuture::join);

        log.info("registerWorker: {}", workers);
    }

    @Override
    public CompletableFuture<SlotAllocation> requestSlot(
            long jobId, ResourceProfile resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        CompletableFuture<SlotAllocation> completableFuture = new CompletableFuture<>();
        requestSlots(jobId, Collections.singletonList(resourceProfile), tagFilter)
                .whenComplete(
                        (profile, error) -> {
                            if (error != null) {
                                completableFuture.completeExceptionally(error);
                            } else {
                                completableFuture.complete(profile.get(0));
                            }
                        });
        return completableFuture;
    }

    private void waitingWorkerRegister() {
        if (ExecutionMode.LOCAL.equals(mode)) {
            // Local mode, should wait worker(master node) register.
            try {
                while (workers.isEmpty() && isRunning) {
                    log.info("waiting current worker register to resource manager...");
                    Thread.sleep(DEFAULT_WORKER_CHECK_INTERVAL);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void memberRemoved(MemberEndpoint endpoint) {
        log.warn(
                "Node registerWorker timeout, disconnected for resource manager. Node Address: {}",
                endpoint);
        workers.remove(endpoint);
    }

    @Override
    public Map<MemberEndpoint, WorkerResources> snapshotWorkers() {
        return new HashMap<>(workers);
    }

    @Override
    public CompletableFuture<List<SlotAllocation>> requestSlots(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        waitingWorkerRegister();
        ConcurrentMap<MemberEndpoint, W> matchedWorker = filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", tagFilter);
            throw new NoEnoughResourceException();
        }
        return new SlotRequestBatch(jobId, resourceProfile, matchedWorker, this, workerSelection)
                .allocate(tagFilter);
    }

    protected boolean supportDynamicWorker() {
        return false;
    }

    /**
     * find new worker in third party resource manager, it returned after worker register successes.
     *
     * @param resourceProfiles the worker should have resource profile list
     */
    protected void findNewWorker(
            List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
        throw new UnsupportedOperationException(
                "Unsupported operation to find new worker in " + this.getClass().getName());
    }

    @Override
    public final synchronized void close() {
        if (!isRunning) {
            return;
        }
        isRunning = false;
        try {
            closeResourceManager();
        } catch (Exception e) {
            throw new IllegalStateException("Could not close resource manager", e);
        }
    }

    /** Adds deployment-specific cleanup to the common idempotent close lifecycle. */
    protected void closeResourceManager() throws Exception {}

    void recordRequestSlotOperationSuccess(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationSuccessCount.incrementAndGet();
    }

    void recordRequestSlotOperationNoSlot(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationNoSlotCount.incrementAndGet();
    }

    void recordRequestSlotOperationFailure(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationFailureCount.incrementAndGet();
    }

    private void updateRequestSlotOperationLatency(long elapsedMillis) {
        requestSlotOperationLastInvocationLatencyMs.set(elapsedMillis);
        requestSlotOperationMaxInvocationLatencyMs.accumulateAndGet(elapsedMillis, Math::max);
    }

    /** Returns the latest master-side RequestSlotOperation observability snapshot. */
    @Override
    public RequestSlotOperationStats getRequestSlotOperationStats() {
        return new RequestSlotOperationStats(
                requestSlotOperationSuccessCount.get(),
                requestSlotOperationNoSlotCount.get(),
                requestSlotOperationFailureCount.get(),
                requestSlotOperationLastInvocationLatencyMs.get(),
                requestSlotOperationMaxInvocationLatencyMs.get());
    }

    @Override
    public CompletableFuture<Void> releaseSlots(
            long jobId, List<? extends SlotAllocation> profiles) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (SlotAllocation profile : profiles) {
            futures.add(releaseSlot(jobId, profile));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete(
                        (r, e) -> {
                            if (e != null) {
                                completableFuture.completeExceptionally(e);
                            } else {
                                completableFuture.complete(null);
                            }
                        });
        return completableFuture;
    }

    @Override
    public CompletableFuture<Void> releaseSlot(long jobId, SlotAllocation profile) {
        MemberEndpoint endpoint = profile.workerEndpoint();
        if (gateway.containsMember(endpoint.getHost(), endpoint.getPort())) {
            CompletableFuture<WorkerResources> future = gateway.releaseSlot(jobId, profile);
            return future.thenAccept(this::registerWorker);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public boolean isCurrentAllocation(SlotAllocation profile) {
        boolean active = false;
        WorkerResources workerProfile = workers.get(profile.workerEndpoint());
        if (workerProfile != null && workerProfile.getAssignedSlots() != null) {
            active =
                    Arrays.stream(workerProfile.getAssignedSlots())
                            .filter(Objects::nonNull)
                            .anyMatch(
                                    s ->
                                            s.getSlotID() == profile.getSlotID()
                                                    && s.getSequence() != null
                                                    && s.getSequence().equals(profile.getSequence())
                                                    && s.getOwnerJobID()
                                                            == profile.getOwnerJobID());
        }

        if (!active) {
            log.info("received slot active check failed, profile: " + profile);
        } else {
            log.info("received slot active check success, profile: " + profile);
        }
        return active;
    }

    @Override
    public void registerWorker(WorkerResources workerProfile) {
        MemberEndpoint endpoint = workerProfile.endpoint();
        if (!workers.containsKey(endpoint)) {
            log.info("received new worker register: " + endpoint);
            gateway.resetWorker(workerProfile).join();
        } else {
            log.debug("received worker registerWorker from: " + endpoint);
        }
        workers.put(endpoint, registryValue.apply(workerProfile));

        this.updateWorkerLoad(workerProfile);
    }

    /** Update worker load info. */
    private void updateWorkerLoad(WorkerResources workerProfile) {
        workerSelection.recordLoad(workerProfile);
    }

    @Override
    public List<SlotAllocation> unassignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getUnassignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotAllocation> assignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getAssignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public int workerCount(Map<String, String> tags) {
        return filterWorkerByTag(tags).size();
    }

    private ConcurrentMap<MemberEndpoint, W> filterWorkerByTag(Map<String, String> tagFilter) {
        if (tagFilter == null || tagFilter.isEmpty()) {
            return workers;
        }
        return workers.entrySet().stream()
                .filter(
                        e -> {
                            Map<String, String> workerAttr = e.getValue().getAttributes();
                            if (workerAttr == null || workerAttr.isEmpty()) {
                                return false;
                            }
                            boolean match = true;
                            for (Map.Entry<String, String> entry : tagFilter.entrySet()) {
                                if (!workerAttr.containsKey(entry.getKey())
                                        || !workerAttr
                                                .get(entry.getKey())
                                                .equals(entry.getValue())) {
                                    return false;
                                }
                            }
                            return match;
                        })
                .collect(Collectors.toConcurrentMap(Map.Entry::getKey, Map.Entry::getValue));
    }
}
