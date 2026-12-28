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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerAttributes;
import org.apache.seatunnel.engine.server.resourcemanager.dedicated.DedicatedWorkerWaitQueue;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rpc.RpcOperation;
import org.apache.seatunnel.engine.server.rpc.WorkerRpcTransport;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    @Getter public final ConcurrentMap<Address, WorkerProfile> registerWorker;

    protected final NodeEngine nodeEngine;

    /**
     * Transport for worker calls, or {@code null} to keep using the Hazelcast operation service.
     *
     * <p>It is set at assembly time by a control plane that reaches workers over its own transport.
     * Only operations that are already an {@link RpcOperation} can travel over it.
     */
    private volatile WorkerRpcTransport workerRpcTransport;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    @Getter private final SlotAllocationStrategy slotAllocationStrategy;

    private volatile DedicatedWorkerWaitQueue dedicatedWorkerWaitQueue;
    private volatile long dedicatedWorkerWaitTimeoutMillis;
    /** Per-job replacement queues; a dedicated job waits only for its own workers. */
    private final Map<Long, DedicatedWait> dedicatedWaits = new ConcurrentHashMap<>();
    /** Jobs whose slot requests may only match workers they own. */
    private final Set<Long> dedicatedJobs = ConcurrentHashMap.newKeySet();

    private final FixedSlotReservations fixedSlotReservations = new FixedSlotReservations();

    /**
     * Refresh round opened by the caller for one resource pre-apply round. Handlers created on the
     * same thread while a round is active share its gate, so all task-group requests and their
     * retries perform at most one live-profile refresh sweep per round.
     */
    private final ThreadLocal<WorkerProfileRefreshRound> activeRefreshRound = new ThreadLocal<>();

    // Track master-side slot request cost without changing allocation behavior.
    private final AtomicLong requestSlotOperationSuccessCount = new AtomicLong();
    private final AtomicLong requestSlotOperationNoSlotCount = new AtomicLong();
    private final AtomicLong requestSlotOperationFailureCount = new AtomicLong();
    private final AtomicLong requestSlotOperationLastInvocationLatencyMs = new AtomicLong();
    private final AtomicLong requestSlotOperationMaxInvocationLatencyMs = new AtomicLong();

    public AbstractResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        this.registerWorker = new ConcurrentHashMap<>();
        this.nodeEngine = nodeEngine;
        this.engineConfig = engineConfig;
        this.mode = engineConfig.getMode();

        switch (engineConfig.getSlotServiceConfig().getAllocateStrategy()) {
            case SYSTEM_LOAD:
                this.slotAllocationStrategy = new SystemLoadStrategy();
                break;
            case SLOT_RATIO:
                this.slotAllocationStrategy = new SlotRatioStrategy();
                break;
            case RANDOM:
            default:
                this.slotAllocationStrategy = new RandomStrategy();
                break;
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
     * through the normal worker heartbeat path; this startup synchronization only prevents an
     * existing member from being absent from the master-side registry until its next heartbeat.
     */
    protected void syncExistingWorkerProfiles() {
        log.info("Synchronizing existing worker profiles");
        List<Address> aliveNode =
                nodeEngine.getClusterService().getMembers().stream()
                        .map(Member::getAddress)
                        .collect(Collectors.toList());
        log.info("init live nodes: {}", aliveNode);
        List<CompletableFuture<Void>> futures =
                aliveNode.stream()
                        .map(
                                node ->
                                        sendToMember(new SyncWorkerProfileOperation(), node)
                                                .thenAccept(
                                                        p -> {
                                                            if (p != null) {
                                                                registerWorker.put(
                                                                        node, (WorkerProfile) p);
                                                                log.info(
                                                                        "received new worker register: "
                                                                                + ((WorkerProfile)
                                                                                                p)
                                                                                        .getAddress());
                                                            }
                                                        }))
                        .collect(Collectors.toList());
        futures.forEach(CompletableFuture::join);

        log.info("registerWorker: {}", registerWorker);
    }

    /**
     * Opens a round whose handlers share one live-profile refresh gate. The caller must invoke
     * {@link #endWorkerProfileRefreshRound()} in a {@code finally} block. Calling this while a
     * round is already active replaces it for the current thread.
     *
     * <p>Used by {@code JobMaster#preApplyResources} so a genuine shortage costs at most one sync
     * sweep per scheduling round instead of one sweep per task group and retry attempt.
     */
    public void beginWorkerProfileRefreshRound() {
        activeRefreshRound.set(new WorkerProfileRefreshRound());
    }

    /** Closes the round opened by {@link #beginWorkerProfileRefreshRound()}. */
    public void endWorkerProfileRefreshRound() {
        activeRefreshRound.remove();
    }

    /**
     * Returns the gate for the refresh round active on this thread, or a fresh single-use gate when
     * the caller did not open a round (direct {@link #applyResources} calls).
     */
    WorkerProfileRefreshRound currentWorkerProfileRefreshRound() {
        WorkerProfileRefreshRound round = activeRefreshRound.get();
        return round != null ? round : new WorkerProfileRefreshRound();
    }

    /**
     * Once-only gate for live worker-profile refresh sweeps. Shared by every {@link
     * ResourceRequestHandler} created inside one pre-apply round, including their retry attempts.
     */
    static final class WorkerProfileRefreshRound {
        private final AtomicBoolean refreshed = new AtomicBoolean();

        boolean tryStartRefresh() {
            return refreshed.compareAndSet(false, true);
        }
    }

    /**
     * Fetches the live {@link WorkerProfile} from {@code worker} via {@link
     * SyncWorkerProfileOperation} and publishes it through {@link #heartbeat}.
     *
     * <p>Used when a fixed-slot pre-check fails against a cached heartbeat snapshot that may lag
     * behind the worker (for example a delayed heartbeat after slot release). Must not be called
     * while holding {@link #fixedSlotReservationLock()}.
     *
     * @return the live profile, or {@code null} when the member is gone, this manager has no {@link
     *     NodeEngine}, the worker is not a slot service, or the sync fails
     */
    WorkerProfile syncLiveWorkerProfile(Address worker) {
        if (worker == null || nodeEngine == null) {
            return null;
        }
        if (nodeEngine.getClusterService().getMember(worker) == null) {
            return null;
        }
        try {
            WorkerProfile profile =
                    (WorkerProfile) sendToMember(new SyncWorkerProfileOperation(), worker).join();
            if (profile != null) {
                heartbeat(profile);
            }
            return profile;
        } catch (Exception e) {
            log.warn("Failed to sync live worker profile from {}: {}", worker, e.getMessage());
            return null;
        }
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId, ResourceProfile resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        applyResources(jobId, Collections.singletonList(resourceProfile), tagFilter)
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
                while (registerWorker.isEmpty() && isRunning) {
                    log.info("waiting current worker register to resource manager...");
                    Thread.sleep(DEFAULT_WORKER_CHECK_INTERVAL);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void memberRemoved(MembershipServiceEvent event) {
        log.warn(
                "Node heartbeat timeout, disconnected for resource manager. "
                        + "Node Address: "
                        + event.getMember().getAddress());
        Address workerAddress = event.getMember().getAddress();
        registerWorker.remove(workerAddress);
        releaseFixedSlotReservationsForWorker(workerAddress);
    }

    @Override
    public void resetSlotAllocationState(long jobId) {
        slotAllocationStrategy.resetJobState(jobId);
    }

    /**
     * Enables the dedicated-worker suspension rule on this manager.
     *
     * <p>Once enabled, a request that cannot be satisfied does not fail immediately: it waits for
     * one of this job's replacement workers (see {@link DedicatedWorkerWaitQueue}) and retries once
     * the replacement is live. Without a registered queue the manager keeps the shared-mode
     * behaviour, where an unsatisfiable request fails right away.
     *
     * @param queue queue woken by the job's replacement loop; must outlive this manager
     * @param timeoutMillis longest time a request waits for a replacement
     */
    public void enableDedicatedWorkerWait(DedicatedWorkerWaitQueue queue, long timeoutMillis) {
        Objects.requireNonNull(queue, "queue");
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }
        this.dedicatedWorkerWaitQueue = queue;
        this.dedicatedWorkerWaitTimeoutMillis = timeoutMillis;
    }

    /**
     * Registers the dedicated wait of one job.
     *
     * <p>Each dedicated job waits for its own replacement workers, so one job's replacement never
     * wakes another job's pending request. The job is also marked dedicated: from now on its slot
     * requests match only the workers it owns.
     *
     * @param jobId job being prepared
     * @param queue queue woken by that job's replacement loop
     * @param timeoutMillis longest time the job's request waits for a replacement
     */
    public void enableDedicatedWorkerWait(
            long jobId, DedicatedWorkerWaitQueue queue, long timeoutMillis) {
        Objects.requireNonNull(queue, "queue");
        if (timeoutMillis <= 0) {
            throw new IllegalArgumentException("timeoutMillis must be positive");
        }
        dedicatedJobs.add(jobId);
        dedicatedWaits.put(jobId, new DedicatedWait(queue, timeoutMillis));
    }

    /**
     * Stops treating a job as dedicated.
     *
     * <p>Called when the job reaches a terminal state and its workers have been reclaimed, so its
     * queue and ownership filter do not outlive it.
     *
     * @param jobId finished job
     */
    public void clearDedicatedJob(long jobId) {
        dedicatedJobs.remove(jobId);
        dedicatedWaits.remove(jobId);
    }

    /** @return whether slot requests of this job match only its own workers */
    public boolean isDedicatedJob(long jobId) {
        return dedicatedJobs.contains(jobId);
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        DedicatedWait dedicated = dedicatedWaits.get(jobId);
        DedicatedWorkerWaitQueue queue =
                dedicated == null ? dedicatedWorkerWaitQueue : dedicated.queue;
        if (queue == null) {
            return applyResourcesNow(jobId, resourceProfile, tagFilter);
        }
        long timeoutMillis =
                dedicated == null ? dedicatedWorkerWaitTimeoutMillis : dedicated.timeoutMillis;
        CompletableFuture<List<SlotProfile>> result = new CompletableFuture<>();
        requestWithDedicatedWait(queue, timeoutMillis, jobId, resourceProfile, tagFilter, result);
        return result;
    }

    /**
     * Requests slots once and, when the request fails for lack of resources, waits for a
     * replacement worker and retries exactly once.
     *
     * <p>Only {@link NoEnoughResourceException} triggers the wait. Any other failure, and a retry
     * that still cannot be satisfied, completes the caller's future exceptionally, so the wait
     * cannot turn a genuine capacity problem into an endless suspension.
     */
    private void requestWithDedicatedWait(
            DedicatedWorkerWaitQueue queue,
            long timeoutMillis,
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            CompletableFuture<List<SlotProfile>> result) {
        CompletableFuture<List<SlotProfile>> attempt;
        try {
            attempt = applyResourcesNow(jobId, resourceProfile, tagFilter);
        } catch (RuntimeException e) {
            if (!isNoEnoughResource(e)) {
                result.completeExceptionally(e);
                return;
            }
            awaitReplacementThenRetry(
                    queue, timeoutMillis, jobId, resourceProfile, tagFilter, result);
            return;
        }
        attempt.whenComplete(
                (slots, error) -> {
                    if (error == null) {
                        result.complete(slots);
                    } else if (isNoEnoughResource(error)) {
                        awaitReplacementThenRetry(
                                queue, timeoutMillis, jobId, resourceProfile, tagFilter, result);
                    } else {
                        result.completeExceptionally(error);
                    }
                });
    }

    private void awaitReplacementThenRetry(
            DedicatedWorkerWaitQueue queue,
            long timeoutMillis,
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            CompletableFuture<List<SlotProfile>> result) {
        CompletableFuture<Void> wait = queue.awaitWorker(jobId, timeoutMillis);
        wait.whenComplete(
                (ignored, waitError) -> {
                    if (waitError != null) {
                        result.completeExceptionally(waitError);
                        return;
                    }
                    CompletableFuture<List<SlotProfile>> retry;
                    try {
                        retry = applyResourcesNow(jobId, resourceProfile, tagFilter);
                    } catch (RuntimeException e) {
                        result.completeExceptionally(e);
                        return;
                    }
                    retry.whenComplete(
                            (slots, error) -> {
                                if (error != null) {
                                    result.completeExceptionally(error);
                                } else {
                                    result.complete(slots);
                                }
                            });
                });
    }

    private CompletableFuture<List<SlotProfile>> applyResourcesNow(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter) {
        waitingWorkerRegister();
        ConcurrentMap<Address, WorkerProfile> matchedWorker =
                dedicatedJobs.contains(jobId)
                        ? filterDedicatedWorkers(jobId)
                        : filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            if (dedicatedJobs.contains(jobId)) {
                log.error("Dedicated job {} has no registered worker of its own.", jobId);
            } else {
                log.error("No matched worker with tag filter {}.", tagFilter);
            }
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId, resourceProfile, matchedWorker, this, slotAllocationStrategy)
                .request(tagFilter);
    }

    private static boolean isNoEnoughResource(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof NoEnoughResourceException) {
                return true;
            }
            Throwable cause = current.getCause();
            if (cause == current) {
                return false;
            }
            current = cause;
        }
        return false;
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

    /**
     * Installs the transport that reaches workers on a non-Hazelcast control plane.
     *
     * @param workerRpcTransport transport for worker calls, or {@code null} to keep Hazelcast
     */
    public void setWorkerRpcTransport(WorkerRpcTransport workerRpcTransport) {
        this.workerRpcTransport = workerRpcTransport;
    }

    /**
     * Answers whether a worker is still part of the cluster.
     *
     * <p>The default reads the Hazelcast member view. A control plane without that view overrides
     * this with its own membership.
     *
     * @param address worker address
     * @return whether the worker can still be called
     */
    protected boolean isWorkerAlive(Address address) {
        return nodeEngine != null && nodeEngine.getClusterService().getMember(address) != null;
    }

    @SuppressWarnings("unchecked")
    protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
        WorkerRpcTransport transport = workerRpcTransport;
        if (transport != null && operation instanceof RpcOperation) {
            return (CompletableFuture<E>)
                    new CompletableFuture<>(
                            transport.callWorker(address, (RpcOperation) operation));
        }
        return new CompletableFuture<>(
                NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address));
    }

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
    public CompletableFuture<Void> releaseResources(long jobId, List<SlotProfile> profiles) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (SlotProfile profile : profiles) {
            futures.add(releaseResource(jobId, profile));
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
    public CompletableFuture<Void> releaseResource(long jobId, SlotProfile profile) {
        if (isWorkerAlive(profile.getWorker())) {
            CompletableFuture<WorkerProfile> future =
                    sendToMember(new ReleaseSlotOperation(jobId, profile), profile.getWorker());
            return future.thenAccept(this::heartbeat);
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public boolean slotActiveCheck(SlotProfile profile) {
        boolean active = false;
        WorkerProfile workerProfile = registerWorker.get(profile.getWorker());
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
    public void heartbeat(WorkerProfile workerProfile) {
        if (!registerWorker.containsKey(workerProfile.getAddress())) {
            log.info("received new worker register: " + workerProfile.getAddress());
            sendToMember(new ResetResourceOperation(), workerProfile.getAddress()).join();
        } else {
            log.debug("received worker heartbeat from: " + workerProfile.getAddress());
        }
        registerWorker.put(workerProfile.getAddress(), workerProfile);

        this.updateWorkerLoad(workerProfile);
    }

    /** Update worker load info. */
    private void updateWorkerLoad(WorkerProfile workerProfile) {
        if (slotAllocationStrategy instanceof SystemLoadStrategy
                && Objects.nonNull(workerProfile.getSystemLoadInfo())) {
            ((SystemLoadStrategy) slotAllocationStrategy)
                    .updateWorkerLoad(
                            workerProfile.getAddress(), workerProfile.getSystemLoadInfo());
        }
    }

    @Override
    public List<SlotProfile> getUnassignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getUnassignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotProfile> getAssignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getAssignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public int workerCount(Map<String, String> tags) {
        return filterWorkerByTag(tags).size();
    }

    /**
     * Selects the workers a dedicated job owns.
     *
     * <p>The ownership check is a hard constraint applied before any tag filter: a job never
     * schedules on another job's worker, and an agent exposes no slots. The job's {@code
     * tag_filter} selects the hosts its workers are launched on, not the workers themselves.
     *
     * @param jobId requesting job
     * @return owned workers, as a snapshot so allocation cannot observe a registry mutation
     */
    private ConcurrentMap<Address, WorkerProfile> filterDedicatedWorkers(long jobId) {
        return registerWorker.entrySet().stream()
                .filter(
                        e ->
                                DedicatedWorkerAttributes.ownerJobId(e.getValue().getAttributes())
                                        == jobId)
                .collect(Collectors.toConcurrentMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private ConcurrentMap<Address, WorkerProfile> filterWorkerByTag(Map<String, String> tagFilter) {
        if (tagFilter == null || tagFilter.isEmpty()) {
            return registerWorker;
        }
        return registerWorker.entrySet().stream()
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

    /**
     * Lock that makes fixed-slot selection and reservation atomic across resource handlers.
     *
     * <p>Hold this lock while choosing a worker and reserving one of its unassigned slots.
     * Releasing a reservation does not require the lock.
     */
    Object fixedSlotReservationLock() {
        return fixedSlotReservations.lock();
    }

    /**
     * Whether {@code worker} has a fixed slot that satisfies {@code required} and is not already
     * reserved for an in-flight request.
     */
    boolean hasUnreservedFixedSlot(WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.hasMatchingSlot(worker, required, System.nanoTime());
    }

    /**
     * Reserves one matching fixed slot on {@code worker}. Caller must hold {@link
     * #fixedSlotReservationLock()}.
     *
     * @return the reservation (slot + ownership token), or {@code null} when no matching slot is
     *     free to reserve
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlot(
            WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.tryReserve(worker, required, System.nanoTime());
    }

    /**
     * Drops the in-flight lease only when {@code reservation} still owns it. Idempotent for a late
     * or duplicate callback: a replacement lease at the same key is left untouched.
     */
    void releaseFixedSlotReservation(FixedSlotReservations.FixedSlotReservation reservation) {
        fixedSlotReservations.release(reservation);
    }

    boolean isFixedSlotReserved(Address worker, int slotId) {
        return fixedSlotReservations.isReserved(worker, slotId, System.nanoTime());
    }

    /**
     * Test hook. Installs a lease with an explicit deadline and returns its ownership token. A
     * deadline in the past is treated as not reserved on the next read.
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlotUntil(
            Address worker, int slotId, long untilNanos) {
        return fixedSlotReservations.reserveUntil(worker, slotId, untilNanos);
    }

    /** Test hook. Rewrites a lease deadline without changing its ownership token. */
    void overrideFixedSlotReservationDeadline(
            FixedSlotReservations.FixedSlotReservation reservation, long untilNanos) {
        fixedSlotReservations.overrideDeadline(reservation, untilNanos);
    }

    /** Same membership-removal path as {@link #memberRemoved}. */
    void releaseFixedSlotReservationsForWorker(Address worker) {
        fixedSlotReservations.releaseWorker(worker);
    }

    int fixedSlotReservationCount() {
        return fixedSlotReservations.activeCount(System.nanoTime());
    }

    /** Replacement queue and wait bound of one dedicated job. */
    private static final class DedicatedWait {
        private final DedicatedWorkerWaitQueue queue;
        private final long timeoutMillis;

        private DedicatedWait(DedicatedWorkerWaitQueue queue, long timeoutMillis) {
            this.queue = queue;
            this.timeoutMillis = timeoutMillis;
        }
    }
}
