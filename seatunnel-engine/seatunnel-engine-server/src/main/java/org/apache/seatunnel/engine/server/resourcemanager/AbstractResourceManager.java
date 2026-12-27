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

import org.apache.seatunnel.shade.com.google.common.annotations.VisibleForTesting;

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    @Getter public final ConcurrentMap<Address, WorkerProfile> registerWorker;

    protected final NodeEngine nodeEngine;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    @Getter private final SlotAllocationStrategy slotAllocationStrategy;

    /**
     * Overall budget for one synchronous live-profile refresh sweep; mirrors the grant deadline
     * {@code JobMaster.GRANT_COMPLETION_TIMEOUT_SECONDS} gives one aggregate allocation attempt.
     * See {@link #syncLiveWorkerProfile(Address, long)}.
     */
    static final long LIVE_PROFILE_SYNC_BUDGET_NANOS = TimeUnit.SECONDS.toNanos(30);

    /** Listener fired after every worker-truth update; see {@link #setResourceTruthListener}. */
    private volatile Runnable resourceTruthListener;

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
        List<CompletableFuture<WorkerProfile>> futures =
                aliveNode.stream()
                        .map(
                                node ->
                                        this.<WorkerProfile>sendToMember(
                                                new SyncWorkerProfileOperation(), node))
                        .collect(Collectors.toList());
        // Run reconciliation on the initializing thread, not on an RPC completion thread.
        // A concurrent first heartbeat may have registered a newer profile already.
        for (CompletableFuture<WorkerProfile> future : futures) {
            WorkerProfile profile = future.join();
            if (profile != null) {
                registerWorker.computeIfAbsent(
                        profile.getAddress(),
                        address -> {
                            if (!profile.isDynamicSlot()
                                    && profile.getAssignedSlots() != null
                                    && profile.getAssignedSlots().length > 0) {
                                sendToMember(
                                                new ResetResourceOperation(
                                                        collectLiveAssignments()),
                                                address)
                                        .join();
                                // The snapshot taken before reset still counts reclaimed slots as
                                // assigned.
                                return this.<WorkerProfile>sendToMember(
                                                new SyncWorkerProfileOperation(), address)
                                        .join();
                            }
                            return profile;
                        });
                log.info("received new worker register: " + profile.getAddress());
            }
        }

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
        return syncLiveWorkerProfile(worker, LIVE_PROFILE_SYNC_BUDGET_NANOS);
    }

    /**
     * Fetches the worker's live slot profile with a bounded wait. The synchronous sweep happens
     * while request creation still runs — before the aggregate future exists for the caller's grant
     * deadline to cover — so an unbounded RPC here would stall the caller (the plan's allocation
     * lock, and from the matcher the single matcher thread) past the intended grant deadline. The
     * budget mirrors {@code JobMaster.GRANT_COMPLETION_TIMEOUT_SECONDS} so one refresh sweep can
     * never outlive the allocation attempt it serves.
     *
     * @return the live profile, or {@code null} when the member is gone, this manager has no {@link
     *     NodeEngine}, the worker is not a slot service, the sync fails, or it exceeds the budget
     */
    WorkerProfile syncLiveWorkerProfile(Address worker, long timeoutNanos) {
        if (worker == null || nodeEngine == null) {
            return null;
        }
        if (nodeEngine.getClusterService().getMember(worker) == null) {
            return null;
        }
        try {
            WorkerProfile profile =
                    (WorkerProfile)
                            sendToMember(new SyncWorkerProfileOperation(), worker)
                                    .get(timeoutNanos, TimeUnit.NANOSECONDS);
            if (profile != null) {
                heartbeat(profile);
            }
            return profile;
        } catch (InterruptedException e) {
            // The caller owns the interrupt policy — a matcher epoch reset or a job teardown
            // interrupts this thread to stop the allocation. Restoring the flag lets the refresh
            // sweep abort and the caller's bounded grant wait throw immediately, so an interrupted
            // epoch cannot keep reserving and publishing slots; swallowing it here would let the
            // previous matcher continue allocating after ResourceMatcher.reset().
            Thread.currentThread().interrupt();
            log.warn("Interrupted while syncing live worker profile from {}", worker);
            return null;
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

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        return applyResources(jobId, resourceProfile, tagFilter, false);
    }

    /**
     * Aggregate request variant for the declarative wait loop. The matcher re-evaluates a waiter on
     * every worker-truth update, so "still does not fit" is an expected outcome there rather than
     * an error; the request handler keeps its diagnostics at FINE level.
     */
    public CompletableFuture<List<SlotProfile>> applyResourcesQuietly(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        return applyResources(jobId, resourceProfile, tagFilter, true);
    }

    private CompletableFuture<List<SlotProfile>> applyResources(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Map<String, String> tagFilter,
            boolean quietFailures)
            throws NoEnoughResourceException {
        waitingWorkerRegister();
        ConcurrentMap<Address, WorkerProfile> matchedWorker = filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            if (quietFailures) {
                log.info("No matched worker with tag filter {}.", tagFilter);
            } else {
                log.error("No matched worker with tag filter {}.", tagFilter);
            }
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId,
                        resourceProfile,
                        matchedWorker,
                        this,
                        slotAllocationStrategy,
                        quietFailures)
                .request(tagFilter);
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

    protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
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
        if (nodeEngine.getClusterService().getMember(profile.getWorker()) != null) {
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
            // A worker this master has not seen (typically after a master failover) gets one
            // reset. It carries the ownership view so the worker reclaims only assignments the
            // master no longer records, instead of wiping slots that running jobs still use.
            WorkerProfile registered =
                    registerWorker.computeIfAbsent(
                            workerProfile.getAddress(),
                            address -> {
                                sendToMember(
                                                new ResetResourceOperation(
                                                        collectLiveAssignments()),
                                                address)
                                        .join();
                                return workerProfile;
                            });
            if (registered != workerProfile) {
                // Startup (or another heartbeat) already published a post-reset snapshot.
                return;
            }
        } else {
            log.debug("received worker heartbeat from: " + workerProfile.getAddress());
            registerWorker.put(workerProfile.getAddress(), workerProfile);
        }

        this.updateWorkerLoad(workerProfile);
        notifyResourceTruthListener();
    }

    /**
     * Registers a callback fired after every worker-truth update (periodic heartbeats, slot request
     * responses, and slot release acknowledgments all flow through {@link #heartbeat}).
     *
     * <p>This is the single trigger point for declarative slot consumers (e.g. the fixed-slot
     * {@code ResourceMatcher}): every heartbeat is a fresh, complete view of free slots, so a
     * listener that re-evaluates its waiters on each call can never miss a state change. The
     * callback runs synchronously on the heartbeat thread and must be cheap and non-blocking;
     * listeners should hand work to their own executor.
     */
    public void setResourceTruthListener(Runnable listener) {
        this.resourceTruthListener = listener;
    }

    private void notifyResourceTruthListener() {
        Runnable listener = resourceTruthListener;
        if (listener == null) {
            return;
        }
        try {
            listener.run();
        } catch (Throwable e) {
            log.warn("resource truth listener failed", e);
        }
    }

    /**
     * Collects the allocations the master still records as owned for live jobs.
     *
     * <p>Both IMaps persist across a master failover, so this view is available as soon as the new
     * master starts handling worker heartbeats, before any {@code JobMaster} is restored. An
     * assignment is included only when its owner job is non-terminal in {@code runningJobStateIMap}
     * and it has an entry in {@code ownedSlotProfilesIMap}; the worker matches by allocation
     * identity (worker, slot id, sequence). A grant that only ever lived in the old master's memory
     * has no durable entry and is therefore reclaimed, which is exactly the capacity the old
     * wipe-everything reset used to recover.
     *
     * <p>If the view cannot be read, {@code null} is returned and the worker keeps every
     * assignment: a missed reclamation is recoverable on a later reset, while an incorrect
     * reclamation kills a running job.
     *
     * @return live owned assignments, or {@code null} when the view is unavailable
     */
    @VisibleForTesting
    Set<SlotProfile> collectLiveAssignments() {
        try {
            IMap<Object, Object> runningJobStateIMap =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_STATE);
            Set<Long> liveJobIds = new HashSet<>();
            for (Map.Entry<Object, Object> entry : runningJobStateIMap.entrySet()) {
                Object key = entry.getKey();
                if (!(key instanceof Long)) {
                    continue;
                }
                Object state = entry.getValue();
                if (state instanceof JobStatus && !((JobStatus) state).isEndState()) {
                    liveJobIds.add((Long) key);
                }
            }

            IMap<Object, Object> ownedSlotProfilesIMap =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Set<SlotProfile> liveAssignments = new HashSet<>();
            for (Object pipelineAssignments : ownedSlotProfilesIMap.values()) {
                if (!(pipelineAssignments instanceof Map)) {
                    continue;
                }
                for (Object value : ((Map<?, ?>) pipelineAssignments).values()) {
                    if (!(value instanceof SlotProfile)) {
                        continue;
                    }
                    SlotProfile assignment = (SlotProfile) value;
                    if (assignment.getSequence() != null
                            && liveJobIds.contains(assignment.getOwnerJobID())) {
                        liveAssignments.add(assignment);
                    }
                }
            }
            return liveAssignments;
        } catch (Exception e) {
            log.warn(
                    "failed to collect live slot assignments for worker reset, keeping all assignments: {}",
                    e.getMessage());
            return null;
        }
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
}
