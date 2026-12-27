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
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.VersionedSyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.VersionedWorkerProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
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
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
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
        List<Member> aliveMembers = new ArrayList<>(nodeEngine.getClusterService().getMembers());
        List<Address> aliveNode =
                aliveMembers.stream().map(Member::getAddress).collect(Collectors.toList());
        log.info("init live nodes: {}", aliveNode);
        List<CompletableFuture<Void>> futures =
                aliveMembers.stream()
                        .map(
                                member -> {
                                    Address node = member.getAddress();
                                    UUID memberUuid = member.getUuid();
                                    return sendToMember(new SyncWorkerProfileOperation(), node)
                                            .thenAccept(
                                                    p -> {
                                                        if (p != null) {
                                                            WorkerProfile profile =
                                                                    (WorkerProfile) p;
                                                            if (profile.getProfileMemberUuid()
                                                                    == null) {
                                                                profile.setProfileMemberUuid(
                                                                        memberUuid == null
                                                                                ? null
                                                                                : memberUuid
                                                                                        .toString());
                                                            }
                                                            applyWorkerProfile(profile, false);
                                                            log.info(
                                                                    "received new worker register: "
                                                                            + profile.getAddress());
                                                        }
                                                    });
                                })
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
            VersionedWorkerProfile snapshot = fetchWorkerProfileSnapshot(worker).join();
            return snapshot == null ? null : applyWorkerProfile(snapshot.asWorkerProfile());
        } catch (Exception e) {
            log.warn("Failed to sync live worker profile from {}: {}", worker, e.getMessage());
            return null;
        }
    }

    /**
     * Fetches a worker snapshot using the versioned protocol when the worker supports it.
     *
     * <p>Older workers reject the new operation type. That failure (or a missing response) falls
     * back to the unchanged legacy operation, whose profile keeps the legacy wire layout.
     */
    private CompletableFuture<VersionedWorkerProfile> fetchWorkerProfileSnapshot(Address worker) {
        CompletableFuture<VersionedWorkerProfile> result = new CompletableFuture<>();
        UUID observedMemberUuid = currentMemberUuid(worker);
        String observedMemberIdentity =
                observedMemberUuid == null ? null : observedMemberUuid.toString();
        CompletableFuture<Object> versionedRequest;
        try {
            versionedRequest = sendToMember(new VersionedSyncWorkerProfileOperation(), worker);
        } catch (Throwable startError) {
            fetchLegacyWorkerProfileSnapshot(worker, result, observedMemberIdentity);
            return result;
        }
        versionedRequest.whenComplete(
                (response, error) -> {
                    if (error == null && response instanceof VersionedWorkerProfile) {
                        VersionedWorkerProfile snapshot = (VersionedWorkerProfile) response;
                        snapshot.bindMemberUuidIfAbsent(observedMemberIdentity);
                        result.complete(snapshot);
                        return;
                    }
                    if (error != null) {
                        log.debug(
                                "Versioned worker profile sync is unavailable at {}: {}",
                                worker,
                                error.getMessage());
                    }
                    fetchLegacyWorkerProfileSnapshot(worker, result, observedMemberIdentity);
                });
        return result;
    }

    private void fetchLegacyWorkerProfileSnapshot(
            Address worker,
            CompletableFuture<VersionedWorkerProfile> result,
            String observedMemberIdentity) {
        CompletableFuture<Object> legacyRequest;
        try {
            legacyRequest = sendToMember(new SyncWorkerProfileOperation(), worker);
        } catch (Throwable startError) {
            result.completeExceptionally(startError);
            return;
        }
        legacyRequest.whenComplete(
                (response, error) -> {
                    if (error != null) {
                        result.completeExceptionally(error);
                    } else if (response == null) {
                        result.complete(null);
                    } else {
                        VersionedWorkerProfile snapshot =
                                VersionedWorkerProfile.from((WorkerProfile) response);
                        snapshot.bindMemberUuidIfAbsent(observedMemberIdentity);
                        result.complete(snapshot);
                    }
                });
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
        waitingWorkerRegister();
        ConcurrentMap<Address, WorkerProfile> matchedWorker = filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", tagFilter);
            throw new NoEnoughResourceException();
        }
        return new ResourceRequestHandler(
                        jobId, resourceProfile, matchedWorker, this, slotAllocationStrategy)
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
        // Track the live workers whose slot releases completed successfully. Their
        // post-release profile sync must still run when a different worker's release
        // fails, so the master keeps an accurate free-slot view of the healthy
        // workers while the original release error stays the propagated failure.
        Set<Address> releasedWorkers = ConcurrentHashMap.newKeySet();
        for (SlotProfile profile : profiles) {
            futures.add(
                    releaseResource(jobId, profile, false)
                            .whenComplete(
                                    (unused, error) -> {
                                        if (error == null
                                                && nodeEngine
                                                                .getClusterService()
                                                                .getMember(profile.getWorker())
                                                        != null) {
                                            releasedWorkers.add(profile.getWorker());
                                        }
                                    }));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete(
                        (r, e) -> {
                            refreshWorkerProfiles(releasedWorkers)
                                    .whenComplete(
                                            (unused, refreshError) -> {
                                                if (e != null) {
                                                    completableFuture.completeExceptionally(e);
                                                } else if (refreshError != null) {
                                                    completableFuture.completeExceptionally(
                                                            refreshError);
                                                } else {
                                                    completableFuture.complete(null);
                                                }
                                            });
                        });
        return completableFuture;
    }

    /**
     * Refreshes the master-side worker profile cache for the given workers.
     *
     * <p>This is invoked from the resource-release critical path AFTER the slot release future has
     * already completed on the worker side. We deduplicate by worker so a batch release that
     * targets several slots on the same worker only triggers one profile sync, and we apply the
     * refreshed profile to {@code registerWorker} via {@link #heartbeat(WorkerProfile)}.
     *
     * <p>Note: refresh failures are intentionally propagated to the caller. The slot itself has
     * already been released, so the master cache will be temporarily stale; surfacing the failure
     * lets the outer release future fail loudly rather than silently diverging from the worker
     * state until the next heartbeat corrects it.
     *
     * <p>The returned future is composed with the profile application: application is chained on
     * each worker's own refresh future, and the aggregate of those application futures settles the
     * returned future. A synchronous dispatch failure, a failed refresh or an exception thrown
     * while applying a refreshed profile (for example {@link #heartbeat(WorkerProfile)} joining a
     * reset of a worker that was just removed from the cluster) completes the returned future
     * exceptionally instead of leaving it pending forever, while the workers whose refresh and
     * application succeed still have their fresh profiles applied - one worker's failure must not
     * discard another worker's already-returned snapshot.
     */
    private CompletableFuture<Void> refreshWorkerProfiles(Collection<Address> workers) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (workers.isEmpty()) {
            result.complete(null);
            return result;
        }

        // Profile application is composed on each worker's own refresh future instead of one
        // shared stage, so a failed refresh - or an exception thrown while applying one
        // worker's profile - cannot suppress the application of the other workers' fresh
        // profiles. The aggregate below still fails when any worker failed, so the release
        // caller keeps the loud-failure contract.
        List<CompletableFuture<Void>> applications = new ArrayList<>(workers.size());
        for (Address worker : workers) {
            applications.add(
                    fetchWorkerProfileSnapshot(worker)
                            .thenAccept(
                                    snapshot -> {
                                        if (snapshot != null) {
                                            WorkerProfile workerProfile =
                                                    snapshot.asWorkerProfile();
                                            if (workerProfile != null) {
                                                applyWorkerProfile(workerProfile);
                                            }
                                        }
                                    }));
        }
        CompletableFuture.allOf(applications.toArray(new CompletableFuture[0]))
                .whenComplete(
                        (unused, error) -> {
                            if (error != null) {
                                result.completeExceptionally(error);
                            } else {
                                result.complete(null);
                            }
                        });
        return result;
    }

    @Override
    public CompletableFuture<Void> releaseResource(long jobId, SlotProfile profile) {
        return releaseResource(jobId, profile, true);
    }

    /**
     * Releases a single slot on its owning worker.
     *
     * <p>The {@code refreshWorkerProfile} flag controls whether the master-side worker profile
     * cache is refreshed by this call. The single-slot entry point passes {@code true} so the
     * profile sync runs immediately after the slot release completes; the batch path {@link
     * #releaseResources(long, List)} passes {@code false} and refreshes each involved worker once
     * after all releases finish, instead of syncing per slot. When refreshing, a profile-sync
     * failure is propagated to the returned future even though the slot itself has already been
     * released (see {@link #refreshWorkerProfiles(Collection)}).
     */
    private CompletableFuture<Void> releaseResource(
            long jobId, SlotProfile profile, boolean refreshWorkerProfile) {
        if (nodeEngine.getClusterService().getMember(profile.getWorker()) != null) {
            CompletableFuture<Object> releaseFuture =
                    sendToMember(new ReleaseSlotOperation(jobId, profile), profile.getWorker());
            CompletableFuture<Void> result = new CompletableFuture<>();
            releaseFuture.whenComplete(
                    (unused, error) -> {
                        if (error != null) {
                            result.completeExceptionally(error);
                            return;
                        }
                        if (!refreshWorkerProfile) {
                            result.complete(null);
                            return;
                        }
                        refreshWorkerProfiles(Collections.singleton(profile.getWorker()))
                                .whenComplete(
                                        (refreshUnused, refreshError) -> {
                                            if (refreshError != null) {
                                                result.completeExceptionally(refreshError);
                                            } else {
                                                result.complete(null);
                                            }
                                        });
                    });
            return result;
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
        applyWorkerProfile(workerProfile);
    }

    private WorkerProfile applyWorkerProfile(WorkerProfile workerProfile) {
        return applyWorkerProfile(workerProfile, true);
    }

    private WorkerProfile applyWorkerProfile(
            WorkerProfile workerProfile, boolean initializeMissingWorker) {
        if (workerProfile == null) {
            return null;
        }
        Address workerAddress = workerProfile.getAddress();
        // A worker restart at the same address yields a new cluster member UUID. Snapshots
        // already in flight from the retired member must not overwrite the replacement's
        // capacity view, so reject any snapshot whose member identity is no longer the member
        // currently known at the address.
        if (isSnapshotFromRetiredMember(workerProfile, currentMemberUuid(workerAddress))) {
            log.info(
                    "ignoring worker profile from a retired member at {} (member uuid {})",
                    workerAddress,
                    workerProfile.getProfileMemberUuid());
            return registerWorker.get(workerAddress);
        }
        if (!registerWorker.containsKey(workerAddress)) {
            if (initializeMissingWorker) {
                log.info("received new worker register: " + workerAddress);
                sendToMember(new ResetResourceOperation(), workerAddress).join();
            } else {
                log.info("registered existing worker at master startup: " + workerAddress);
            }
        } else {
            log.debug("received worker heartbeat from: " + workerAddress);
        }

        // The same slot snapshot reaches the master through several independent paths (periodic
        // heartbeat, slot request response, explicit sync after release), so responses can arrive
        // in an order different from the order in which the worker built them. Apply only a
        // snapshot that is not older than the one already cached for this worker.
        AtomicReference<WorkerProfile> accepted = new AtomicReference<>();
        registerWorker.compute(
                workerAddress,
                (address, current) -> {
                    // Re-check under the registry lock because the member can be replaced while
                    // this snapshot is waiting to be applied.
                    if (isSnapshotFromRetiredMember(workerProfile, currentMemberUuid(address))) {
                        accepted.set(current);
                        return current;
                    }
                    if (current != null
                            && selectNewerWorkerProfile(current, workerProfile) == current) {
                        accepted.set(current);
                        if (workerProfile.getProfileVersion() > 0
                                || current.getProfileVersion() > 0) {
                            log.debug(
                                    "ignoring stale worker profile {} (current version {}, incoming version {})",
                                    address,
                                    current.getProfileVersion(),
                                    workerProfile.getProfileVersion());
                        }
                        return current;
                    }
                    accepted.set(workerProfile);
                    // Publish the capacity update and its load sample as one pair inside the same
                    // per-address ordering boundary: a callback that accepted an older revision
                    // must not install its load sample after a newer revision was accepted, or
                    // the scheduling weight regresses behind the cached capacity view.
                    this.updateWorkerLoad(workerProfile);
                    return workerProfile;
                });
        return accepted.get();
    }

    /**
     * Returns the UUID of the cluster member currently registered at the address, or {@code null}
     * when the member is gone or cluster membership is unavailable (for example in a unit test).
     */
    UUID currentMemberUuid(Address address) {
        if (nodeEngine == null) {
            return null;
        }
        Member member = nodeEngine.getClusterService().getMember(address);
        return member == null ? null : member.getUuid();
    }

    /**
     * Whether the snapshot was produced by a member that is no longer the one known at the address.
     * A snapshot without member metadata (legacy wire or an unbound fixture) keeps the legacy
     * behavior; ordering then relies on the profile revision and incarnation only.
     */
    static boolean isSnapshotFromRetiredMember(WorkerProfile snapshot, UUID activeMemberUuid) {
        String snapshotMemberUuid = snapshot.getProfileMemberUuid();
        if (snapshotMemberUuid == null) {
            return false;
        }
        return activeMemberUuid == null || !snapshotMemberUuid.equals(activeMemberUuid.toString());
    }

    /**
     * Chooses the newest snapshot using its worker-assigned revision. Legacy unversioned snapshots
     * remain acceptable until a versioned snapshot is seen, but cannot overwrite a known newer
     * revision. A different worker incarnation resets the revision sequence.
     */
    static WorkerProfile selectNewerWorkerProfile(WorkerProfile current, WorkerProfile incoming) {
        if (current == null) {
            return incoming;
        }
        if (incoming == null) {
            return current;
        }
        String currentIncarnation = current.getProfileIncarnation();
        String incomingIncarnation = incoming.getProfileIncarnation();
        if (currentIncarnation != null
                && incomingIncarnation != null
                && !currentIncarnation.equals(incomingIncarnation)) {
            return incoming;
        }
        if (currentIncarnation != null && incomingIncarnation == null) {
            return current;
        }
        if (currentIncarnation == null && incomingIncarnation != null) {
            return incoming;
        }
        long currentVersion = current.getProfileVersion();
        long incomingVersion = incoming.getProfileVersion();
        if (currentVersion > 0 && incomingVersion <= 0) {
            return current;
        }
        if (currentVersion > 0 && incomingVersion > 0 && incomingVersion < currentVersion) {
            return current;
        }
        return incoming;
    }

    /** Returns whether the worker is still a cluster member, or membership is unavailable. */
    boolean isWorkerMember(Address worker) {
        return nodeEngine == null || nodeEngine.getClusterService().getMember(worker) != null;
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
