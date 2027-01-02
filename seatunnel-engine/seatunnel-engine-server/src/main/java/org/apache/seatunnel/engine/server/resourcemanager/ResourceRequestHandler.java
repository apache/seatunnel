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
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager.ALL_WORKERS;

/** Handle each slot request from resource manager */
public class ResourceRequestHandler {

    private static final ILogger LOGGER = Logger.getLogger(ResourceRequestHandler.class);
    private final CompletableFuture<List<SlotProfile>> completableFuture;
    // Keep every acknowledged slot until the whole round succeeds or rollback finishes.
    private final ConcurrentMap<Integer, SlotProfile> resultSlotProfiles;
    private final ConcurrentMap<Address, WorkerProfile> registerWorker;
    private final Predicate<WorkerProfile> workerFilter;

    private static final int MAX_RETRY_TIMES = 3;
    private static final long INITIAL_RETRY_BACKOFF_MILLIS = 50L;
    private static final long MAX_RETRY_BACKOFF_MILLIS = 1000L;

    private final long jobId;
    private final int requestedHeapMb;

    private final List<ResourceProfile> resourceProfile;

    private final AbstractResourceManager resourceManager;

    private final AllocateStrategy allocateStrategy;

    private final SlotAllocationStrategy slotAllocationStrategy;

    private final int maxRetryTimes;

    private final long initialRetryBackoffMillis;

    private final long maxRetryBackoffMillis;

    private final AtomicBoolean requestStarted = new AtomicBoolean();

    private final AtomicBoolean completionStarted = new AtomicBoolean(false);

    /**
     * Once-only gate for live-profile refresh sweeps, shared with the other handlers of the same
     * pre-apply round when the caller opened one.
     */
    private final AbstractResourceManager.WorkerProfileRefreshRound refreshRound;

    public ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy) {
        this(
                jobId,
                resourceProfile,
                registerWorker,
                resourceManager,
                slotAllocationStrategy,
                ALL_WORKERS,
                0);
    }

    /** Retain the filter so slot replies and heartbeats can replace workers between attempts. */
    ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy,
            Predicate<WorkerProfile> workerFilter,
            int requestedHeapMb) {
        this(
                jobId,
                resourceProfile,
                registerWorker,
                resourceManager,
                slotAllocationStrategy,
                workerFilter,
                requestedHeapMb,
                MAX_RETRY_TIMES,
                INITIAL_RETRY_BACKOFF_MILLIS,
                MAX_RETRY_BACKOFF_MILLIS);
    }

    @VisibleForTesting
    ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy,
            int maxRetryTimes,
            long initialRetryBackoffMillis,
            long maxRetryBackoffMillis) {
        this(
                jobId,
                resourceProfile,
                registerWorker,
                resourceManager,
                slotAllocationStrategy,
                ALL_WORKERS,
                0,
                maxRetryTimes,
                initialRetryBackoffMillis,
                maxRetryBackoffMillis);
    }

    private ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy,
            Predicate<WorkerProfile> workerFilter,
            int requestedHeapMb,
            int maxRetryTimes,
            long initialRetryBackoffMillis,
            long maxRetryBackoffMillis) {
        this.completableFuture = new CompletableFuture<>();
        this.resultSlotProfiles = new ConcurrentHashMap<>();
        this.jobId = jobId;
        this.requestedHeapMb = requestedHeapMb;
        this.resourceProfile = Collections.unmodifiableList(new ArrayList<>(resourceProfile));
        this.registerWorker = registerWorker;
        this.workerFilter = workerFilter;
        this.resourceManager = resourceManager;
        this.allocateStrategy =
                resourceManager.getEngineConfig().getSlotServiceConfig().getAllocateStrategy();
        this.slotAllocationStrategy = slotAllocationStrategy;
        this.refreshRound = resourceManager.currentWorkerProfileRefreshRound();
        this.maxRetryTimes = Math.max(1, maxRetryTimes);
        this.initialRetryBackoffMillis = Math.max(0L, initialRetryBackoffMillis);
        this.maxRetryBackoffMillis =
                Math.max(this.initialRetryBackoffMillis, maxRetryBackoffMillis);
    }

    /** Starts this request once. All callers observe the same allocation or rollback. */
    public CompletableFuture<List<SlotProfile>> request(Map<String, String> tags) {
        if (!requestStarted.compareAndSet(false, true)) {
            return completableFuture;
        }
        if (resourceProfile.isEmpty()) {
            completableFuture.complete(Collections.emptyList());
        } else {
            requestSlotWithRetry(
                    stillNeedRequestIndexes(),
                    maxRetryTimes,
                    AbstractResourceManager.copyTagFilter(tags));
        }
        return completableFuture;
    }

    /** Waits for every in-flight RPC before deciding whether to commit, retry or roll back. */
    private void requestSlotWithRetry(
            List<Integer> requestIndexes, int remainingAttempts, Map<String, String> tags) {
        if (completionStarted.get()) {
            return;
        }
        try {
            checkRunning();
            getAllOfFuture(requestSlotsWithStaleSnapshotRefresh(requestIndexes))
                    .whenComplete(
                            (unused, error) -> {
                                try {
                                    if (error != null) {
                                        completeRequestWithException(toExternalException(error));
                                        return;
                                    }
                                    checkRunning();
                                    List<Integer> missing = stillNeedRequestIndexes();
                                    if (missing.isEmpty()) {
                                        completeRequest();
                                    } else if (remainingAttempts <= 1) {
                                        handleRetryExhausted(missing, tags);
                                    } else {
                                        scheduleRetry(missing, remainingAttempts, tags);
                                    }
                                } catch (Throwable t) {
                                    completeRequestWithException(toExternalException(t));
                                }
                            });
        } catch (Throwable t) {
            completeRequestWithException(toExternalException(t));
        }
    }

    private void checkRunning() {
        if (!resourceManager.isRunning()) {
            throw new IllegalStateException("Resource manager has already been closed");
        }
    }

    private void completeRequest() {
        List<SlotProfile> slots = new ArrayList<>(resourceProfile.size());
        for (int i = 0; i < resourceProfile.size(); i++) {
            slots.add(Objects.requireNonNull(resultSlotProfiles.get(i)));
        }
        if (resourceManager.tryCommitSlotAllocation(
                () -> completionStarted.compareAndSet(false, true))) {
            if (!completableFuture.complete(slots)) {
                releaseOrphanedSlots();
            }
            return;
        }
        if (!completionStarted.get()) {
            completeRequestWithException(
                    toExternalException(
                            new IllegalStateException("Resource manager has already been closed")));
        }
    }

    private void releaseOrphanedSlots() {
        try {
            releaseAllResourceInternal(Collections.emptyList(), true)
                    .whenComplete(
                            (ignored, releaseError) -> {
                                if (releaseError != null) {
                                    LOGGER.warning(
                                            String.format(
                                                    "Failed to release slots after cancelled request for job %d",
                                                    jobId),
                                            releaseError);
                                }
                            });
        } catch (Throwable t) {
            LOGGER.warning(
                    String.format(
                            "Failed to release slots after cancelled request for job %d", jobId),
                    t);
        }
    }

    private void scheduleRetry(
            List<Integer> missing, int remainingAttempts, Map<String, String> tags) {
        long delay = calculateRetryBackoffMillis(maxRetryTimes - remainingAttempts + 1);
        LOGGER.info(
                String.format(
                        "Retrying slot request for job %d (%d unassigned slots, remaining attempts: %d, backoff: %dms)",
                        jobId, missing.size(), remainingAttempts - 1, delay));
        resourceManager.scheduleSlotRequestRetry(
                delay,
                () -> requestSlotWithRetry(missing, remainingAttempts - 1, tags),
                error -> completeRequestWithException(toExternalException(error)));
    }

    private void handleRetryExhausted(List<Integer> missing, Map<String, String> tags) {
        if (resourceManager.supportDynamicWorker()) {
            checkRunning();
            dispatchDynamicWorkerFallback(missing, tags);
            return;
        }
        LOGGER.warning(buildFailureMessage());
        completeRequestWithException(
                new NoEnoughResourceException(
                        "can't apply resource request with retry times: " + maxRetryTimes));
    }

    /** Offloads blocking worker provisioning so it never stalls the shared retry scheduler. */
    private void dispatchDynamicWorkerFallback(List<Integer> missing, Map<String, String> tags) {
        try {
            CompletableFuture.EXECUTOR.execute(
                    () -> {
                        try {
                            checkRunning();
                            applyByDynamicWorker(missing, tags);
                        } catch (Throwable t) {
                            completeRequestWithException(toExternalException(t));
                        }
                    });
        } catch (Throwable t) {
            completeRequestWithException(toExternalException(t));
        }
    }

    private long calculateRetryBackoffMillis(int retryAttempt) {
        if (initialRetryBackoffMillis <= 0 || maxRetryBackoffMillis <= 0) {
            return 0L;
        }
        long baseDelay = initialRetryBackoffMillis;
        for (int i = 1; i < retryAttempt && baseDelay < maxRetryBackoffMillis; i++) {
            if (baseDelay > maxRetryBackoffMillis / 2) {
                baseDelay = maxRetryBackoffMillis;
                break;
            }
            baseDelay *= 2;
        }
        long remainingHeadroom = maxRetryBackoffMillis - baseDelay;
        long jitterBound = Math.max(0L, baseDelay / 4 - 1);
        long maxJitter = Math.min(remainingHeadroom, jitterBound);
        return baseDelay + ThreadLocalRandom.current().nextLong(maxJitter + 1);
    }

    private List<Integer> stillNeedRequestIndexes() {
        List<Integer> needRequestIndexes = new ArrayList<>();
        for (int i = 0; i < resourceProfile.size(); i++) {
            if (!resultSlotProfiles.containsKey(i)) {
                needRequestIndexes.add(i);
            }
        }
        return needRequestIndexes;
    }

    private int findNullIndexInResultSlotProfiles() {
        for (int i = 0; i < resourceProfile.size(); i++) {
            if (!resultSlotProfiles.containsKey(i)) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Selects workers and sends slot requests. When the cached heartbeat snapshot has no free
     * unreserved fixed slot for an index, refreshes live worker profiles (outside the reservation
     * lock) and retries those indexes once in this attempt.
     *
     * <p>The refresh sweep runs at most once per pre-apply round: later task-group handlers and
     * retry attempts in the same round reuse the already published profiles instead of sending
     * another {@code SyncWorkerProfileOperation} to every worker, so a genuine shortage does not
     * multiply sync RPCs by groups and retries.
     *
     * <p>Without that refresh, an empty {@code allOf} would complete immediately and burn {@link
     * #MAX_RETRY_TIMES} against a stale view that never asks the worker. A true shortage still
     * fails after the retries: the live sync returns the same free set and in-flight reservations
     * continue to hide claimed slots.
     */
    private List<CompletableFuture<SlotAndWorkerProfile>> requestSlotsWithStaleSnapshotRefresh(
            List<Integer> requestIndexes) {
        SlotRequestRound firstRound = requestSlots(requestIndexes);
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture =
                new ArrayList<>(firstRound.futures);
        if (firstRound.unsentIndexes.isEmpty()) {
            return allRequestFuture;
        }
        try {
            if (refreshWorkerProfilesFromLiveMembers()) {
                SlotRequestRound refreshedRound = requestSlots(firstRound.unsentIndexes);
                allRequestFuture.addAll(refreshedRound.futures);
            }
        } catch (Throwable error) {
            // Other RPCs in this round may still return slots that need to be released.
            CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
            failed.completeExceptionally(error);
            allRequestFuture.add(failed);
        }
        return allRequestFuture;
    }

    private SlotRequestRound requestSlots(List<Integer> requestIndexes) {
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture = new ArrayList<>();
        List<Integer> unsentIndexes = new ArrayList<>();

        for (int index : requestIndexes) {
            try {
                ResourceProfile resource = resourceProfile.get(index);
                WorkerSelection selection = selectWorker(resource);
                if (selection.workerProfile.isPresent()) {
                    allRequestFuture.add(
                            singleResourceRequestToMember(
                                    index,
                                    resource,
                                    selection.workerProfile.get(),
                                    selection.reservation));
                } else {
                    // Leave the original index unassigned so a live-profile refresh, retry, or
                    // dynamic-worker provisioning can handle it after in-flight slot requests
                    // finish.
                    LOGGER.fine("No suitable worker for resource: " + resource);
                    unsentIndexes.add(index);
                }
            } catch (Throwable error) {
                // Other RPCs in this round may still return slots that need to be released.
                CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
                failed.completeExceptionally(error);
                allRequestFuture.add(failed);
            }
        }
        return new SlotRequestRound(allRequestFuture, unsentIndexes);
    }

    /** Each selection needs a fresh, mutable snapshot for the random allocation strategy. */
    private List<WorkerProfile> getCandidateWorkers() {
        if (workerFilter == ALL_WORKERS) {
            return new ArrayList<>(registerWorker.values());
        }
        return registerWorker.values().stream()
                .filter(workerFilter)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    /**
     * Replaces cached worker profiles with live ones from {@link
     * AbstractResourceManager#syncLiveWorkerProfile}. Runs outside {@link
     * AbstractResourceManager#fixedSlotReservationLock()}. Only the first caller in a refresh round
     * performs the sweep; other handlers and retries in that round skip it.
     *
     * @return {@code true} if at least one live worker profile was fetched in this sweep
     */
    private boolean refreshWorkerProfilesFromLiveMembers() {
        if (!refreshRound.tryStartRefresh()) {
            return false;
        }
        boolean refreshedAny = false;
        for (WorkerProfile candidate : getCandidateWorkers()) {
            checkRunning();
            Address address = candidate.getAddress();
            WorkerProfile fresh = resourceManager.syncLiveWorkerProfile(address);
            if (fresh != null) {
                // The manager publishes its own snapshots in heartbeat order.
                if (registerWorker != resourceManager.getRegisterWorker()) {
                    registerWorker.put(address, fresh);
                }
                refreshedAny = true;
            }
        }
        return refreshedAny;
    }

    /**
     * Selects a worker and, for a fixed slot, reserves that slot for the in-flight request.
     *
     * <p>Handlers for one job run concurrently against the last heartbeat snapshot. Reserving the
     * slot here keeps a second handler from counting the same unassigned slot and later failing
     * with {@link NoEnoughResourceException} when the worker rejects the extra request. Dynamic
     * slots are not reserved; the worker mints a new slot when unassigned resource remains.
     */
    private WorkerSelection selectWorker(ResourceProfile resource) {
        synchronized (resourceManager.fixedSlotReservationLock()) {
            Optional<WorkerProfile> workerProfile = preCheckWorkerResource(resource);
            if (!workerProfile.isPresent() || workerProfile.get().isDynamicSlot()) {
                return new WorkerSelection(workerProfile, null);
            }
            FixedSlotReservations.FixedSlotReservation reservation =
                    resourceManager.reserveFixedSlot(workerProfile.get(), resource);
            if (reservation == null) {
                return new WorkerSelection(Optional.empty(), null);
            }
            return new WorkerSelection(workerProfile, reservation);
        }
    }

    private void completeRequestWithException(Throwable error) {
        completeRequestWithException(error, Collections.emptyList());
    }

    private void completeRequestWithException(Throwable error, List<SlotProfile> extraSlots) {
        if (!completionStarted.compareAndSet(false, true)) {
            return;
        }
        try {
            releaseAllResourceInternal(extraSlots, false)
                    .whenComplete((ignored, releaseError) -> finishRollback(error, releaseError));
        } catch (Throwable t) {
            finishRollback(error, t);
        }
    }

    private void finishRollback(Throwable error, Throwable releaseError) {
        if (releaseError != null && releaseError != error) {
            error.addSuppressed(releaseError);
        }
        if (!completableFuture.completeExceptionally(error) && releaseError != null) {
            LOGGER.warning(
                    String.format(
                            "Failed to release slots during rollback of already-completed request for job %d",
                            jobId),
                    releaseError);
        }
    }

    private CompletableFuture<SlotAndWorkerProfile> singleResourceRequestToMember(
            int index,
            ResourceProfile r,
            WorkerProfile workerProfile,
            FixedSlotReservations.FixedSlotReservation reservation) {
        AtomicBoolean reservationReleased = new AtomicBoolean(false);
        Runnable releaseReservation =
                () -> {
                    if (reservationReleased.compareAndSet(false, true)) {
                        resourceManager.releaseFixedSlotReservation(reservation);
                    }
                };
        try {
            checkRunning();
        } catch (Throwable error) {
            releaseReservation.run();
            CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
            failed.completeExceptionally(error);
            return failed;
        }
        long invocationStartNanos = System.nanoTime();
        CompletableFuture<SlotAndWorkerProfile> future;
        try {
            future =
                    Objects.requireNonNull(
                            resourceManager.requestSlot(jobId, r, workerProfile, requestedHeapMb));
        } catch (Throwable error) {
            future = new CompletableFuture<>();
            future.completeExceptionally(error);
        }
        try {
            return future.whenComplete(
                    (slotAndWorkerProfile, error) -> {
                        long elapsedMillis = elapsedMillisSince(invocationStartNanos);
                        try {
                            if (error != null) {
                                resourceManager.recordRequestSlotOperationFailure(elapsedMillis);
                                return;
                            }
                            if (slotAndWorkerProfile == null) {
                                resourceManager.recordRequestSlotOperationFailure(elapsedMillis);
                                throw new IllegalStateException(
                                        "Missing slot response for job "
                                                + jobId
                                                + " from "
                                                + workerProfile.getAddress());
                            }
                            SlotProfile slot = slotAndWorkerProfile.getSlotProfile();
                            if (slot != null) {
                                // Record ownership before metrics or heartbeat so rollback never
                                // loses an acknowledged allocation.
                                resultSlotProfiles.put(index, slot);
                                resourceManager.recordRequestSlotOperationSuccess(elapsedMillis);
                            } else {
                                resourceManager.recordRequestSlotOperationNoSlot(elapsedMillis);
                            }
                            // Apply the worker snapshot before dropping the lease so a
                            // concurrent handler observes the assignment first.
                            resourceManager.heartbeat(slotAndWorkerProfile.getWorkerProfile());
                        } finally {
                            releaseReservation.run();
                        }
                    });
        } catch (Throwable callbackError) {
            releaseReservation.run();
            CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
            failed.completeExceptionally(callbackError);
            return failed;
        }
    }

    private long elapsedMillisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    /**
     * Chooses a worker that can satisfy {@code r}. Fixed slots already reserved for an in-flight
     * request are not counted, so callers see the capacity concurrent handlers have claimed from
     * the current snapshot.
     */
    @VisibleForTesting
    public Optional<WorkerProfile> preCheckWorkerResource(ResourceProfile r) {
        List<WorkerProfile> workerProfiles = getCandidateWorkers();

        List<WorkerProfile> availableWorkers =
                workerProfiles.stream()
                        .filter(worker -> worker.accepts(jobId, requestedHeapMb))
                        .filter(worker -> resourceManager.hasUnreservedFixedSlot(worker, r))
                        .collect(Collectors.toList());

        Optional<WorkerProfile> workerProfile =
                slotAllocationStrategy.selectWorker(availableWorkers, jobId);

        if (!workerProfile.isPresent()) {
            // Check if there are still unassigned resources
            if (allocateStrategy == AllocateStrategy.RANDOM) {
                Collections.shuffle(workerProfiles);
            }
            workerProfile =
                    workerProfiles.stream()
                            .filter(WorkerProfile::isDynamicSlot)
                            .filter(worker -> worker.accepts(jobId, requestedHeapMb))
                            .filter(worker -> worker.getUnassignedResource().enoughThan(r))
                            .findAny();
        }

        return workerProfile;
    }

    /** Requests only missing slots and validates the entire reply before publishing allocations. */
    private void applyByDynamicWorker(List<Integer> needApplyIndex, Map<String, String> tags) {
        List<ResourceProfile> resources =
                needApplyIndex.stream().map(resourceProfile::get).collect(Collectors.toList());
        resourceManager.findNewWorker(resources, tags);
        checkRunning();
        resourceManager
                .applyResources(jobId, resources, tags, requestedHeapMb)
                .whenComplete(
                        (slots, error) -> {
                            try {
                                if (error != null) {
                                    completeRequestWithException(toExternalException(error));
                                    return;
                                }
                                if (slots == null
                                        || slots.isEmpty()
                                        || slots.size() != needApplyIndex.size()
                                        || slots.stream().anyMatch(Objects::isNull)) {
                                    // Even surplus slots without a matching index must be released.
                                    completeRequestWithException(
                                            toExternalException(
                                                    new IllegalStateException(
                                                            "Invalid dynamic slot response for job "
                                                                    + jobId)),
                                            slots == null ? Collections.emptyList() : slots);
                                    return;
                                }
                                for (int i = 0; i < slots.size(); i++) {
                                    resultSlotProfiles.put(needApplyIndex.get(i), slots.get(i));
                                }
                                completeRequest();
                            } catch (Throwable t) {
                                completeRequestWithException(toExternalException(t));
                            }
                        });
    }

    private CompletableFuture<Void> releaseAllResourceInternal(
            List<SlotProfile> extraSlots, boolean orphanRelease) {
        List<SlotProfile> acquiredSlots = new ArrayList<>(resultSlotProfiles.values());
        extraSlots.stream().filter(Objects::nonNull).forEach(acquiredSlots::add);
        int appliedCount = acquiredSlots.size();
        int requiredCount = resourceProfile.size();

        String slotIds =
                acquiredSlots.stream()
                        .map(
                                slot ->
                                        String.format(
                                                "Slot-%d@%s", slot.getSlotID(), slot.getWorker()))
                        .collect(Collectors.joining(", "));

        if (orphanRelease) {
            LOGGER.warning(
                    String.format(
                            "Releasing %d granted slots after cancelled request for job: %d, slots: [%s]",
                            appliedCount, jobId, slotIds));
        } else {
            LOGGER.warning(
                    String.format(
                            "Apply resource not success for job: %d, required: %d slots, applied: %d slots, "
                                    + "releasing slots: [%s], remaining: %d slots not assigned",
                            jobId,
                            requiredCount,
                            appliedCount,
                            slotIds,
                            Math.max(0, requiredCount - appliedCount)));
        }

        acquiredSlots.forEach(
                profile ->
                        LOGGER.fine(
                                String.format(
                                        "Releasing slot %d for job %d from worker %s",
                                        profile.getSlotID(), jobId, profile.getWorker())));
        List<CompletableFuture<Void>> releaseFutures =
                acquiredSlots.stream()
                        .map(
                                profile ->
                                        releaseResourceWithRetry(
                                                resourceManager,
                                                jobId,
                                                profile,
                                                Constant.OPERATION_RETRY_TIME))
                        .collect(Collectors.toList());
        return getAllOfFuture(releaseFutures);
    }

    static CompletableFuture<Void> releaseResourceWithRetry(
            AbstractResourceManager resourceManager,
            long jobId,
            SlotProfile slotProfile,
            int remainingAttempts) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> releaseFuture;
        try {
            releaseFuture =
                    Objects.requireNonNull(resourceManager.releaseResource(jobId, slotProfile));
        } catch (Throwable e) {
            releaseFuture = new CompletableFuture<>();
            releaseFuture.completeExceptionally(e);
        }
        releaseFuture.whenComplete(
                (ignored, error) -> {
                    if (error == null) {
                        result.complete(null);
                    } else if (remainingAttempts > 1
                            && !(unwrapCompletionException(error) instanceof Error)) {
                        LOGGER.warning(
                                String.format(
                                        "Release slot %d for job %d failed, retrying (%d attempts left)",
                                        slotProfile.getSlotID(), jobId, remainingAttempts - 1),
                                error);
                        releaseResourceWithRetry(
                                        resourceManager, jobId, slotProfile, remainingAttempts - 1)
                                .whenComplete(
                                        (retryIgnored, retryError) -> {
                                            if (retryError == null) {
                                                result.complete(null);
                                            } else {
                                                result.completeExceptionally(retryError);
                                            }
                                        });
                    } else {
                        result.completeExceptionally(error);
                    }
                });
        return result;
    }

    private Throwable toExternalException(Throwable error) {
        Throwable root = unwrapCompletionException(error);
        if (root instanceof Error || root instanceof NoEnoughResourceException) {
            return root;
        }
        return new NoEnoughResourceException(buildFailureMessage(), root);
    }

    private String buildFailureMessage() {
        int failedIndex = findNullIndexInResultSlotProfiles();
        if (failedIndex < 0) {
            return "Failed to finalize slot allocation for job " + jobId;
        }
        return String.format(
                "Apply resource not success for job: %d, required: %d slots, obtained: %d slots, "
                        + "first unassigned resource at index %d: %s",
                jobId,
                resourceProfile.size(),
                resultSlotProfiles.size(),
                failedIndex,
                resourceProfile.get(failedIndex));
    }

    private static Throwable unwrapCompletionException(Throwable error) {
        Throwable current = error;
        while (current instanceof ExecutionException || current instanceof CompletionException) {
            if (current.getCause() == null) {
                break;
            }
            current = current.getCause();
        }
        return current;
    }

    private static CompletableFuture<Void> getAllOfFuture(
            List<? extends CompletableFuture<?>> futures) {
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]));
    }

    private static final class WorkerSelection {
        private final Optional<WorkerProfile> workerProfile;
        private final FixedSlotReservations.FixedSlotReservation reservation;

        private WorkerSelection(
                Optional<WorkerProfile> workerProfile,
                FixedSlotReservations.FixedSlotReservation reservation) {
            this.workerProfile = workerProfile;
            this.reservation = reservation;
        }
    }

    private static final class SlotRequestRound {
        private final List<CompletableFuture<SlotAndWorkerProfile>> futures;
        private final List<Integer> unsentIndexes;

        private SlotRequestRound(
                List<CompletableFuture<SlotAndWorkerProfile>> futures,
                List<Integer> unsentIndexes) {
            this.futures = futures;
            this.unsentIndexes = unsentIndexes;
        }
    }
}
