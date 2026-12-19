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
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.hazelcast.jet.impl.util.ExceptionUtil.withTryCatch;

/** Handle each slot request from resource manager */
public class ResourceRequestHandler {

    private static final ILogger LOGGER = Logger.getLogger(ResourceRequestHandler.class);
    private final CompletableFuture<List<SlotProfile>> completableFuture;
    /*
     * Cache the slot already request successes, and not request success or not request finished will be null.
     * The key match with {@link resourceProfile} index. Meaning which value in resultSlotProfiles index is null, the
     * resourceProfile with same index in resourceProfile haven't requested successes yet.
     */
    private final ConcurrentMap<Integer, SlotProfile> resultSlotProfiles;
    private final ConcurrentMap<Address, WorkerProfile> registerWorker;

    private static final int MAX_RETRY_TIMES = 3;

    private final long jobId;

    private final List<ResourceProfile> resourceProfile;

    private final AbstractResourceManager resourceManager;

    private final AllocateStrategy allocateStrategy;

    private final SlotAllocationStrategy slotAllocationStrategy;

    private final AtomicBoolean completionStarted = new AtomicBoolean(false);

    /**
     * When {@code true}, an attempt that cannot fit yet is logged at FINE: the declarative wait
     * loop re-runs the attempt on every worker-truth update, so an unsuccessful attempt is the
     * expected case there, not an error.
     */
    private final boolean quietFailures;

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
                false);
    }

    public ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy,
            boolean quietFailures) {
        this.completableFuture = new CompletableFuture<>();
        this.resultSlotProfiles = new ConcurrentHashMap<>();
        this.jobId = jobId;
        this.resourceProfile = resourceProfile;
        this.registerWorker = registerWorker;
        this.resourceManager = resourceManager;
        this.allocateStrategy =
                resourceManager.getEngineConfig().getSlotServiceConfig().getAllocateStrategy();
        this.slotAllocationStrategy = slotAllocationStrategy;
        this.quietFailures = quietFailures;
        this.refreshRound = resourceManager.currentWorkerProfileRefreshRound();
    }

    /**
     * Logs a failed attempt according to the caller's expectations (see {@link #quietFailures}).
     */
    private void logAttemptFailure(String message) {
        if (quietFailures) {
            LOGGER.fine(message);
        } else {
            LOGGER.warning(message);
        }
    }

    public CompletableFuture<List<SlotProfile>> request(Map<String, String> tags) {
        // An empty request has to be completed here, because the only code that
        // completes this future is addSlotToCacheMap(), and that runs once per
        // arriving slot result. With nothing requested it never runs: the
        // retry round resolves immediately, stillNeedRequestIndexes() is empty
        // so no further attempt is made, and the future is left pending
        // forever with no error and no log. Anything joining it -- including
        // the pending-job scheduler through
        // ResourceManager#applyResources -- would block indefinitely.
        if (resourceProfile.isEmpty()) {
            if (completionStarted.compareAndSet(false, true)) {
                completableFuture.complete(Collections.emptyList());
            }
            return completableFuture;
        }
        List<Integer> requestIndexes = new ArrayList<>();
        for (int i = 0; i < resourceProfile.size(); i++) {
            requestIndexes.add(i);
        }
        requestSlotWithRetry(requestIndexes, MAX_RETRY_TIMES, tags);
        return completableFuture;
    }

    private CompletableFuture<SlotAndWorkerProfile> requestSlotWithRetry(
            List<Integer> requestIndexes, int retryTimes, Map<String, String> tags) {
        if (retryTimes <= 0) {
            LOGGER.fine("can't apply resource request with retry times: " + MAX_RETRY_TIMES);
            return CompletableFuture.supplyAsync(
                    () -> {
                        throw new NoEnoughResourceException(
                                "can't apply resource request with retry times: "
                                        + MAX_RETRY_TIMES);
                    });
        }
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture =
                requestSlotsWithStaleSnapshotRefresh(requestIndexes);
        // all resource preCheck done, also had sent request to worker
        return getAllOfFuture(allRequestFuture)
                .whenComplete(
                        withTryCatch(
                                LOGGER,
                                (unused, error) -> {
                                    if (error != null) {
                                        completeRequestWithException(toExternalException(error));
                                        return;
                                    } else {
                                        List<Integer> needRequestIndexes =
                                                stillNeedRequestIndexes();
                                        if (!needRequestIndexes.isEmpty()) {
                                            Exception requestSlotWithRetryError = null;
                                            try {
                                                requestSlotWithRetry(
                                                                needRequestIndexes,
                                                                retryTimes - 1,
                                                                tags)
                                                        .get();
                                            } catch (InterruptedException e) {
                                                // The caller owns the interrupt policy: restore
                                                // the flag so the interruption survives the retry
                                                // machinery and still stops the allocation above
                                                // this handler.
                                                Thread.currentThread().interrupt();
                                                requestSlotWithRetryError = e;
                                            } catch (Exception e) {
                                                logAttemptFailure(
                                                        "request slot with retry error: "
                                                                + e.getMessage());
                                                requestSlotWithRetryError = e;
                                            }
                                            if (requestSlotWithRetryError != null) {
                                                // meaning have some slot not request success
                                                if (resourceManager.supportDynamicWorker()) {
                                                    applyByDynamicWorker(tags);
                                                } else {
                                                    int failedIndex =
                                                            findNullIndexInResultSlotProfiles();
                                                    String failureMessage =
                                                            String.format(
                                                                    "Apply resource not success for job: %d, required: %d slots, obtained: %d slots, "
                                                                            + "first unassigned resource at index %d: %s",
                                                                    jobId,
                                                                    resourceProfile.size(),
                                                                    resultSlotProfiles.size(),
                                                                    failedIndex,
                                                                    resourceProfile.get(
                                                                            failedIndex));
                                                    logAttemptFailure(failureMessage);
                                                    completeRequestWithException(
                                                            toExternalException(
                                                                    failureMessage,
                                                                    requestSlotWithRetryError));
                                                }
                                            }
                                        }
                                    }
                                }));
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
        return 0;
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
        if (Thread.currentThread().isInterrupted()) {
            // The thread was interrupted (a matcher epoch reset or a job teardown) while this
            // attempt or one of its retries was in flight: send nothing, reserve nothing. The
            // caller's bounded grant wait throws immediately and attaches the abandoned-grant
            // release, so the epoch that asked to stop never sees these grants, and the retry
            // loop fails the attempt as a plain shortage instead.
            return Collections.emptyList();
        }
        SlotRequestRound firstRound = requestSlots(requestIndexes);
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture =
                new ArrayList<>(firstRound.futures);
        if (firstRound.unsentIndexes.isEmpty()) {
            return allRequestFuture;
        }
        refreshWorkerProfilesFromLiveMembers();
        if (Thread.currentThread().isInterrupted()) {
            // The refresh itself was interrupted mid-sweep (a worker sync after the first one
            // threw): stop retries for this attempt instead of reserving and sending more slot
            // requests for the epoch that asked to stop. What was already sent is released by
            // the caller's abandoned-grant path.
            return allRequestFuture;
        }
        SlotRequestRound refreshedRound = requestSlots(firstRound.unsentIndexes);
        allRequestFuture.addAll(refreshedRound.futures);
        return allRequestFuture;
    }

    private SlotRequestRound requestSlots(List<Integer> requestIndexes) {
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture = new ArrayList<>();
        List<Integer> unsentIndexes = new ArrayList<>();

        for (int index : requestIndexes) {
            ResourceProfile r = resourceProfile.get(index);
            WorkerSelection selection = selectWorker(r);
            if (selection.workerProfile.isPresent()) {
                // request slot to member
                CompletableFuture<SlotAndWorkerProfile> internalCompletableFuture =
                        singleResourceRequestToMember(
                                index, r, selection.workerProfile.get(), selection.reservation);
                allRequestFuture.add(internalCompletableFuture);
            } else {
                // Leave the original index unassigned so a live-profile refresh, retry, or
                // dynamic-worker provisioning can handle it after in-flight slot requests finish.
                LOGGER.fine("pre check worker resource failed, can't apply resource request: " + r);
                unsentIndexes.add(index);
            }
        }
        return new SlotRequestRound(allRequestFuture, unsentIndexes);
    }

    /**
     * Replaces cached worker profiles with live ones from {@link
     * AbstractResourceManager#syncLiveWorkerProfile(Address, long)}. Runs outside {@link
     * AbstractResourceManager#fixedSlotReservationLock()}. Only the first caller in a refresh round
     * performs the sweep; other handlers and retries in that round skip it.
     *
     * <p>The whole sweep is bounded by {@link
     * AbstractResourceManager#LIVE_PROFILE_SYNC_BUDGET_NANOS}: each worker gets at most the
     * remaining budget, and the sweep stops once the budget is spent. The sweep runs before the
     * aggregate future is returned, so it must stay inside the caller's grant deadline — a slow
     * worker may skip the refresh (the attempt then fails against the cached view and the pipeline
     * stays registered for the next round) but must not stall the caller.
     */
    private void refreshWorkerProfilesFromLiveMembers() {
        if (!refreshRound.tryStartRefresh() || Thread.currentThread().isInterrupted()) {
            return;
        }
        long sweepDeadline =
                System.nanoTime() + AbstractResourceManager.LIVE_PROFILE_SYNC_BUDGET_NANOS;
        for (Address address : new ArrayList<>(registerWorker.keySet())) {
            if (Thread.currentThread().isInterrupted()) {
                // An epoch reset interrupts the caller to stop its allocations; the sweep must
                // stop too instead of syncing the remaining workers' profiles for grants the
                // caller will abandon right after.
                LOGGER.fine("live worker profile refresh interrupted; the sweep stops here");
                break;
            }
            long remainingNanos = sweepDeadline - System.nanoTime();
            if (remainingNanos <= 0) {
                LOGGER.fine(
                        "live worker profile refresh budget exhausted; the remaining cached"
                                + " profiles stay stale for this round");
                break;
            }
            WorkerProfile fresh = resourceManager.syncLiveWorkerProfile(address, remainingNanos);
            if (fresh != null) {
                registerWorker.put(address, fresh);
            }
        }
    }

    /**
     * Selects a worker and, for a fixed slot, reserves that slot for the in-flight request.
     *
     * <p>Handlers for one job run concurrently against the last heartbeat snapshot. Reserving the
     * slot here keeps a second handler from counting the same unassigned slot and later failing
     * with {@link NoEnoughResourceException} when the worker rejects the extra request. Dynamic
     * slots are not reserved; the worker mints a new slot when unassigned resource remains.
     */
    private WorkerSelection selectWorker(ResourceProfile resourceProfile) {
        synchronized (resourceManager.fixedSlotReservationLock()) {
            Optional<WorkerProfile> workerProfile = preCheckWorkerResource(resourceProfile);
            if (!workerProfile.isPresent() || workerProfile.get().isDynamicSlot()) {
                return new WorkerSelection(workerProfile, null);
            }
            FixedSlotReservations.FixedSlotReservation reservation =
                    resourceManager.reserveFixedSlot(workerProfile.get(), resourceProfile);
            if (reservation == null) {
                return new WorkerSelection(Optional.empty(), null);
            }
            return new WorkerSelection(workerProfile, reservation);
        }
    }

    private void completeRequestWithException(Throwable e) {
        if (!completionStarted.compareAndSet(false, true)) {
            return;
        }
        releaseAllResourceInternal()
                .whenComplete(
                        (ignored, releaseError) -> {
                            if (releaseError != null) {
                                e.addSuppressed(releaseError);
                            }
                            completableFuture.completeExceptionally(e);
                        });
    }

    private void addSlotToCacheMap(int index, SlotProfile slotProfile) {
        // null value means the slot request failed, no suitable slot found
        if (null != slotProfile) {
            resultSlotProfiles.put(index, slotProfile);
            if (resultSlotProfiles.size() == resourceProfile.size()
                    && completionStarted.compareAndSet(false, true)) {
                List<SlotProfile> value = new ArrayList<>();
                for (int i = 0; i < resultSlotProfiles.size(); i++) {
                    value.add(resultSlotProfiles.get(i));
                }
                completableFuture.complete(value);
            }
        } else {
            LOGGER.fine("no suitable slot found for resource: " + resourceProfile.get(index));
        }
    }

    private CompletableFuture<SlotAndWorkerProfile> singleResourceRequestToMember(
            int i,
            ResourceProfile r,
            WorkerProfile workerProfile,
            FixedSlotReservations.FixedSlotReservation reservation) {
        long invocationStartNanos = System.nanoTime();
        AtomicBoolean reservationReleased = new AtomicBoolean(false);
        Runnable releaseReservation =
                () -> {
                    if (reservationReleased.compareAndSet(false, true)) {
                        resourceManager.releaseFixedSlotReservation(reservation);
                    }
                };
        final CompletableFuture<SlotAndWorkerProfile> future;
        try {
            future =
                    resourceManager.sendToMember(
                            new RequestSlotOperation(jobId, r), workerProfile.getAddress());
        } catch (Throwable sendError) {
            releaseReservation.run();
            rethrow(sendError);
            throw new IllegalStateException(sendError);
        }
        try {
            return future.whenComplete(
                    withTryCatch(
                            LOGGER,
                            (slotAndWorkerProfile, error) -> {
                                long elapsedMillis = elapsedMillisSince(invocationStartNanos);
                                try {
                                    if (error != null) {
                                        resourceManager.recordRequestSlotOperationFailure(
                                                elapsedMillis);
                                        throw new RuntimeException(error);
                                    } else {
                                        if (slotAndWorkerProfile.getSlotProfile() == null) {
                                            resourceManager.recordRequestSlotOperationNoSlot(
                                                    elapsedMillis);
                                        } else {
                                            resourceManager.recordRequestSlotOperationSuccess(
                                                    elapsedMillis);
                                        }
                                        // Apply the worker snapshot before dropping the lease so a
                                        // concurrent handler observes the assignment first.
                                        resourceManager.heartbeat(
                                                slotAndWorkerProfile.getWorkerProfile());
                                    }
                                } finally {
                                    releaseReservation.run();
                                }
                                if (error == null) {
                                    addSlotToCacheMap(i, slotAndWorkerProfile.getSlotProfile());
                                }
                            }));
        } catch (Throwable callbackError) {
            releaseReservation.run();
            rethrow(callbackError);
            throw new IllegalStateException(callbackError);
        }
    }

    private static void rethrow(Throwable error) {
        if (error instanceof RuntimeException) {
            throw (RuntimeException) error;
        }
        if (error instanceof Error) {
            throw (Error) error;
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
        List<WorkerProfile> workerProfiles =
                Arrays.asList(registerWorker.values().toArray(new WorkerProfile[0]));

        List<WorkerProfile> availableWorkers =
                workerProfiles.stream()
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
                            .filter(worker -> worker.getUnassignedResource().enoughThan(r))
                            .findAny();
        }

        return workerProfile;
    }

    /**
     * When the {@link DeployType} supports dynamic workers and the resources of the current worker
     * cannot meet the requirements of resource application, we can dynamically request the
     * third-party resource management to create a new worker, and then complete the resource
     * application
     */
    private void applyByDynamicWorker(Map<String, String> tags) {
        List<ResourceProfile> needApplyResource = new ArrayList<>();
        List<Integer> needApplyIndex = new ArrayList<>();
        for (int i = 0; i < resourceProfile.size(); i++) {
            if (!resultSlotProfiles.containsKey(i)) {
                needApplyResource.add(resourceProfile.get(i));
                needApplyIndex.add(i);
            }
        }
        resourceManager.findNewWorker(needApplyResource, tags);
        resourceManager
                .applyResources(jobId, needApplyResource, tags)
                .whenComplete(
                        withTryCatch(
                                LOGGER,
                                (s, e) -> {
                                    if (e != null) {
                                        completeRequestWithException(e);
                                        return;
                                    }
                                    for (int i = 0; i < s.size(); i++) {
                                        addSlotToCacheMap(needApplyIndex.get(i), s.get(i));
                                    }
                                }));
    }

    private CompletableFuture<Void> releaseAllResourceInternal() {
        int appliedCount = resultSlotProfiles.size();
        int requiredCount = resourceProfile.size();

        String slotIds =
                resultSlotProfiles.values().stream()
                        .filter(Objects::nonNull)
                        .map(
                                slot ->
                                        String.format(
                                                "Slot-%d@%s", slot.getSlotID(), slot.getWorker()))
                        .collect(Collectors.joining(", "));

        logAttemptFailure(
                String.format(
                        "Apply resource not success for job: %d, required: %d slots, applied: %d slots, "
                                + "releasing slots: [%s], remaining: %d slots not assigned",
                        jobId, requiredCount, appliedCount, slotIds, requiredCount - appliedCount));

        List<SlotProfile> acquiredSlots =
                resultSlotProfiles.values().stream()
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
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
                                                profile, Constant.OPERATION_RETRY_TIME))
                        .collect(Collectors.toList());
        return getAllOfFuture(releaseFutures);
    }

    private CompletableFuture<Void> releaseResourceWithRetry(
            SlotProfile slotProfile, int remainingAttempts) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> releaseFuture;
        try {
            releaseFuture = resourceManager.releaseResource(jobId, slotProfile);
        } catch (Exception e) {
            releaseFuture = new CompletableFuture<>();
            releaseFuture.completeExceptionally(e);
        }
        releaseFuture.whenComplete(
                (ignored, error) -> {
                    if (error == null) {
                        result.complete(null);
                    } else if (remainingAttempts > 1) {
                        LOGGER.warning(
                                String.format(
                                        "Release slot %d for job %d failed, retrying (%d attempts left)",
                                        slotProfile.getSlotID(), jobId, remainingAttempts - 1),
                                error);
                        releaseResourceWithRetry(slotProfile, remainingAttempts - 1)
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

    private NoEnoughResourceException toExternalException(Throwable error) {
        return toExternalException(buildFailureMessage(), error);
    }

    private NoEnoughResourceException toExternalException(String message, Throwable error) {
        Throwable root = unwrapCompletionException(error);
        if (root instanceof NoEnoughResourceException) {
            return (NoEnoughResourceException) root;
        }
        return new NoEnoughResourceException(message, root);
    }

    private String buildFailureMessage() {
        int failedIndex = findNullIndexInResultSlotProfiles();
        String failedResource =
                failedIndex >= 0 && failedIndex < resourceProfile.size()
                        ? String.valueOf(resourceProfile.get(failedIndex))
                        : "unknown";
        return String.format(
                "Apply resource not success for job: %d, required: %d slots, obtained: %d slots, "
                        + "first unassigned resource at index %d: %s",
                jobId,
                resourceProfile.size(),
                resultSlotProfiles.size(),
                failedIndex,
                failedResource);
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

    private <T> CompletableFuture<T> getAllOfFuture(List<CompletableFuture<T>> allRequestFuture) {
        return (CompletableFuture<T>)
                CompletableFuture.allOf(allRequestFuture.toArray(new CompletableFuture[0]));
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
