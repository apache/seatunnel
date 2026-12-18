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
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Handle each slot request from resource manager */
public class ResourceRequestHandler {

    private static final ILogger LOGGER = Logger.getLogger(ResourceRequestHandler.class);
    private final CompletableFuture<List<SlotProfile>> completableFuture;
    // Keep every acknowledged slot until the whole round succeeds or rollback finishes.
    private final ConcurrentMap<Integer, SlotProfile> resultSlotProfiles;
    private final Supplier<ConcurrentMap<Address, WorkerProfile>> workerSupplier;

    private static final int MAX_RETRY_TIMES = 3;
    private static final long INITIAL_RETRY_BACKOFF_MILLIS = 50L;
    private static final long MAX_RETRY_BACKOFF_MILLIS = 1000L;

    private final long jobId;

    private final List<ResourceProfile> resourceProfile;

    private final AbstractResourceManager resourceManager;

    private final AllocateStrategy allocateStrategy;

    private final SlotAllocationStrategy slotAllocationStrategy;

    private final int maxRetryTimes;

    private final long initialRetryBackoffMillis;

    private final long maxRetryBackoffMillis;

    private final AtomicBoolean requestStarted = new AtomicBoolean();

    private final AtomicBoolean completionStarted = new AtomicBoolean(false);

    public ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<Address, WorkerProfile> registerWorker,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy) {
        this(jobId, resourceProfile, () -> registerWorker, resourceManager, slotAllocationStrategy);
    }

    ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Supplier<ConcurrentMap<Address, WorkerProfile>> workerSupplier,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy) {
        this(
                jobId,
                resourceProfile,
                workerSupplier,
                resourceManager,
                slotAllocationStrategy,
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
                () -> registerWorker,
                resourceManager,
                slotAllocationStrategy,
                maxRetryTimes,
                initialRetryBackoffMillis,
                maxRetryBackoffMillis);
    }

    private ResourceRequestHandler(
            long jobId,
            List<ResourceProfile> resourceProfile,
            Supplier<ConcurrentMap<Address, WorkerProfile>> workerSupplier,
            AbstractResourceManager resourceManager,
            SlotAllocationStrategy slotAllocationStrategy,
            int maxRetryTimes,
            long initialRetryBackoffMillis,
            long maxRetryBackoffMillis) {
        this.completableFuture = new CompletableFuture<>();
        this.resultSlotProfiles = new ConcurrentHashMap<>();
        this.jobId = jobId;
        this.resourceProfile = Collections.unmodifiableList(new ArrayList<>(resourceProfile));
        this.workerSupplier = workerSupplier;
        this.resourceManager = resourceManager;
        this.allocateStrategy =
                resourceManager.getEngineConfig().getSlotServiceConfig().getAllocateStrategy();
        this.slotAllocationStrategy = slotAllocationStrategy;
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
            getAllOfFuture(requestSlots(requestIndexes))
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
            releaseAllResourceInternal(Collections.emptyList())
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
        CompletableFuture.runAsync(
                () -> {
                    try {
                        checkRunning();
                        applyByDynamicWorker(missing, tags);
                    } catch (Throwable t) {
                        completeRequestWithException(toExternalException(t));
                    }
                });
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

    private List<CompletableFuture<SlotAndWorkerProfile>> requestSlots(
            List<Integer> requestIndexes) {
        List<CompletableFuture<SlotAndWorkerProfile>> allRequestFuture = new ArrayList<>();

        ConcurrentMap<Address, WorkerProfile> workers = workerSupplier.get();
        for (int index : requestIndexes) {
            try {
                ResourceProfile resource = resourceProfile.get(index);
                Optional<WorkerProfile> worker = preCheckWorkerResource(resource, workers);
                if (worker.isPresent()) {
                    allRequestFuture.add(
                            singleResourceRequestToMember(index, resource, worker.get()));
                } else {
                    LOGGER.fine("No suitable worker for resource: " + resource);
                }
            } catch (Throwable error) {
                // Other RPCs in this round may still return slots that need to be released.
                CompletableFuture<SlotAndWorkerProfile> failed = new CompletableFuture<>();
                failed.completeExceptionally(error);
                allRequestFuture.add(failed);
            }
        }
        return allRequestFuture;
    }

    private void completeRequestWithException(Throwable error) {
        completeRequestWithException(error, Collections.emptyList());
    }

    private void completeRequestWithException(Throwable error, List<SlotProfile> extraSlots) {
        if (!completionStarted.compareAndSet(false, true)) {
            return;
        }
        try {
            releaseAllResourceInternal(extraSlots)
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
            int index, ResourceProfile r, WorkerProfile workerProfile) {
        checkRunning();
        long invocationStartNanos = System.nanoTime();
        CompletableFuture<SlotAndWorkerProfile> future;
        try {
            future =
                    resourceManager.sendToMember(
                            new RequestSlotOperation(jobId, r), workerProfile.getAddress());
        } catch (Throwable error) {
            future = new CompletableFuture<>();
            future.completeExceptionally(error);
        }
        return future.whenComplete(
                (slotAndWorkerProfile, error) -> {
                    long elapsedMillis = elapsedMillisSince(invocationStartNanos);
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
                        // Record ownership before metrics or heartbeat so rollback never loses an
                        // acknowledged allocation.
                        resultSlotProfiles.put(index, slot);
                        resourceManager.recordRequestSlotOperationSuccess(elapsedMillis);
                    } else {
                        resourceManager.recordRequestSlotOperationNoSlot(elapsedMillis);
                    }
                    resourceManager.heartbeat(slotAndWorkerProfile.getWorkerProfile());
                });
    }

    private long elapsedMillisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @VisibleForTesting
    public Optional<WorkerProfile> preCheckWorkerResource(ResourceProfile r) {
        return preCheckWorkerResource(r, workerSupplier.get());
    }

    private Optional<WorkerProfile> preCheckWorkerResource(
            ResourceProfile r, ConcurrentMap<Address, WorkerProfile> registerWorker) {
        List<WorkerProfile> workerProfiles =
                Arrays.asList(registerWorker.values().toArray(new WorkerProfile[0]));

        List<WorkerProfile> availableWorkers =
                workerProfiles.stream()
                        .filter(
                                worker ->
                                        Arrays.stream(worker.getUnassignedSlots())
                                                .anyMatch(
                                                        slot ->
                                                                slot.getResourceProfile()
                                                                        .enoughThan(r)))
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

    /** Requests only missing slots and validates the entire reply before publishing allocations. */
    private void applyByDynamicWorker(List<Integer> needApplyIndex, Map<String, String> tags) {
        List<ResourceProfile> resources =
                needApplyIndex.stream().map(resourceProfile::get).collect(Collectors.toList());
        resourceManager.findNewWorker(resources, tags);
        checkRunning();
        resourceManager
                .applyResources(jobId, resources, tags)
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

    private CompletableFuture<Void> releaseAllResourceInternal(List<SlotProfile> extraSlots) {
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

        LOGGER.warning(
                String.format(
                        "Apply resource not success for job: %d, required: %d slots, applied: %d slots, "
                                + "releasing slots: [%s], remaining: %d slots not assigned",
                        jobId,
                        requiredCount,
                        appliedCount,
                        slotIds,
                        Math.max(0, requiredCount - appliedCount)));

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

    private <T> CompletableFuture<Void> getAllOfFuture(List<CompletableFuture<T>> futures) {
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture<?>[0]));
    }
}
