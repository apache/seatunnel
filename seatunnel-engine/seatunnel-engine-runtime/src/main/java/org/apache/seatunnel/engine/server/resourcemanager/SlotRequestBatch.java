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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.WorkerSelection;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerResources;
import org.apache.seatunnel.engine.server.service.slot.SlotAllocationResult;

import lombok.extern.slf4j.Slf4j;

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
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

/** Handle each slot request from resource manager */
@Slf4j
public class SlotRequestBatch {

    private final CompletableFuture<List<SlotAllocation>> completableFuture;
    /*
     * Cache the slot already request successes, and not request success or not request finished will be null.
     * The key match with {@link resourceProfile} index. Meaning which value in resultSlotProfiles index is null, the
     * resourceProfile with same index in resourceProfile haven't requested successes yet.
     */
    private final ConcurrentMap<Integer, SlotAllocation> resultSlotProfiles;
    private final ConcurrentMap<?, ? extends WorkerResources> registerWorker;

    private static final int MAX_RETRY_TIMES = 3;

    private final long jobId;

    private final List<ResourceProfile> resourceProfile;

    private final WorkerResourceScheduler<?> resourceManager;

    private final AllocateStrategy allocateStrategy;

    private final WorkerSelection slotAllocationStrategy;

    private final AtomicBoolean completionStarted = new AtomicBoolean(false);

    public SlotRequestBatch(
            long jobId,
            List<ResourceProfile> resourceProfile,
            ConcurrentMap<?, ? extends WorkerResources> registerWorker,
            WorkerResourceScheduler<?> resourceManager,
            WorkerSelection slotAllocationStrategy) {
        this.completableFuture = new CompletableFuture<>();
        this.resultSlotProfiles = new ConcurrentHashMap<>();
        this.jobId = jobId;
        this.resourceProfile = resourceProfile;
        this.registerWorker = registerWorker;
        this.resourceManager = resourceManager;
        this.allocateStrategy =
                resourceManager.getEngineConfig().getSlotServiceConfig().getAllocateStrategy();
        this.slotAllocationStrategy = slotAllocationStrategy;
    }

    public CompletableFuture<List<SlotAllocation>> allocate(Map<String, String> tags) {
        List<Integer> requestIndexes = new ArrayList<>();
        for (int i = 0; i < resourceProfile.size(); i++) {
            requestIndexes.add(i);
        }
        requestSlotWithRetry(requestIndexes, MAX_RETRY_TIMES, tags);
        return completableFuture;
    }

    private CompletableFuture<SlotAllocationResult> requestSlotWithRetry(
            List<Integer> requestIndexes, int retryTimes, Map<String, String> tags) {
        if (retryTimes <= 0) {
            log.debug("can't apply resource request with retry times: " + MAX_RETRY_TIMES);
            return CompletableFuture.supplyAsync(
                    () -> {
                        throw new NoEnoughResourceException(
                                "can't apply resource request with retry times: "
                                        + MAX_RETRY_TIMES);
                    });
        }
        List<CompletableFuture<SlotAllocationResult>> allRequestFuture =
                requestSlots(requestIndexes);
        // all resource preCheck done, also had sent request to worker
        return getAllOfFuture(allRequestFuture)
                .whenComplete(
                        logCallbackFailure(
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
                                            } catch (Exception e) {
                                                log.warn(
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
                                                    log.warn(failureMessage);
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

    private List<CompletableFuture<SlotAllocationResult>> requestSlots(
            List<Integer> requestIndexes) {
        List<CompletableFuture<SlotAllocationResult>> allRequestFuture = new ArrayList<>();

        for (int index : requestIndexes) {
            ResourceProfile r = resourceProfile.get(index);
            Optional<WorkerResources> workerProfile = findAvailableWorker(r);
            if (workerProfile.isPresent()) {
                // request slot to member
                CompletableFuture<SlotAllocationResult> internalCompletableFuture =
                        singleResourceRequestToMember(index, r, workerProfile.get());
                allRequestFuture.add(internalCompletableFuture);
            } else {
                // Leave the original index unassigned so retry or dynamic-worker provisioning can
                // handle it after all in-flight slot requests finish.
                log.debug("pre check worker resource failed, can't apply resource request: " + r);
            }
        }
        return allRequestFuture;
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

    private void addSlotToCacheMap(int index, SlotAllocation slotProfile) {
        // null value means the slot request failed, no suitable slot found
        if (null != slotProfile) {
            resultSlotProfiles.put(index, slotProfile);
            if (resultSlotProfiles.size() == resourceProfile.size()
                    && completionStarted.compareAndSet(false, true)) {
                List<SlotAllocation> value = new ArrayList<>();
                for (int i = 0; i < resultSlotProfiles.size(); i++) {
                    value.add(resultSlotProfiles.get(i));
                }
                completableFuture.complete(value);
            }
        } else {
            log.debug("no suitable slot found for resource: " + resourceProfile.get(index));
        }
    }

    private CompletableFuture<SlotAllocationResult> singleResourceRequestToMember(
            int i, ResourceProfile r, WorkerResources workerProfile) {
        long invocationStartNanos = System.nanoTime();
        CompletableFuture<SlotAllocationResult> future =
                resourceManager.gateway.requestSlot(jobId, r, workerProfile);
        return future.whenComplete(
                logCallbackFailure(
                        (slotAndWorkerProfile, error) -> {
                            long elapsedMillis = elapsedMillisSince(invocationStartNanos);
                            if (error != null) {
                                resourceManager.recordRequestSlotOperationFailure(elapsedMillis);
                                throw new RuntimeException(error);
                            } else {
                                if (slotAndWorkerProfile.getSlotProfile() == null) {
                                    resourceManager.recordRequestSlotOperationNoSlot(elapsedMillis);
                                } else {
                                    resourceManager.recordRequestSlotOperationSuccess(
                                            elapsedMillis);
                                }
                                resourceManager.registerWorker(
                                        slotAndWorkerProfile.getWorkerProfile());
                                addSlotToCacheMap(i, slotAndWorkerProfile.getSlotProfile());
                            }
                        }));
    }

    private static <T> BiConsumer<T, Throwable> logCallbackFailure(
            BiConsumer<T, Throwable> callback) {
        return (value, error) -> {
            try {
                callback.accept(value, error);
            } catch (Throwable failure) {
                log.error("Exception during slot request callback", failure);
            }
        };
    }

    private long elapsedMillisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @VisibleForTesting
    protected Optional<WorkerResources> findAvailableWorker(ResourceProfile r) {
        List<WorkerResources> workerProfiles =
                Arrays.asList(registerWorker.values().toArray(new WorkerResources[0]));

        List<WorkerResources> availableWorkers =
                workerProfiles.stream()
                        .filter(
                                worker ->
                                        Arrays.stream(worker.getUnassignedSlots())
                                                .anyMatch(
                                                        slot ->
                                                                slot.getResourceProfile()
                                                                        .enoughThan(r)))
                        .collect(Collectors.toList());

        Optional<WorkerResources> workerProfile = slotAllocationStrategy.choose(availableWorkers);

        if (!workerProfile.isPresent()) {
            // Check if there are still unassigned resources
            if (allocateStrategy == AllocateStrategy.RANDOM) {
                Collections.shuffle(workerProfiles);
            }
            workerProfile =
                    workerProfiles.stream()
                            .filter(WorkerResources::isDynamicSlot)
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
        CompletableFuture<List<SlotAllocation>> request;
        try {
            resourceManager.findNewWorker(needApplyResource, tags);
            request = resourceManager.requestSlots(jobId, needApplyResource, tags);
        } catch (Exception failure) {
            completeRequestWithException(failure);
            return;
        }
        request.whenComplete(
                logCallbackFailure(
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
                                                "Slot-%d@%s",
                                                slot.getSlotID(), slot.workerEndpoint()))
                        .collect(Collectors.joining(", "));

        log.warn(
                String.format(
                        "Apply resource not success for job: %d, required: %d slots, applied: %d slots, "
                                + "releasing slots: [%s], remaining: %d slots not assigned",
                        jobId, requiredCount, appliedCount, slotIds, requiredCount - appliedCount));

        List<SlotAllocation> acquiredSlots =
                resultSlotProfiles.values().stream()
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
        acquiredSlots.forEach(
                profile ->
                        log.debug(
                                String.format(
                                        "Releasing slot %d for job %d from worker %s",
                                        profile.getSlotID(), jobId, profile.workerEndpoint())));
        List<CompletableFuture<Void>> releaseFutures =
                acquiredSlots.stream()
                        .map(
                                profile ->
                                        releaseResourceWithRetry(
                                                profile, EngineConfig.OPERATION_RETRY_TIME))
                        .collect(Collectors.toList());
        return getAllOfFuture(releaseFutures);
    }

    private CompletableFuture<Void> releaseResourceWithRetry(
            SlotAllocation slotProfile, int remainingAttempts) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> releaseFuture;
        try {
            releaseFuture = resourceManager.releaseSlot(jobId, slotProfile);
        } catch (Exception e) {
            releaseFuture = new CompletableFuture<>();
            releaseFuture.completeExceptionally(e);
        }
        releaseFuture.whenComplete(
                (ignored, error) -> {
                    if (error == null) {
                        result.complete(null);
                    } else if (remainingAttempts > 1) {
                        log.warn(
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
}
