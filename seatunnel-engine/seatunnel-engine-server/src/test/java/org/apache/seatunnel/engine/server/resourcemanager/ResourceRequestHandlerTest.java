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

import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ResourceRequestHandlerTest {

    @Test
    void partialAllocationFailureWaitsForRollbackBeforeCompletingRequest() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile successfulSlot = slot(workerAddress, 1);
        CompletableFuture<Void> releaseFuture = new CompletableFuture<>();
        TestResourceManager resourceManager =
                new TestResourceManager(successfulSlot, releaseFuture, 0);

        CompletableFuture<List<SlotProfile>> request =
                requestTwoSlots(workerAddress, resourceManager);

        assertFalse(request.isDone(), "request must wait until the acquired slot is released");
        assertEquals(Collections.singletonList(successfulSlot), resourceManager.releasedSlots);

        releaseFuture.complete(null);

        assertThrows(CompletionException.class, request::join);
        assertEquals(1, resourceManager.releaseAttempts.get());
    }

    @Test
    void partialAllocationFailureRetriesRollback() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        TestResourceManager resourceManager =
                new TestResourceManager(
                        slot(workerAddress, 1), CompletableFuture.completedFuture(null), 1);

        CompletableFuture<List<SlotProfile>> request =
                requestTwoSlots(workerAddress, resourceManager);

        assertThrows(CompletionException.class, request::join);
        assertEquals(2, resourceManager.releaseAttempts.get());
    }

    @Test
    void rollbackFailureIsAttachedAfterRetriesAreExhausted() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        TestResourceManager resourceManager =
                new TestResourceManager(
                        slot(workerAddress, 1),
                        CompletableFuture.completedFuture(null),
                        Constant.OPERATION_RETRY_TIME);

        CompletionException exception =
                assertThrows(
                        CompletionException.class,
                        () -> requestTwoSlots(workerAddress, resourceManager).join());

        assertEquals(Constant.OPERATION_RETRY_TIME, resourceManager.releaseAttempts.get());
        assertTrue(hasSuppressedFailure(exception));
    }

    @Test
    void synchronousRollbackFailureIsRetried() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SynchronousReleaseResourceManager resourceManager =
                new SynchronousReleaseResourceManager(slot(workerAddress, 1));

        CompletableFuture<List<SlotProfile>> request =
                requestTwoSlots(workerAddress, resourceManager);

        assertThrows(CompletionException.class, request::join);
        assertEquals(2, resourceManager.synchronousReleaseAttempts.get());
    }

    @Test
    void rollbackRetriesOnlyTheSlotWhoseReleaseFailed() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile first = slot(workerAddress, 1);
        SlotProfile second = slot(workerAddress, 2);
        SelectiveReleaseResourceManager resourceManager =
                new SelectiveReleaseResourceManager(first, second);

        CompletableFuture<List<SlotProfile>> request =
                new ResourceRequestHandler(
                                103L,
                                Arrays.asList(
                                        new ResourceProfile(),
                                        new ResourceProfile(),
                                        new ResourceProfile()),
                                workers(workerAddress, first, second, slot(workerAddress, 3)),
                                resourceManager,
                                new RandomStrategy())
                        .request(Collections.emptyMap());

        assertThrows(CompletionException.class, request::join);
        assertEquals(1, resourceManager.releaseAttempts.get(1).get());
        assertEquals(2, resourceManager.releaseAttempts.get(2).get());
    }

    @Test
    void retryPreservesOriginalRequestIndexes() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        List<SlotProfile> slots =
                Arrays.asList(
                        slot(workerAddress, 1), slot(workerAddress, 2), slot(workerAddress, 3));
        IndexedRetryResourceManager resourceManager = new IndexedRetryResourceManager(slots);
        try {
            List<SlotProfile> result =
                    new ResourceRequestHandler(
                                    101L,
                                    Arrays.asList(
                                            new ResourceProfile(),
                                            new ResourceProfile(),
                                            new ResourceProfile()),
                                    workers(workerAddress, slots.toArray(new SlotProfile[0])),
                                    resourceManager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap())
                            .join();

            assertEquals(slots, result);
            assertEquals(4, resourceManager.requestCount.get());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void dynamicWorkerReceivesEveryMissingResourceIndex() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        ResourceProfile available = resource(1, 1);
        ResourceProfile missing = resource(2, 2);
        SlotProfile initiallyAllocated = new SlotProfile(workerAddress, 1, available, "initial");
        SlotProfile dynamicallyAllocated = new SlotProfile(workerAddress, 2, missing, "dynamic");
        DynamicResourceManager resourceManager =
                new DynamicResourceManager(initiallyAllocated, dynamicallyAllocated);
        try {
            WorkerProfile worker =
                    new WorkerProfile(
                            workerAddress,
                            missing,
                            available,
                            true,
                            new SlotProfile[0],
                            new SlotProfile[] {initiallyAllocated},
                            Collections.emptyMap());
            ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
            workers.put(workerAddress, worker);

            List<SlotProfile> result =
                    new ResourceRequestHandler(
                                    102L,
                                    Arrays.asList(available, missing),
                                    workers,
                                    resourceManager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap())
                            .join();

            assertEquals(Arrays.asList(initiallyAllocated, dynamicallyAllocated), result);
            assertEquals(1, resourceManager.requestedDynamicResources.size());
            assertSame(missing, resourceManager.requestedDynamicResources.get(0));
        } finally {
            resourceManager.close();
        }
    }

    private static CompletableFuture<List<SlotProfile>> requestTwoSlots(
            Address workerAddress, AbstractResourceManager resourceManager) {
        return new ResourceRequestHandler(
                        100L,
                        Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                        workers(workerAddress),
                        resourceManager,
                        new RandomStrategy())
                .request(Collections.emptyMap());
    }

    private static boolean hasSuppressedFailure(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current.getSuppressed().length > 0) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    @Test
    void anEmptyRequestCompletesInsteadOfHangingForever() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        IndexedRetryResourceManager resourceManager =
                new IndexedRetryResourceManager(Collections.emptyList());

        CompletableFuture<List<SlotProfile>> request =
                new ResourceRequestHandler(
                                104L,
                                Collections.emptyList(),
                                workers(workerAddress),
                                resourceManager,
                                new RandomStrategy())
                        .request(Collections.emptyMap());

        assertTrue(request.isDone(), "an empty request must not be left pending");
        assertEquals(Collections.emptyList(), request.join());
        assertEquals(
                0,
                resourceManager.requestCount.get(),
                "an empty request must not reach any worker");
    }

    @Test
    void retryDoesNotBlockCompletionThreadWhileRetryRpcIsHeld() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile expectedSlot = slot(workerAddress, 1);
        ExecutorService completionExecutor =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread thread = new Thread(r, "test-slot-completion-thread");
                            thread.setDaemon(true);
                            return thread;
                        });
        HeldRetryResourceManager resourceManager = new HeldRetryResourceManager();
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    105L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(workerAddress, expectedSlot),
                                    resourceManager,
                                    new RandomStrategy(),
                                    3,
                                    10L,
                                    50L)
                            .request(Collections.emptyMap());

            WorkerProfile worker =
                    workerProfile(workerAddress, Collections.singletonList(expectedSlot), null);
            AtomicReference<Thread> completionThread = new AtomicReference<>();
            CompletableFuture<Void> firstCompletion =
                    CompletableFuture.runAsync(
                            () -> {
                                completionThread.set(Thread.currentThread());
                                resourceManager.firstAttemptFuture.complete(
                                        new SlotAndWorkerProfile(worker, null));
                            },
                            completionExecutor);
            firstCompletion.get(5, TimeUnit.SECONDS);
            assertTrue(resourceManager.retryRpcIssued.await(5, TimeUnit.SECONDS));
            assertSame(completionThread.get(), resourceManager.schedulingThread.get());
            assertNotSame(completionThread.get(), resourceManager.retryRpcThread.get());
            assertFalse(request.isDone(), "request should still wait for held retry RPC");

            CompletableFuture<String> unrelated = new CompletableFuture<>();
            CompletableFuture<String> callback =
                    unrelated.whenComplete(
                            (value, error) ->
                                    assertSame(completionThread.get(), Thread.currentThread()));
            completionExecutor.execute(() -> unrelated.complete("done"));
            assertEquals("done", callback.get(5, TimeUnit.SECONDS));
            assertFalse(request.isDone(), "retry RPC is still held");

            WorkerProfile updatedWorker =
                    workerProfile(
                            workerAddress, Collections.singletonList(expectedSlot), expectedSlot);
            resourceManager.secondAttemptFuture.complete(
                    new SlotAndWorkerProfile(updatedWorker, expectedSlot));

            assertEquals(Collections.singletonList(expectedSlot), request.get(5, TimeUnit.SECONDS));
            assertEquals(2, resourceManager.requestCount.get());
        } finally {
            resourceManager.firstAttemptFuture.cancel(false);
            resourceManager.secondAttemptFuture.cancel(false);
            resourceManager.close();
            completionExecutor.shutdownNow();
            assertTrue(completionExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void closingResourceManagerWhileRetryIsPendingCompletesRequestAndRollsBack() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile firstSlot = slot(workerAddress, 1);
        SlotProfile secondSlot = slot(workerAddress, 2);
        PendingRetryResourceManager resourceManager =
                new PendingRetryResourceManager(firstSlot, secondSlot);
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    106L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(workerAddress, firstSlot, secondSlot),
                                    resourceManager,
                                    new RandomStrategy(),
                                    3,
                                    30_000L,
                                    30_000L)
                            .request(Collections.emptyMap());

            assertTrue(resourceManager.scheduled.await(5, TimeUnit.SECONDS));
            assertEquals(
                    1,
                    resourceManager.getPendingSlotRequestRetryCount(),
                    "retry should be pending before resource manager closes");
            assertFalse(request.isDone());
            assertTrue(resourceManager.releasedSlots.isEmpty());

            resourceManager.close();

            ExecutionException exception =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
            assertInstanceOf(IllegalStateException.class, exception.getCause().getCause());
            assertEquals(Collections.singletonList(firstSlot), resourceManager.releasedSlots);
            assertEquals(0, resourceManager.getPendingSlotRequestRetryCount());
            assertEquals(2, resourceManager.requestCount.get());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void ambiguousRpcFailureIsNotRetriedAndRollsBackAcquiredSlots() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile firstSlot = slot(workerAddress, 1);
        SlotProfile secondSlot = slot(workerAddress, 2);
        RpcFailureResourceManager resourceManager = new RpcFailureResourceManager(firstSlot);
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    107L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(workerAddress, firstSlot, secondSlot),
                                    resourceManager,
                                    new RandomStrategy(),
                                    3,
                                    10L,
                                    50L)
                            .request(Collections.emptyMap());

            ExecutionException exception =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
            assertInstanceOf(RuntimeException.class, exception.getCause().getCause());
            assertEquals("ambiguous rpc timeout", exception.getCause().getCause().getMessage());
            assertEquals(
                    2,
                    resourceManager.requestCount.get(),
                    "ambiguous RPC failures must not trigger automatic retries");
            assertEquals(Collections.singletonList(firstSlot), resourceManager.releasedSlots);
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void synchronousRpcExceptionWaitsForInFlightRpcAndRollsBack() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile firstSlot = slot(workerAddress, 1);
        SlotProfile secondSlot = slot(workerAddress, 2);
        SynchronousSendFailureResourceManager resourceManager =
                new SynchronousSendFailureResourceManager();
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    109L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(workerAddress, firstSlot, secondSlot),
                                    resourceManager,
                                    new RandomStrategy(),
                                    3,
                                    10L,
                                    50L)
                            .request(Collections.emptyMap());

            assertFalse(
                    request.isDone(),
                    "request must wait for in-flight RPC before failing and rolling back");
            assertTrue(resourceManager.releasedSlots.isEmpty());

            WorkerProfile worker =
                    workerProfile(workerAddress, Arrays.asList(firstSlot, secondSlot), firstSlot);
            resourceManager.firstSlotFuture.complete(new SlotAndWorkerProfile(worker, firstSlot));

            ExecutionException exception =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
            assertInstanceOf(IllegalStateException.class, exception.getCause().getCause());
            assertEquals("sync send error", exception.getCause().getCause().getMessage());
            assertEquals(Collections.singletonList(firstSlot), resourceManager.releasedSlots);
            assertEquals(2, resourceManager.requestCount.get());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void retryAppliesBoundedExponentialBackoffAndRespectsMaxAttempts() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile expectedSlot = slot(workerAddress, 1);
        BackoffTrackingResourceManager resourceManager =
                new BackoffTrackingResourceManager(expectedSlot);
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    108L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(workerAddress, expectedSlot),
                                    resourceManager,
                                    new RandomStrategy(),
                                    3,
                                    50L,
                                    120L)
                            .request(Collections.emptyMap());

            ExecutionException exception =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
            assertEquals(
                    "can't apply resource request with retry times: 3",
                    exception.getCause().getMessage());
            assertEquals(3, resourceManager.requestCount.get());
            assertEquals(2, resourceManager.scheduledBackoffsMillis.size());
            long firstBackoff = resourceManager.scheduledBackoffsMillis.get(0);
            long secondBackoff = resourceManager.scheduledBackoffsMillis.get(1);
            assertTrue(
                    firstBackoff >= 50L && firstBackoff <= 61L,
                    "first backoff should be in [50, 61]ms, actual: " + firstBackoff);
            assertTrue(
                    secondBackoff >= 100L && secondBackoff <= 120L,
                    "second backoff should be in [100, 120]ms (capped), actual: " + secondBackoff);
            long elapsedMillis =
                    TimeUnit.NANOSECONDS.toMillis(
                            resourceManager.attemptNanos.get(2)
                                    - resourceManager.attemptNanos.get(0));
            assertTrue(
                    elapsedMillis >= 130L,
                    "expected combined backoff delay across retries, actual elapsed: "
                            + elapsedMillis
                            + "ms");
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void heartbeatFailureAfterSuccessfulAllocationRollsBackWithoutRetry() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        IllegalStateException failure = new IllegalStateException("heartbeat failed");
        HeldRetryResourceManager manager =
                new HeldRetryResourceManager() {
                    @Override
                    public void heartbeat(WorkerProfile worker) {
                        if (worker.getAssignedSlots()[0] == first) {
                            throw failure;
                        }
                    }
                };
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            WorkerProfile worker = workerProfile(address, Arrays.asList(first, second), first);
            manager.firstAttemptFuture.complete(new SlotAndWorkerProfile(worker, first));
            assertFalse(request.isDone());
            assertTrue(manager.releasedSlots.isEmpty());

            WorkerProfile updated = workerProfile(address, Arrays.asList(first, second), second);
            manager.secondAttemptFuture.complete(new SlotAndWorkerProfile(updated, second));
            assertSame(failure, requestFailure(request).getCause());
            assertEquals(2, manager.requestCount.get());
            assertEquals(2, manager.releasedSlots.size());
            assertTrue(manager.releasedSlots.containsAll(Arrays.asList(first, second)));
            assertEquals(2, manager.getRequestSlotOperationStats().getSuccessCount());
            assertEquals(0, manager.getRequestSlotOperationStats().getFailureCount());
        } finally {
            manager.close();
        }
    }

    @Test
    void nullResponseIsAnOperationFailureAndCannotTriggerRetry() throws Exception {
        Address address = new Address("localhost", 5801);
        HeldRetryResourceManager manager = new HeldRetryResourceManager();
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    110L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address),
                                    manager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap());
            manager.firstAttemptFuture.complete(null);
            assertInstanceOf(IllegalStateException.class, requestFailure(request).getCause());
            assertEquals(1, manager.requestCount.get());
            assertEquals(1, manager.getRequestSlotOperationStats().getFailureCount());
            assertEquals(0, manager.getRequestSlotOperationStats().getNoSlotCount());
        } finally {
            manager.close();
        }
    }

    @Test
    void unexpectedRetryTaskFailureCompletesRequestExceptionally() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        AssertionError failure = new AssertionError("retry task failed");
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, slot(address, 2)) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delay, Runnable retry, Consumer<Throwable> onClosed) {
                        super.scheduleSlotRequestRetry(
                                0L,
                                () -> {
                                    throw failure;
                                },
                                onClosed);
                    }
                };
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            ExecutionException error =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertSame(failure, error.getCause());
            assertEquals(Collections.singletonList(first), manager.releasedSlots);
            assertEquals(0, manager.getPendingSlotRequestRetryCount());
        } finally {
            manager.close();
        }
    }

    @Test
    void schedulingFailureInRoundCallbackRollsBack() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        IllegalStateException failure = new IllegalStateException("cannot schedule");
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, slot(address, 2)) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delay, Runnable retry, Consumer<Throwable> onClosed) {
                        throw failure;
                    }
                };
        try {
            assertSame(failure, requestFailure(requestTwoSlots(address, manager)).getCause());
            assertEquals(Collections.singletonList(first), manager.releasedSlots);
        } finally {
            manager.close();
        }
    }

    @Test
    void retryUsesOriginalResourcesAndRepeatedRequestStartsOnlyOnce() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        List<ResourceProfile> profiles =
                new ArrayList<>(Arrays.asList(new ResourceProfile(), new ResourceProfile()));
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, second) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delay, Runnable retry, Consumer<Throwable> onClosed) {
                        scheduled.set(retry);
                    }
                };
        try {
            ResourceRequestHandler handler =
                    new ResourceRequestHandler(
                            111L, profiles, workers(address), manager, new RandomStrategy());
            CompletableFuture<List<SlotProfile>> request = handler.request(Collections.emptyMap());
            assertSame(request, handler.request(Collections.emptyMap()));
            profiles.clear();
            scheduled.get().run();
            manager.retryResponse.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Arrays.asList(first, second), second), second));
            assertEquals(Arrays.asList(first, second), request.get(5, TimeUnit.SECONDS));
            assertEquals(3, manager.requestCount.get());
        } finally {
            manager.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closeWhileRetryPendingWaitsForRollbackCompletion(boolean releaseFails) throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, slot(address, 2));
        manager.releaseFuture = new CompletableFuture<>();
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    112L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(address),
                                    manager,
                                    new RandomStrategy(),
                                    3,
                                    30_000L,
                                    30_000L)
                            .request(Collections.emptyMap());
            assertTrue(manager.scheduled.await(5, TimeUnit.SECONDS));
            manager.close();
            assertFalse(request.isDone());
            assertEquals(Collections.singletonList(first), manager.releasedSlots);
            IllegalStateException failure = new IllegalStateException("release failed");
            if (releaseFails) {
                manager.releaseFuture.completeExceptionally(failure);
            } else {
                manager.releaseFuture.complete(null);
            }
            Throwable error = requestFailure(request);
            assertInstanceOf(IllegalStateException.class, error.getCause());
            assertEquals(releaseFails ? 1 : 0, error.getSuppressed().length);
            if (releaseFails) {
                assertSame(failure, error.getSuppressed()[0].getCause());
            }
            assertEquals(
                    Collections.nCopies(releaseFails ? Constant.OPERATION_RETRY_TIME : 1, first),
                    manager.releasedSlots);
        } finally {
            manager.releaseFuture.complete(null);
            manager.close();
        }
    }

    @Test
    void rpcFailureDuringRetryDoesNotRetryOrProvisionWorker() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        AtomicInteger provisions = new AtomicInteger();
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, slot(address, 2)) {
                    @Override
                    protected boolean supportDynamicWorker() {
                        return true;
                    }

                    @Override
                    protected void findNewWorker(
                            List<ResourceProfile> resources, Map<String, String> tags) {
                        provisions.incrementAndGet();
                    }
                };
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            assertTrue(manager.retryIssued.await(5, TimeUnit.SECONDS));
            RuntimeException failure = new RuntimeException("retry RPC failed");
            manager.retryResponse.completeExceptionally(failure);
            assertSame(failure, requestFailure(request).getCause());
            assertEquals(3, manager.requestCount.get());
            assertEquals(0, manager.getPendingSlotRequestRetryCount());
            assertEquals(0, provisions.get());
            assertEquals(Collections.singletonList(first), manager.releasedSlots);
            assertEquals(1, manager.getRequestSlotOperationStats().getNoSlotCount());
            assertEquals(1, manager.getRequestSlotOperationStats().getFailureCount());
        } finally {
            manager.retryResponse.cancel(false);
            manager.close();
        }
    }

    @Test
    void closeWhileRetryRpcIsInFlightRollsBackLateSuccess() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        PendingRetryResourceManager manager = new PendingRetryResourceManager(first, second);
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            assertTrue(manager.retryIssued.await(5, TimeUnit.SECONDS));
            manager.close();
            assertFalse(request.isDone());
            manager.retryResponse.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Arrays.asList(first, second), second), second));
            assertInstanceOf(IllegalStateException.class, requestFailure(request).getCause());
            assertEquals(2, manager.releasedSlots.size());
            assertTrue(manager.releasedSlots.containsAll(Arrays.asList(first, second)));
            assertEquals(3, manager.requestCount.get());
        } finally {
            manager.retryResponse.cancel(false);
            manager.close();
        }
    }

    @Test
    void closeDoesNotInterruptClaimedRetry() throws Exception {
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {};
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        CompletableFuture<Boolean> finished = new CompletableFuture<>();
        try {
            manager.scheduleSlotRequestRetry(
                    0L,
                    () -> {
                        claimed.countDown();
                        try {
                            finished.complete(resume.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            finished.completeExceptionally(e);
                        }
                    },
                    finished::completeExceptionally);
            assertTrue(claimed.await(5, TimeUnit.SECONDS));
            assertEquals(0, manager.getPendingSlotRequestRetryCount());
            manager.close();
            resume.countDown();
            assertTrue(finished.get(5, TimeUnit.SECONDS));
        } finally {
            resume.countDown();
            manager.close();
        }
    }

    @Test
    void multiplePendingRetriesAreAllFailedEvenIfOneCallbackThrows() {
        AtomicInteger closeCount = new AtomicInteger();
        IllegalStateException callbackFailure = new IllegalStateException("callback failed");
        IllegalStateException cleanupFailure = new IllegalStateException("cleanup failed");
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    protected void closeResourceManager() {
                        closeCount.incrementAndGet();
                        throw cleanupFailure;
                    }
                };
        AtomicInteger notifications = new AtomicInteger();
        AtomicInteger executed = new AtomicInteger();
        try {
            for (int i = 0; i < 3; i++) {
                manager.scheduleSlotRequestRetry(
                        30_000L,
                        executed::incrementAndGet,
                        error -> {
                            assertFalse(Thread.holdsLock(manager));
                            assertInstanceOf(IllegalStateException.class, error);
                            if (notifications.incrementAndGet() == 1) {
                                throw callbackFailure;
                            }
                        });
            }
            assertEquals(3, manager.getPendingSlotRequestRetryCount());
            IllegalStateException error = assertThrows(IllegalStateException.class, manager::close);
            assertSame(callbackFailure, error.getCause());
            assertEquals(1, callbackFailure.getSuppressed().length);
            assertSame(cleanupFailure, callbackFailure.getSuppressed()[0]);
            assertEquals(0, manager.getPendingSlotRequestRetryCount());
        } finally {
            manager.close();
        }
        assertEquals(3, notifications.get());
        assertEquals(1, closeCount.get());
        assertEquals(0, executed.get());
    }

    @Test
    void taggedRetryUsesUpdatedWorkerProfiles() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile slot = slot(address, 1);
        Map<String, String> tags = Collections.singletonMap("pool", "batch");
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        HeldRetryResourceManager manager =
                new HeldRetryResourceManager() {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delay, Runnable retry, Consumer<Throwable> onClosed) {
                        scheduled.set(retry);
                    }
                };
        try {
            manager.registerWorker.put(
                    address,
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[] {slot},
                            new SlotProfile[0],
                            tags));
            assertThrows(
                    NoEnoughResourceException.class,
                    () ->
                            manager.applyResource(
                                    113L,
                                    new ResourceProfile(),
                                    Collections.singletonMap("pool", "other")));
            CompletableFuture<SlotProfile> request =
                    manager.applyResource(113L, new ResourceProfile(), tags);
            assertFalse(request.isDone());
            assertEquals(0, manager.requestCount.get());
            WorkerProfile updated =
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[] {slot},
                            tags);
            manager.registerWorker.put(address, updated);
            scheduled.get().run();
            assertEquals(1, manager.requestCount.get());
            manager.firstAttemptFuture.complete(new SlotAndWorkerProfile(updated, slot));
            assertSame(slot, request.get(5, TimeUnit.SECONDS));
        } finally {
            manager.close();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"failure", "null", "empty", "short", "nullElement", "surplus", "closed"})
    void dynamicWorkerProvisioningFailureRollsBackPartialAllocation(String scenario)
            throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        SlotProfile third = slot(address, 3);
        DynamicResourceManager manager = new DynamicResourceManager(first, second);
        manager.dynamicResult = new CompletableFuture<>();
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    114L,
                                    Collections.nCopies(3, new ResourceProfile()),
                                    workers(address),
                                    manager,
                                    new RandomStrategy(),
                                    1,
                                    0L,
                                    0L)
                            .request(Collections.emptyMap());
            assertEquals(2, manager.requestedDynamicResources.size());
            assertFalse(request.isDone());
            List<SlotProfile> expected = new ArrayList<>();
            expected.add(first);
            switch (scenario) {
                case "failure":
                    manager.dynamicResult.completeExceptionally(
                            new IllegalStateException("provisioning failed"));
                    break;
                case "null":
                    manager.dynamicResult.complete(null);
                    break;
                case "empty":
                    manager.dynamicResult.complete(Collections.emptyList());
                    break;
                case "short":
                    expected.add(second);
                    manager.dynamicResult.complete(Collections.singletonList(second));
                    break;
                case "nullElement":
                    expected.add(second);
                    manager.dynamicResult.complete(Arrays.asList(null, second));
                    break;
                case "surplus":
                    List<SlotProfile> surplus = Arrays.asList(second, third, slot(address, 4));
                    expected.addAll(surplus);
                    manager.dynamicResult.complete(surplus);
                    break;
                case "closed":
                    manager.close();
                    expected.addAll(Arrays.asList(second, third));
                    manager.dynamicResult.complete(Arrays.asList(second, third));
                    break;
                default:
                    throw new AssertionError(scenario);
            }
            assertInstanceOf(IllegalStateException.class, requestFailure(request).getCause());
            assertEquals(expected.size(), manager.releasedSlots.size());
            assertTrue(manager.releasedSlots.containsAll(expected));
        } finally {
            manager.close();
        }
    }

    @Test
    void backoffAtLongMaximumCannotOverflow() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile slot = slot(address, 1);
        BackoffTrackingResourceManager manager = new BackoffTrackingResourceManager(slot);
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    116L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address),
                                    manager,
                                    new RandomStrategy(),
                                    2,
                                    Long.MAX_VALUE,
                                    Long.MAX_VALUE)
                            .request(Collections.emptyMap());
            assertEquals(
                    Collections.singletonList(Long.MAX_VALUE), manager.scheduledBackoffsMillis);
            manager.close();
            assertInstanceOf(IllegalStateException.class, requestFailure(request).getCause());
        } finally {
            manager.close();
        }
    }

    @Test
    void secondRetryIsCappedWhenDoublingExceedsMaximum() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile slot = slot(address, 1);
        BackoffTrackingResourceManager manager = new BackoffTrackingResourceManager(slot);
        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    115L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address),
                                    manager,
                                    new RandomStrategy(),
                                    3,
                                    80L,
                                    100L)
                            .request(Collections.emptyMap());
            requestFailure(request);
            assertEquals(2, manager.scheduledBackoffsMillis.size());
            assertEquals(100L, manager.scheduledBackoffsMillis.get(1).longValue());
        } finally {
            manager.close();
        }
    }

    private static NoEnoughResourceException requestFailure(CompletableFuture<?> request) {
        ExecutionException error =
                assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
        return assertInstanceOf(NoEnoughResourceException.class, error.getCause());
    }

    private static EngineConfig isolatedEngineConfig() {
        EngineConfig engineConfig = new EngineConfig();
        engineConfig.setSlotServiceConfig(new SlotServiceConfig());
        return engineConfig;
    }

    private static ConcurrentMap<Address, WorkerProfile> workers(Address address) {
        return workers(address, slot(address, 1), slot(address, 2));
    }

    private static ConcurrentMap<Address, WorkerProfile> workers(
            Address address, SlotProfile... slots) {
        WorkerProfile worker =
                new WorkerProfile(
                        address,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        false,
                        new SlotProfile[0],
                        slots,
                        Collections.emptyMap());
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(address, worker);
        return workers;
    }

    private static SlotProfile slot(Address address, int id) {
        return new SlotProfile(address, id, new ResourceProfile(), "sequence-" + id);
    }

    private static ResourceProfile resource(int cpu, long memory) {
        return new ResourceProfile(CPU.of(cpu), Memory.of(memory));
    }

    private static class IndexedRetryResourceManager extends AbstractResourceManager {
        private final List<SlotProfile> slots;
        private final AtomicInteger requestCount = new AtomicInteger();

        private IndexedRetryResourceManager(List<SlotProfile> slots) {
            super(null, isolatedEngineConfig());
            this.slots = slots;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            int request = requestCount.getAndIncrement();
            SlotProfile slotProfile;
            if (request == 0) {
                slotProfile = slots.get(0);
            } else if (request == 1) {
                slotProfile = null;
            } else if (request == 2) {
                slotProfile = slots.get(2);
            } else if (request == 3) {
                slotProfile = slots.get(1);
            } else {
                CompletableFuture<E> failed = new CompletableFuture<>();
                failed.completeExceptionally(new NoEnoughResourceException("unexpected retry"));
                return failed;
            }
            WorkerProfile worker = workerProfile(address, slots, slotProfile);
            return completed(new SlotAndWorkerProfile(worker, slotProfile));
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class DynamicResourceManager extends AbstractResourceManager {
        private final SlotProfile initiallyAllocated;
        private final SlotProfile dynamicallyAllocated;
        private final AtomicInteger requestCount = new AtomicInteger();
        private final List<SlotProfile> releasedSlots = new ArrayList<>();
        private CompletableFuture<List<SlotProfile>> dynamicResult;
        private List<ResourceProfile> requestedDynamicResources = Collections.emptyList();

        private DynamicResourceManager(
                SlotProfile initiallyAllocated, SlotProfile dynamicallyAllocated) {
            super(null, isolatedEngineConfig());
            this.initiallyAllocated = initiallyAllocated;
            this.dynamicallyAllocated = dynamicallyAllocated;
            this.dynamicResult =
                    CompletableFuture.completedFuture(
                            Collections.singletonList(dynamicallyAllocated));
        }

        @Override
        protected boolean supportDynamicWorker() {
            return true;
        }

        @Override
        protected void findNewWorker(
                List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
            requestedDynamicResources = new ArrayList<>(resourceProfiles);
        }

        @Override
        public CompletableFuture<List<SlotProfile>> applyResources(
                long jobId, List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
            if (resourceProfiles.isEmpty()) {
                CompletableFuture<List<SlotProfile>> failed = new CompletableFuture<>();
                failed.completeExceptionally(new NoEnoughResourceException("empty request"));
                return failed;
            }
            return dynamicResult;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            SlotProfile slotProfile =
                    requestCount.getAndIncrement() == 0 ? initiallyAllocated : null;
            WorkerProfile worker =
                    workerProfile(
                            address,
                            Arrays.asList(initiallyAllocated, dynamicallyAllocated),
                            slotProfile);
            return completed(new SlotAndWorkerProfile(worker, slotProfile));
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static WorkerProfile workerProfile(
            Address address, List<SlotProfile> slots, SlotProfile assignedSlot) {
        return new WorkerProfile(
                address,
                new ResourceProfile(),
                new ResourceProfile(),
                false,
                assignedSlot == null ? new SlotProfile[0] : new SlotProfile[] {assignedSlot},
                slots.toArray(new SlotProfile[0]),
                Collections.emptyMap());
    }

    @SuppressWarnings("unchecked")
    private static <E> CompletableFuture<E> completed(Object value) {
        return (CompletableFuture<E>) CompletableFuture.completedFuture(value);
    }

    private static class TestResourceManager extends AbstractResourceManager {
        private final AtomicInteger requestCount = new AtomicInteger();
        private final SlotProfile successfulSlot;
        private final CompletableFuture<Void> releaseFuture;
        private final int releaseFailuresBeforeSuccess;
        private final AtomicInteger releaseAttempts = new AtomicInteger();
        private final List<SlotProfile> releasedSlots = new ArrayList<>();

        private TestResourceManager(
                SlotProfile successfulSlot,
                CompletableFuture<Void> releaseFuture,
                int releaseFailuresBeforeSuccess) {
            super(null, isolatedEngineConfig());
            this.successfulSlot = successfulSlot;
            this.releaseFuture = releaseFuture;
            this.releaseFailuresBeforeSuccess = releaseFailuresBeforeSuccess;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            if (!(operation instanceof RequestSlotOperation)) {
                throw new UnsupportedOperationException();
            }
            if (requestCount.getAndIncrement() == 0) {
                WorkerProfile worker =
                        new WorkerProfile(
                                address,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                false,
                                new SlotProfile[] {successfulSlot},
                                new SlotProfile[0],
                                Collections.emptyMap());
                return ResourceRequestHandlerTest.completed(
                        new SlotAndWorkerProfile(worker, successfulSlot));
            }
            CompletableFuture<E> failed = new CompletableFuture<>();
            failed.completeExceptionally(new NoEnoughResourceException("test failure"));
            return failed;
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            if (releaseAttempts.getAndIncrement() < releaseFailuresBeforeSuccess) {
                CompletableFuture<Void> failed = new CompletableFuture<>();
                failed.completeExceptionally(new RuntimeException("transient release failure"));
                return failed;
            }
            return releaseFuture;
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {
            // Keep the focused worker snapshot stable while the request and rollback complete.
        }
    }

    private static class SynchronousReleaseResourceManager extends TestResourceManager {
        private final AtomicInteger synchronousReleaseAttempts = new AtomicInteger();

        private SynchronousReleaseResourceManager(SlotProfile successfulSlot) {
            super(successfulSlot, CompletableFuture.completedFuture(null), 0);
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            if (synchronousReleaseAttempts.getAndIncrement() == 0) {
                throw new IllegalStateException("coordinator is closing");
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    private static class SelectiveReleaseResourceManager extends AbstractResourceManager {
        private final List<SlotProfile> successfulSlots;
        private final AtomicInteger requestCount = new AtomicInteger();
        private final ConcurrentMap<Integer, AtomicInteger> releaseAttempts =
                new ConcurrentHashMap<>();

        private SelectiveReleaseResourceManager(SlotProfile first, SlotProfile second) {
            super(null, isolatedEngineConfig());
            this.successfulSlots = Arrays.asList(first, second);
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            int request = requestCount.getAndIncrement();
            if (request < successfulSlots.size()) {
                SlotProfile slotProfile = successfulSlots.get(request);
                WorkerProfile worker = workerProfile(address, successfulSlots, slotProfile);
                return completed(new SlotAndWorkerProfile(worker, slotProfile));
            }
            CompletableFuture<E> failed = new CompletableFuture<>();
            failed.completeExceptionally(new NoEnoughResourceException("test failure"));
            return failed;
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            int attempt =
                    releaseAttempts
                            .computeIfAbsent(
                                    slotProfile.getSlotID(), ignored -> new AtomicInteger())
                            .incrementAndGet();
            if (slotProfile.getSlotID() == 2 && attempt == 1) {
                CompletableFuture<Void> failed = new CompletableFuture<>();
                failed.completeExceptionally(new IllegalStateException("transient failure"));
                return failed;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class HeldRetryResourceManager extends AbstractResourceManager {
        private final AtomicInteger requestCount = new AtomicInteger();
        private final CompletableFuture<SlotAndWorkerProfile> firstAttemptFuture =
                new CompletableFuture<>();
        private final CompletableFuture<SlotAndWorkerProfile> secondAttemptFuture =
                new CompletableFuture<>();
        private final CountDownLatch retryRpcIssued = new CountDownLatch(1);
        private final AtomicReference<Thread> schedulingThread = new AtomicReference<>();
        private final AtomicReference<Thread> retryRpcThread = new AtomicReference<>();

        private final List<SlotProfile> releasedSlots =
                Collections.synchronizedList(new ArrayList<>());

        private HeldRetryResourceManager() {
            super(null, isolatedEngineConfig());
        }

        @Override
        void scheduleSlotRequestRetry(
                long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
            schedulingThread.set(Thread.currentThread());
            super.scheduleSlotRequestRetry(delayMillis, retryTask, onClosed);
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            int attempt = requestCount.getAndIncrement();
            if (attempt == 0) {
                return (CompletableFuture<E>) firstAttemptFuture;
            }
            if (attempt == 1) {
                retryRpcThread.set(Thread.currentThread());
                retryRpcIssued.countDown();
                return (CompletableFuture<E>) secondAttemptFuture;
            }
            CompletableFuture<E> failed = new CompletableFuture<>();
            failed.completeExceptionally(new AssertionError("unexpected attempt: " + attempt));
            return failed;
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class PendingRetryResourceManager extends AbstractResourceManager {
        private final SlotProfile firstSlot;
        private final SlotProfile secondSlot;
        private final AtomicInteger requestCount = new AtomicInteger();
        private final List<SlotProfile> releasedSlots =
                Collections.synchronizedList(new ArrayList<>());

        private final CountDownLatch scheduled = new CountDownLatch(1);
        private final CountDownLatch retryIssued = new CountDownLatch(1);
        private final CompletableFuture<SlotAndWorkerProfile> retryResponse =
                new CompletableFuture<>();
        private CompletableFuture<Void> releaseFuture = CompletableFuture.completedFuture(null);

        @Override
        void scheduleSlotRequestRetry(
                long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
            super.scheduleSlotRequestRetry(delayMillis, retryTask, onClosed);
            scheduled.countDown();
        }

        private PendingRetryResourceManager(SlotProfile firstSlot, SlotProfile secondSlot) {
            super(null, isolatedEngineConfig());
            this.firstSlot = firstSlot;
            this.secondSlot = secondSlot;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            int attempt = requestCount.getAndIncrement();
            if (attempt == 2) {
                retryIssued.countDown();
                return (CompletableFuture<E>) retryResponse;
            }
            SlotProfile assigned = attempt == 0 ? firstSlot : null;
            WorkerProfile worker =
                    workerProfile(address, Arrays.asList(firstSlot, secondSlot), assigned);
            return completed(new SlotAndWorkerProfile(worker, assigned));
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            return releaseFuture;
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class RpcFailureResourceManager extends AbstractResourceManager {
        private final SlotProfile firstSlot;
        private final AtomicInteger requestCount = new AtomicInteger();
        private final List<SlotProfile> releasedSlots =
                Collections.synchronizedList(new ArrayList<>());

        private RpcFailureResourceManager(SlotProfile firstSlot) {
            super(null, isolatedEngineConfig());
            this.firstSlot = firstSlot;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            if (requestCount.getAndIncrement() == 0) {
                WorkerProfile worker =
                        workerProfile(address, Collections.singletonList(firstSlot), firstSlot);
                return completed(new SlotAndWorkerProfile(worker, firstSlot));
            }
            CompletableFuture<E> failed = new CompletableFuture<>();
            failed.completeExceptionally(new RuntimeException("ambiguous rpc timeout"));
            return failed;
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class SynchronousSendFailureResourceManager extends AbstractResourceManager {
        private final AtomicInteger requestCount = new AtomicInteger();
        private final CompletableFuture<SlotAndWorkerProfile> firstSlotFuture =
                new CompletableFuture<>();
        private final List<SlotProfile> releasedSlots =
                Collections.synchronizedList(new ArrayList<>());

        private SynchronousSendFailureResourceManager() {
            super(null, isolatedEngineConfig());
        }

        @Override
        @SuppressWarnings("unchecked")
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            if (requestCount.getAndIncrement() == 0) {
                return (CompletableFuture<E>) firstSlotFuture;
            }
            throw new IllegalStateException("sync send error");
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            releasedSlots.add(slotProfile);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static class BackoffTrackingResourceManager extends AbstractResourceManager {
        private final SlotProfile expectedSlot;
        private final AtomicInteger requestCount = new AtomicInteger();
        private final List<Long> attemptNanos = Collections.synchronizedList(new ArrayList<>());
        private final List<Long> scheduledBackoffsMillis =
                Collections.synchronizedList(new ArrayList<>());

        private BackoffTrackingResourceManager(SlotProfile expectedSlot) {
            super(null, isolatedEngineConfig());
            this.expectedSlot = expectedSlot;
        }

        @Override
        void scheduleSlotRequestRetry(
                long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
            scheduledBackoffsMillis.add(delayMillis);
            super.scheduleSlotRequestRetry(delayMillis, retryTask, onClosed);
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            requestCount.incrementAndGet();
            attemptNanos.add(System.nanoTime());
            WorkerProfile worker =
                    workerProfile(address, Collections.singletonList(expectedSlot), null);
            return completed(new SlotAndWorkerProfile(worker, null));
        }

        @Override
        public CompletableFuture<Void> releaseResource(long jobId, SlotProfile slotProfile) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }
}
