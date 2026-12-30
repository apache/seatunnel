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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.dag.physical.ResourceUtils;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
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
            assertEquals(0, resourceManager.fixedSlotReservationCount());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void inFlightFixedSlotReservationHidesSlotsFromConcurrentHandlers() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile[] slots =
                new SlotProfile[] {
                    slot(workerAddress, 1),
                    slot(workerAddress, 2),
                    slot(workerAddress, 3),
                    slot(workerAddress, 4)
                };
        List<CompletableFuture<SlotAndWorkerProfile>> gates = new ArrayList<>();
        AtomicInteger sends = new AtomicInteger();
        StaleSnapshotResourceManager resourceManager =
                new StaleSnapshotResourceManager(gates, sends);
        try {
            ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, slots);

            List<CompletableFuture<List<SlotProfile>>> requests = new ArrayList<>();
            for (int i = 0; i < slots.length; i++) {
                requests.add(
                        new ResourceRequestHandler(
                                        200L + i,
                                        Collections.singletonList(new ResourceProfile()),
                                        workers,
                                        resourceManager,
                                        new RandomStrategy())
                                .request(Collections.emptyMap()));
            }

            assertEquals(slots.length, sends.get());
            for (SlotProfile reserved : slots) {
                assertTrue(
                        resourceManager.isFixedSlotReserved(workerAddress, reserved.getSlotID()));
            }
            assertFalse(requests.get(0).isDone());

            CompletableFuture<List<SlotProfile>> extra =
                    new ResourceRequestHandler(
                                    300L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers,
                                    resourceManager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap());

            assertEquals(slots.length, sends.get());
            assertThrows(ExecutionException.class, () -> extra.get(10, TimeUnit.SECONDS));
            assertEquals(slots.length, resourceManager.fixedSlotReservationCount());

            for (int i = 0; i < slots.length; i++) {
                WorkerProfile assigned =
                        new WorkerProfile(
                                workerAddress,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                false,
                                new SlotProfile[] {slots[i]},
                                new SlotProfile[0],
                                Collections.emptyMap());
                gates.get(i).complete(new SlotAndWorkerProfile(assigned, slots[i]));
            }

            for (int i = 0; i < slots.length; i++) {
                assertEquals(
                        Collections.singletonList(slots[i]),
                        requests.get(i).get(10, TimeUnit.SECONDS));
            }
            assertEquals(0, resourceManager.fixedSlotReservationCount());
            for (SlotProfile reserved : slots) {
                assertFalse(
                        resourceManager.isFixedSlotReserved(workerAddress, reserved.getSlotID()));
            }
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void nullSlotResponseReleasesReservationSoRetryCanSendAgain() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        AtomicInteger sends = new AtomicInteger();
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        sends.incrementAndGet();
                        WorkerProfile worker =
                                new WorkerProfile(
                                        address,
                                        new ResourceProfile(),
                                        new ResourceProfile(),
                                        false,
                                        new SlotProfile[0],
                                        new SlotProfile[] {slot(address, 1)},
                                        Collections.emptyMap());
                        return completed(new SlotAndWorkerProfile(worker, null));
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            assertThrows(
                    CompletionException.class,
                    () ->
                            new ResourceRequestHandler(
                                            301L,
                                            Collections.singletonList(new ResourceProfile()),
                                            workers(workerAddress, slot(workerAddress, 1)),
                                            resourceManager,
                                            new RandomStrategy())
                                    .request(Collections.emptyMap())
                                    .join());

            assertEquals(3, sends.get());
            assertEquals(0, resourceManager.fixedSlotReservationCount());
            assertFalse(resourceManager.isFixedSlotReserved(workerAddress, 1));
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void failedSlotRequestReleasesFixedSlotReservation() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        CompletableFuture<E> failed = new CompletableFuture<>();
                        failed.completeExceptionally(new IllegalStateException("worker down"));
                        return failed;
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        assertThrows(
                CompletionException.class,
                () ->
                        new ResourceRequestHandler(
                                        302L,
                                        Collections.singletonList(new ResourceProfile()),
                                        workers(workerAddress, slot(workerAddress, 7)),
                                        resourceManager,
                                        new RandomStrategy())
                                .request(Collections.emptyMap())
                                .join());

        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, 7));
        assertEquals(0, resourceManager.fixedSlotReservationCount());
    }

    @Test
    void dynamicSlotRequestDoesNotReserveFixedSlot() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile dynamicSlot = slot(workerAddress, 1);
        CompletableFuture<SlotAndWorkerProfile> gate = new CompletableFuture<>();
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        return ResourceRequestHandlerTest.completedGate(gate);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };
        WorkerProfile worker =
                new WorkerProfile(
                        workerAddress,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        true,
                        new SlotProfile[0],
                        new SlotProfile[] {dynamicSlot},
                        Collections.emptyMap());
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(workerAddress, worker);

        CompletableFuture<List<SlotProfile>> request =
                new ResourceRequestHandler(
                                303L,
                                Collections.singletonList(new ResourceProfile()),
                                workers,
                                resourceManager,
                                new RandomStrategy())
                        .request(Collections.emptyMap());

        assertFalse(request.isDone());
        assertEquals(0, resourceManager.fixedSlotReservationCount());
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, dynamicSlot.getSlotID()));

        gate.complete(new SlotAndWorkerProfile(worker, dynamicSlot));
        assertEquals(Collections.singletonList(dynamicSlot), request.join());
    }

    @Test
    void reversedFixedSlotRepliesCannotUndoALaterAssignment() throws Exception {
        Address address = new Address("localhost", 5801);
        List<CompletableFuture<SlotAndWorkerProfile>> replies = new ArrayList<>();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        CompletableFuture<SlotAndWorkerProfile> reply = new CompletableFuture<>();
                        replies.add(reply);
                        return completedGate(reply);
                    }
                };
        manager.getRegisterWorker().putAll(workers(address));
        CompletableFuture<List<SlotProfile>> request =
                manager.applyResources(
                        42L,
                        List.of(new ResourceProfile(), new ResourceProfile()),
                        Collections.emptyMap());
        assertEquals(2, replies.size());
        SlotProfile first = slot(address, 1);
        first.assign(42L);
        SlotProfile second = slot(address, 2);
        second.assign(42L);
        WorkerProfile earlier = workers(address, second).get(address);
        earlier.setAssignedSlots(new SlotProfile[] {first});
        WorkerProfile later = workers(address, new SlotProfile[0]).get(address);
        later.setAssignedSlots(new SlotProfile[] {first, second});
        // The worker serializes assignments, but the two RPC callbacks can run in reverse.
        replies.get(1).complete(new SlotAndWorkerProfile(later, second));
        replies.get(0).complete(new SlotAndWorkerProfile(earlier, first));
        assertEquals(2, request.get(5, TimeUnit.SECONDS).size());
        assertEquals(2, manager.getRegisterWorker().get(address).getAssignedSlots().length);
        assertEquals(0, manager.getRegisterWorker().get(address).getUnassignedSlots().length);
    }

    @Test
    void fixedSlotRepliesRespectAllocationAndWorkerGenerations() throws Exception {
        Address address = new Address("localhost", 5801);
        AbstractResourceManager manager = new AbstractResourceManager(null, new EngineConfig()) {};
        SlotProfile old = slot(address, 1);
        old.assign(42L);
        SlotProfile next = slot(address, 1);
        next.assign(42L, "replacement");
        WorkerProfile full = workers(address, new SlotProfile[0]).get(address);
        full.setAssignedSlots(new SlotProfile[] {old, slot(address, 2)});
        WorkerProfile partial = workers(address, slot(address, 2)).get(address);
        partial.setAssignedSlots(new SlotProfile[] {next});
        manager.getRegisterWorker().put(address, full);
        manager.acceptSlotReply(partial, next);
        assertSame(partial, manager.getRegisterWorker().get(address));

        full.setProcessCapacity(0, Set.of(42L), Set.of(42L), null);
        partial.setProcessCapacity(0, Set.of(42L), Set.of(42L), null);
        full.recordProcessUsage(1, 0, "worker", 2, 0);
        partial.recordProcessUsage(1, 0, "worker", 3, 0);
        manager.acceptSlotReply(full, old);
        assertSame(partial, manager.getRegisterWorker().get(address));
        full.recordProcessUsage(1, 0, "restarted", 1, 0);
        manager.acceptSlotReply(full, old);
        assertSame(full, manager.getRegisterWorker().get(address));
    }

    @Test
    void staleHeartbeatCannotOverwriteNewerProcessSlotReply() throws Exception {
        Address address = new Address("localhost", 5801);
        EngineConfig config = new EngineConfig();
        config.getSlotServiceConfig().setAllocateStrategy(AllocateStrategy.SYSTEM_LOAD);
        AbstractResourceManager manager = new AbstractResourceManager(null, config) {};
        SystemLoadStrategy load = (SystemLoadStrategy) manager.getSlotAllocationStrategy();
        SlotProfile occupied = slot(address, 1);
        occupied.assign(42L, "grant-1");

        WorkerProfile newerReply = workers(address, new SlotProfile[0]).get(address);
        newerReply.setAssignedSlots(new SlotProfile[] {occupied});
        newerReply.setProcessCapacity(0, Set.of(42L), Set.of(42L), null);
        newerReply.recordProcessUsage(1, 0, "worker-a", 3, 0);
        manager.getRegisterWorker().put(address, newerReply);

        // An earlier periodic heartbeat from the same worker incarnation must not reopen the slot.
        WorkerProfile staleHeartbeat = workers(address, slot(address, 1)).get(address);
        staleHeartbeat.setAssignedSlots(new SlotProfile[0]);
        staleHeartbeat.setProcessCapacity(1, Set.of(), Set.of(), null);
        staleHeartbeat.recordProcessUsage(0, 0, "worker-a", 2, 0);
        staleHeartbeat.setSystemLoadInfo(new SystemLoadInfo(0.9, 0.9));
        manager.heartbeat(staleHeartbeat);
        assertFalse(load.hasLoadInfo(address));
        assertSame(newerReply, manager.getRegisterWorker().get(address));

        // A newer heartbeat from the same worker incarnation advances the view.
        WorkerProfile freshHeartbeat = workers(address, new SlotProfile[0]).get(address);
        freshHeartbeat.setAssignedSlots(new SlotProfile[] {occupied});
        freshHeartbeat.setProcessCapacity(0, Set.of(42L), Set.of(42L), null);
        freshHeartbeat.recordProcessUsage(1, 0, "worker-a", 4, 0);
        freshHeartbeat.setSystemLoadInfo(new SystemLoadInfo(0.1, 0.1));
        manager.heartbeat(freshHeartbeat);
        assertTrue(load.hasLoadInfo(address));
        assertSame(freshHeartbeat, manager.getRegisterWorker().get(address));

        // A restarted worker with a new incarnation resets sequence ordering cleanly.
        WorkerProfile restartedHeartbeat = workers(address, slot(address, 1)).get(address);
        restartedHeartbeat.setAssignedSlots(new SlotProfile[0]);
        restartedHeartbeat.setProcessCapacity(1, Set.of(), Set.of(), null);
        restartedHeartbeat.recordProcessUsage(0, 0, "worker-b", 1, 0);
        manager.heartbeat(restartedHeartbeat);
        assertSame(restartedHeartbeat, manager.getRegisterWorker().get(address));
    }

    @Test
    void processAdmissionAppliesToFixedAndDynamicFallback() throws Exception {
        Address address = new Address("localhost", 5801);
        ConcurrentMap<Address, WorkerProfile> workers = workers(address);
        WorkerProfile worker = workers.get(address);
        ResourceProfile requested = new ResourceProfile();
        ResourceRequestHandler handler =
                new ResourceRequestHandler(
                        42L,
                        Collections.singletonList(requested),
                        () -> workers,
                        new AbstractResourceManager(null, new EngineConfig()) {},
                        new RandomStrategy(),
                        new JobRunIdentity(1L, UUID.randomUUID()),
                        null);
        for (boolean dynamic : new boolean[] {false, true}) {
            worker.setDynamicSlot(dynamic);
            worker.setProcessCapacity(
                    0, Collections.singleton(42L), Collections.emptySet(), "worker heap");
            assertFalse(handler.preCheckWorkerResource(requested).isPresent());
            worker.setProcessCapacity(
                    0, Collections.singleton(42L), Collections.singleton(42L), "job-process-limit");
            assertSame(worker, handler.preCheckWorkerResource(requested).get());
            assertFalse(worker.accepts(43L));
        }
    }

    @Test
    void onlyMissingHeapOptionsSelectTheWorkerDefault() {
        String key = "job.process.heap.mb";
        assertNull(ResourceUtils.requestedHeapMb(null));
        assertNull(ResourceUtils.requestedHeapMb(Map.of()));
        assertEquals(2048, ResourceUtils.requestedHeapMb(Map.of(key, " 2048 ")));
        assertEquals(0, ResourceUtils.requestedHeapMb(Collections.singletonMap(key, null)));
        assertEquals(0, ResourceUtils.requestedHeapMb(Map.of(key, " ")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void heapRequestFiltersOnlyProcessWorkersBeforeSlotSelection(boolean dynamic) throws Exception {
        Address small = new Address("localhost", 5801);
        Address large = new Address("localhost", 5802);
        ConcurrentMap<Address, WorkerProfile> candidates = workers(small);
        candidates.putAll(workers(large));
        for (WorkerProfile worker : candidates.values()) {
            worker.setDynamicSlot(dynamic);
            worker.setProcessCapacity(1, Set.of(), Set.of(), null);
            worker.setProcessHeapLimitMb(worker.getAddress().equals(small) ? 1024 : 4096);
        }
        ResourceProfile resource = new ResourceProfile();
        AbstractResourceManager manager = new AbstractResourceManager(null, new EngineConfig()) {};
        JobRunIdentity run = new JobRunIdentity(1L, UUID.randomUUID());
        Integer heap = ResourceUtils.requestedHeapMb(Map.of("job.process.heap.mb", "2048"));
        ResourceRequestHandler constrained =
                new ResourceRequestHandler(
                        42L,
                        List.of(resource),
                        () -> candidates,
                        manager,
                        new RandomStrategy(),
                        run,
                        heap);
        assertSame(
                candidates.get(large), constrained.preCheckWorkerResource(resource).orElseThrow());
        candidates.remove(large);
        assertFalse(constrained.preCheckWorkerResource(resource).isPresent());

        ResourceRequestHandler defaults =
                new ResourceRequestHandler(
                        42L,
                        List.of(resource),
                        () -> candidates,
                        manager,
                        new RandomStrategy(),
                        run,
                        ResourceUtils.requestedHeapMb(Map.of()));
        assertSame(candidates.get(small), defaults.preCheckWorkerResource(resource).orElseThrow());
        ResourceRequestHandler noRun =
                new ResourceRequestHandler(
                        42L, List.of(resource), candidates, manager, new RandomStrategy());
        assertFalse(noRun.preCheckWorkerResource(resource).isPresent());
        ResourceRequestHandler malformed =
                new ResourceRequestHandler(
                        42L,
                        List.of(resource),
                        () -> candidates,
                        manager,
                        new RandomStrategy(),
                        run,
                        ResourceUtils.requestedHeapMb(Map.of("job.process.heap.mb", "abc")));
        assertFalse(malformed.preCheckWorkerResource(resource).isPresent());

        WorkerProfile threadWorker = workers(small).get(small);
        threadWorker.setDynamicSlot(dynamic);
        candidates.put(small, threadWorker);
        assertSame(threadWorker, constrained.preCheckWorkerResource(resource).orElseThrow());
        assertSame(threadWorker, noRun.preCheckWorkerResource(resource).orElseThrow());
        assertSame(threadWorker, malformed.preCheckWorkerResource(resource).orElseThrow());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void smallerHeapFitsWhenDefaultProcessCannotStart(boolean dynamic) throws Exception {
        Address address = new Address("localhost", 5801);
        ConcurrentMap<Address, WorkerProfile> candidates = workers(address);
        WorkerProfile worker = candidates.get(address);
        worker.setDynamicSlot(dynamic);
        worker.setProcessCapacity(0, Set.of(41L, 43L), Set.of(41L), "insufficient memory");
        worker.setProcessHeapLimitMb(512);
        worker.setNewJobHeapLimitMb(256);
        ResourceProfile resource = new ResourceProfile();
        ResourceRequestHandler handler =
                new ResourceRequestHandler(
                        42L,
                        List.of(resource),
                        () -> candidates,
                        new AbstractResourceManager(null, new EngineConfig()) {},
                        new RandomStrategy(),
                        new JobRunIdentity(1L, UUID.randomUUID()),
                        192);
        assertFalse(worker.accepts(42L));
        assertSame(worker, handler.preCheckWorkerResource(resource).orElseThrow());
        assertEquals("insufficient memory", worker.processRejection(42L, 257));
        worker.setNewJobHeapLimitMb(0);
        assertFalse(handler.preCheckWorkerResource(resource).isPresent());
        assertNull(worker.processRejection(41L, 512));
        assertNotNull(worker.processRejection(43L, 192));
    }

    @Test
    void takeoverOnlyChecksUnconsumedGrantsFromEarlierActivations() throws Exception {
        Address address = new Address("localhost", 5801);
        UUID master = UUID.randomUUID();
        UUID member = UUID.randomUUID();
        ProcessSlotRequests current = new ProcessSlotRequests(master);
        String active = current.prefix(UUID.randomUUID().toString());
        String prior = SlotRequestId.namespace(master) + UUID.randomUUID();
        ResourceProfile resource = new ResourceProfile();
        SlotProfile pending =
                new SlotProfile(
                        address, 1, resource, SlotRequestId.allocation(member, active + ":0"));
        SlotProfile previous =
                new SlotProfile(
                        address, 2, resource, SlotRequestId.allocation(member, prior + ":0"));
        SlotProfile consumed =
                new SlotProfile(
                        address, 3, resource, SlotRequestId.allocation(member, prior + ":1"));
        SlotProfile malformed =
                new SlotProfile(address, 4, resource, previous.getSequence() + ":extra");
        SlotProfile stale =
                new SlotProfile(
                        address,
                        5,
                        resource,
                        SlotRequestId.allocation(UUID.randomUUID(), prior + ":2"));
        WorkerProfile snapshot = workers(address).get(address);
        snapshot.setAssignedSlots(
                new SlotProfile[] {pending, previous, consumed, malformed, stale});
        snapshot.setProcessCapacity(0, Set.of(), Set.of(), null);
        for (SlotProfile slot : snapshot.getAssignedSlots()) {
            slot.assign(42L);
            if (slot != consumed) {
                snapshot.markUnclaimed(slot.getSlotID());
            }
        }

        current.begin(active);
        assertTrue(current.claimOrphans(snapshot, member).isEmpty());
        assertTrue(current.previousGrants(snapshot, member, job -> false).isEmpty());
        assertEquals(
                Set.of(previous.getSequence()),
                current.previousGrants(snapshot, member, job -> job == 42L));
        current.finish(active, List.of(pending));
        assertTrue(current.claimOrphans(snapshot, member).isEmpty());
        ProcessSlotRequests next = new ProcessSlotRequests(master);
        assertEquals(
                Set.of(previous.getSequence(), pending.getSequence()),
                next.previousGrants(snapshot, member, job -> true));
    }

    @Test
    void processGrantWithoutPermissionLimitIsReleasedBeforeConfirmation() throws Exception {
        Address address = new Address("localhost", 5801);
        String id = SlotRequestId.namespace(UUID.randomUUID()) + UUID.randomUUID() + ":0";
        SlotProfile slot =
                new SlotProfile(
                        address,
                        1,
                        new ResourceProfile(),
                        SlotRequestId.allocation(UUID.randomUUID(), id));
        slot.assign(42L);
        AtomicReference<SlotProfile> released = new AtomicReference<>();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile profile) {
                        released.set(profile);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        SlotAndWorkerProfile reply = new SlotAndWorkerProfile(workers(address).get(address), slot);
        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () -> manager.confirmProcessSlot(42L, address, id, reply).join());
        assertTrue(failure.getCause().getMessage().contains("lease hard limit"));
        assertSame(slot, released.get());
    }

    @Test
    void taggedRetryUsesCurrentProcessCapacity() throws Exception {
        Address first = new Address("localhost", 5801);
        Address second = new Address("localhost", 5802);
        Map<String, String> tags = Map.of("team", "b");
        CompletableFuture<SlotAndWorkerProfile> reply = new CompletableFuture<>();
        List<Address> requests = new ArrayList<>();
        List<RequestSlotOperation> operations = new ArrayList<>();
        JobRunIdentity run = new JobRunIdentity(1L, UUID.randomUUID());
        SlotProfile granted =
                new SlotProfile(second, 1, new ResourceProfile(), "sequence-1", 15000L);
        granted.assign(42L);
        AbstractResourceManager manager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        requests.add(address);
                        operations.add((RequestSlotOperation) operation);
                        if (first.equals(address)) {
                            return completedGate(reply);
                        }
                        WorkerProfile allocated = taggedProcessWorker(second, tags, 3, false);
                        allocated.setAssignedSlots(new SlotProfile[] {granted});
                        return completed(new SlotAndWorkerProfile(allocated, granted));
                    }
                };
        // An untagged fixed slot would take precedence over both dynamic workers.
        manager.registerWorker.putAll(workers(new Address("localhost", 5803)));
        assertThrows(
                NoEnoughResourceException.class,
                () -> manager.applyResource(42L, new ResourceProfile(), tags));
        manager.registerWorker.put(first, taggedProcessWorker(first, tags, 1, true));
        manager.registerWorker.put(second, taggedProcessWorker(second, tags, 1, false));
        CompletableFuture<SlotProfile> allocation =
                manager.applyResource(42L, new ResourceProfile(), tags, run, 2048);
        assertEquals(List.of(first), requests);

        // Capacity moves to the second worker while the first request is in flight.
        manager.heartbeat(taggedProcessWorker(second, tags, 2, true));
        reply.complete(new SlotAndWorkerProfile(taggedProcessWorker(first, tags, 2, false), null));
        assertEquals(granted, allocation.get(10, TimeUnit.SECONDS));
        assertEquals(List.of(first, second), requests);
        Object requestId = ReflectionUtils.getField(operations.get(0), "requestId").orElseThrow();
        assertEquals(
                requestId, ReflectionUtils.getField(operations.get(1), "requestId").orElseThrow());
        for (RequestSlotOperation operation : operations) {
            assertEquals(run, ReflectionUtils.getField(operation, "run").orElseThrow());
            assertEquals(
                    2048, ReflectionUtils.getField(operation, "requestedHeapMb").orElseThrow());
        }
    }

    private static WorkerProfile taggedProcessWorker(
            Address address, Map<String, String> tags, long sequence, boolean available) {
        WorkerProfile worker = workers(address, new SlotProfile[0]).get(address);
        worker.setAttributes(tags);
        worker.setDynamicSlot(true);
        worker.setProcessCapacity(available ? 1 : 0, Set.of(), Set.of(), null);
        worker.setProcessHeapLimitMb(4096);
        worker.recordProcessUsage(available ? 0 : 1, 0, address.toString(), sequence, 0);
        return worker;
    }

    @Test
    void expiredFixedSlotReservationDoesNotHideTheSlot() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(workerAddress, 4);
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {};
        ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, onlySlot);
        resourceManager.reserveFixedSlotUntil(
                workerAddress,
                onlySlot.getSlotID(),
                System.nanoTime() + TimeUnit.MINUTES.toNanos(5));
        ResourceRequestHandler handler =
                new ResourceRequestHandler(
                        304L,
                        Collections.singletonList(new ResourceProfile()),
                        workers,
                        resourceManager,
                        new RandomStrategy());

        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        Optional<WorkerProfile> hidden = handler.preCheckWorkerResource(new ResourceProfile());
        assertFalse(hidden.isPresent());

        resourceManager.reserveFixedSlotUntil(
                workerAddress, onlySlot.getSlotID(), System.nanoTime() - 1);
        Optional<WorkerProfile> visible = handler.preCheckWorkerResource(new ResourceProfile());
        assertTrue(visible.isPresent());
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
    }

    @Test
    void lateReleaseOfExpiredLeaseDoesNotDropReplacement() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(workerAddress, 4);
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {};
        WorkerProfile worker = workers(workerAddress, onlySlot).get(workerAddress);

        FixedSlotReservations.FixedSlotReservation leaseA;
        synchronized (resourceManager.fixedSlotReservationLock()) {
            leaseA = resourceManager.reserveFixedSlot(worker, new ResourceProfile());
        }
        assertNotNull(leaseA);
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));

        resourceManager.overrideFixedSlotReservationDeadline(leaseA, System.nanoTime() - 1);
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));

        FixedSlotReservations.FixedSlotReservation leaseB;
        synchronized (resourceManager.fixedSlotReservationLock()) {
            leaseB = resourceManager.reserveFixedSlot(worker, new ResourceProfile());
        }
        assertNotNull(leaseB);
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        assertEquals(1, resourceManager.fixedSlotReservationCount());

        resourceManager.releaseFixedSlotReservation(leaseA);
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        assertEquals(1, resourceManager.fixedSlotReservationCount());

        resourceManager.releaseFixedSlotReservation(leaseB);
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        assertEquals(0, resourceManager.fixedSlotReservationCount());
    }

    @Test
    void concurrentHandlersAllocateDistinctSlotsWithOutOfOrderWorkerCompletion() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile[] slots =
                new SlotProfile[] {
                    slot(workerAddress, 1), slot(workerAddress, 2), slot(workerAddress, 3)
                };
        List<PendingWorkerAllocation> pending = new ArrayList<>();
        WorkerSideAllocatingResourceManager resourceManager =
                new WorkerSideAllocatingResourceManager(slots, pending);
        ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, slots);

        List<CompletableFuture<List<SlotProfile>>> requests = new ArrayList<>();
        for (int i = 0; i < slots.length; i++) {
            requests.add(
                    new ResourceRequestHandler(
                                    500L + i,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers,
                                    resourceManager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap()));
        }

        assertEquals(slots.length, pending.size());
        for (CompletableFuture<List<SlotProfile>> request : requests) {
            assertFalse(request.isDone());
        }

        // Complete worker responses out of send order: last, first, middle.
        pending.get(2).complete();
        pending.get(0).complete();
        pending.get(1).complete();

        Set<Integer> assignedIds = new HashSet<>();
        for (CompletableFuture<List<SlotProfile>> request : requests) {
            List<SlotProfile> result = request.get(10, TimeUnit.SECONDS);
            assertEquals(1, result.size());
            assertTrue(assignedIds.add(result.get(0).getSlotID()));
        }
        assertEquals(slots.length, assignedIds.size());
        assertEquals(0, resourceManager.fixedSlotReservationCount());
    }

    @Test
    void memberRemovedClearsInFlightFixedSlotReservations() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(workerAddress, 4);
        List<CompletableFuture<SlotAndWorkerProfile>> gates = new ArrayList<>();
        AtomicInteger sends = new AtomicInteger();
        StaleSnapshotResourceManager resourceManager =
                new StaleSnapshotResourceManager(gates, sends);
        ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, onlySlot);

        CompletableFuture<List<SlotProfile>> request =
                new ResourceRequestHandler(
                                401L,
                                Collections.singletonList(new ResourceProfile()),
                                workers,
                                resourceManager,
                                new RandomStrategy())
                        .request(Collections.emptyMap());

        assertEquals(1, sends.get());
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        assertEquals(1, resourceManager.fixedSlotReservationCount());

        resourceManager.releaseFixedSlotReservationsForWorker(workerAddress);
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
        assertEquals(0, resourceManager.fixedSlotReservationCount());

        WorkerProfile assigned =
                new WorkerProfile(
                        workerAddress,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        false,
                        new SlotProfile[] {onlySlot},
                        new SlotProfile[0],
                        Collections.emptyMap());
        gates.get(0).complete(new SlotAndWorkerProfile(assigned, onlySlot));

        assertEquals(Collections.singletonList(onlySlot), request.get(10, TimeUnit.SECONDS));
        assertEquals(0, resourceManager.fixedSlotReservationCount());
        assertFalse(resourceManager.isFixedSlotReserved(workerAddress, onlySlot.getSlotID()));
    }

    @Test
    void staleHeartbeatSnapshotRefreshesFromLiveWorkerBeforeFailingPreCheck() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile slot0 = slot(workerAddress, 0);
        SlotProfile slot1 = slot(workerAddress, 1);
        SlotProfile slot2 = slot(workerAddress, 2);
        // Stale master view after a delayed / mid-release heartbeat: only two slots look free.
        ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, slot0, slot1);
        AtomicInteger syncCalls = new AtomicInteger();
        AtomicInteger requestSends = new AtomicInteger();
        List<CompletableFuture<SlotAndWorkerProfile>> gates = new ArrayList<>();
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    WorkerProfile syncLiveWorkerProfile(Address worker) {
                        syncCalls.incrementAndGet();
                        // Live worker already released every slot from the previous job.
                        return new WorkerProfile(
                                workerAddress,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                false,
                                new SlotProfile[0],
                                new SlotProfile[] {slot0, slot1, slot2},
                                Collections.emptyMap());
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        if (!(operation instanceof RequestSlotOperation)) {
                            throw new UnsupportedOperationException(operation.getClass().getName());
                        }
                        requestSends.incrementAndGet();
                        CompletableFuture<SlotAndWorkerProfile> gate = new CompletableFuture<>();
                        gates.add(gate);
                        return completedGate(gate);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        List<CompletableFuture<List<SlotProfile>>> firstTwo = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            firstTwo.add(
                    new ResourceRequestHandler(
                                    600L + i,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers,
                                    resourceManager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap()));
        }

        assertEquals(2, requestSends.get());
        assertEquals(0, syncCalls.get());
        assertEquals(2, resourceManager.fixedSlotReservationCount());
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, 0));
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, 1));

        CompletableFuture<List<SlotProfile>> third =
                new ResourceRequestHandler(
                                602L,
                                Collections.singletonList(new ResourceProfile()),
                                workers,
                                resourceManager,
                                new RandomStrategy())
                        .request(Collections.emptyMap());

        assertEquals(1, syncCalls.get());
        assertEquals(3, requestSends.get());
        assertEquals(3, resourceManager.fixedSlotReservationCount());
        assertTrue(resourceManager.isFixedSlotReserved(workerAddress, 2));
        assertEquals(3, workers.get(workerAddress).getUnassignedSlots().length);

        gates.get(0).complete(new SlotAndWorkerProfile(workers.get(workerAddress), slot0));
        gates.get(1).complete(new SlotAndWorkerProfile(workers.get(workerAddress), slot1));
        gates.get(2).complete(new SlotAndWorkerProfile(workers.get(workerAddress), slot2));

        assertEquals(Collections.singletonList(slot0), firstTwo.get(0).get(10, TimeUnit.SECONDS));
        assertEquals(Collections.singletonList(slot1), firstTwo.get(1).get(10, TimeUnit.SECONDS));
        assertEquals(Collections.singletonList(slot2), third.get(10, TimeUnit.SECONDS));
        assertEquals(0, resourceManager.fixedSlotReservationCount());
    }

    @Test
    void liveShortageStillFailsAfterSyncWhenOnlyTwoFixedSlotsFree() throws Exception {
        Address workerAddress = new Address("localhost", 5801);
        SlotProfile slot0 = slot(workerAddress, 0);
        SlotProfile slot1 = slot(workerAddress, 1);
        ConcurrentMap<Address, WorkerProfile> workers = workers(workerAddress, slot0, slot1);
        AtomicInteger syncCalls = new AtomicInteger();
        AtomicInteger requestSends = new AtomicInteger();
        List<CompletableFuture<SlotAndWorkerProfile>> gates = new ArrayList<>();
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    WorkerProfile syncLiveWorkerProfile(Address worker) {
                        syncCalls.incrementAndGet();
                        // Live worker agrees with the cache: only two fixed slots exist.
                        return new WorkerProfile(
                                workerAddress,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                false,
                                new SlotProfile[0],
                                new SlotProfile[] {slot0, slot1},
                                Collections.emptyMap());
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        if (!(operation instanceof RequestSlotOperation)) {
                            throw new UnsupportedOperationException(operation.getClass().getName());
                        }
                        requestSends.incrementAndGet();
                        CompletableFuture<SlotAndWorkerProfile> gate = new CompletableFuture<>();
                        gates.add(gate);
                        return completedGate(gate);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            List<CompletableFuture<List<SlotProfile>>> firstTwo = new ArrayList<>();
            for (int i = 0; i < 2; i++) {
                firstTwo.add(
                        new ResourceRequestHandler(
                                        700L + i,
                                        Collections.singletonList(new ResourceProfile()),
                                        workers,
                                        resourceManager,
                                        new RandomStrategy())
                                .request(Collections.emptyMap()));
            }

            assertEquals(2, requestSends.get());
            assertEquals(2, resourceManager.fixedSlotReservationCount());

            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    new ResourceRequestHandler(
                                                    702L,
                                                    Collections.singletonList(
                                                            new ResourceProfile()),
                                                    workers,
                                                    resourceManager,
                                                    new RandomStrategy())
                                            .request(Collections.emptyMap())
                                            .get(10, TimeUnit.SECONDS));

            assertTrue(failure.getCause() instanceof NoEnoughResourceException);
            // One sync sweep for the whole handler, not one per exhausted attempt (MAX_RETRY_TIMES
            // == 3); no RequestSlotOperation for the third handler because every live free slot
            // stayed reserved by the first two.
            assertEquals(1, syncCalls.get());
            assertEquals(2, requestSends.get());
            assertEquals(2, resourceManager.fixedSlotReservationCount());

            gates.get(0).complete(new SlotAndWorkerProfile(workers.get(workerAddress), slot0));
            gates.get(1).complete(new SlotAndWorkerProfile(workers.get(workerAddress), slot1));
            assertEquals(
                    Collections.singletonList(slot0), firstTwo.get(0).get(10, TimeUnit.SECONDS));
            assertEquals(
                    Collections.singletonList(slot1), firstTwo.get(1).get(10, TimeUnit.SECONDS));
            assertEquals(0, resourceManager.fixedSlotReservationCount());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    void liveProfileRefreshRunsOncePerPreApplyRoundAcrossTaskGroups() throws Exception {
        Address workerA = new Address("localhost", 5801);
        Address workerB = new Address("localhost", 5802);
        SlotProfile slotA = slot(workerA, 0);
        SlotProfile slotB = slot(workerB, 0);
        // Both workers already have every fixed slot assigned: a genuine shortage.
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.putAll(workers(workerA, slotA));
        workers.putAll(workers(workerB, slotB));
        for (Address address : workers.keySet()) {
            WorkerProfile cached = workers.get(address);
            workers.put(
                    address,
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            cached.getUnassignedSlots(),
                            new SlotProfile[0],
                            Collections.emptyMap()));
        }
        AtomicInteger syncCalls = new AtomicInteger();
        AbstractResourceManager resourceManager =
                new AbstractResourceManager(null, new EngineConfig()) {
                    @Override
                    WorkerProfile syncLiveWorkerProfile(Address worker) {
                        syncCalls.incrementAndGet();
                        return workers.get(worker);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        resourceManager.beginWorkerProfileRefreshRound();
        try {
            // Four task-group requests in one pre-apply round, each retrying MAX_RETRY_TIMES.
            for (int i = 0; i < 4; i++) {
                final long jobId = 800L + i;
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        new ResourceRequestHandler(
                                                        jobId,
                                                        Collections.singletonList(
                                                                new ResourceProfile()),
                                                        workers,
                                                        resourceManager,
                                                        new RandomStrategy())
                                                .request(Collections.emptyMap())
                                                .get(10, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof NoEnoughResourceException);
            }
        } finally {
            resourceManager.endWorkerProfileRefreshRound();
            resourceManager.close();
        }

        // One sweep (one sync per worker) covers every task group and every retry.
        assertEquals(2, syncCalls.get());
        assertEquals(0, resourceManager.fixedSlotReservationCount());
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
            strings = {
                "provisionThrows",
                "failure",
                "null",
                "empty",
                "short",
                "nullElement",
                "surplus",
                "closed"
            })
    void dynamicWorkerProvisioningFailureRollsBackPartialAllocation(String scenario)
            throws Exception {
        Address address = new Address("localhost", 5801);
        ResourceProfile firstProfile = resource(1, 1);
        ResourceProfile secondProfile = resource(2, 2);
        ResourceProfile thirdProfile = resource(3, 3);
        SlotProfile first = new SlotProfile(address, 1, firstProfile, "sequence-1");
        SlotProfile second = new SlotProfile(address, 2, secondProfile, "sequence-2");
        SlotProfile third = new SlotProfile(address, 3, thirdProfile, "sequence-3");
        DynamicResourceManager manager = new DynamicResourceManager(first, second);
        manager.dynamicResult = new CompletableFuture<>();
        IllegalStateException provisionFailure = new IllegalStateException("findNewWorker failed");
        IllegalStateException applyFailure = new IllegalStateException("provisioning failed");
        if ("provisionThrows".equals(scenario)) {
            manager.findNewWorkerFailure = provisionFailure;
        }
        try {
            SlotProfile capacity = new SlotProfile(address, 10, resource(4, 4), "capacity");
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    114L,
                                    Arrays.asList(firstProfile, secondProfile, thirdProfile),
                                    workers(address, capacity),
                                    manager,
                                    new RandomStrategy(),
                                    1,
                                    0L,
                                    0L)
                            .request(Collections.emptyMap());
            List<SlotProfile> expected = new ArrayList<>();
            expected.add(first);
            if ("provisionThrows".equals(scenario)) {
                assertSame(provisionFailure, requestFailure(request).getCause());
                assertEquals(
                        Arrays.asList(secondProfile, thirdProfile),
                        manager.requestedDynamicResources);
                assertEquals(expected, manager.releasedSlots);
                return;
            }
            assertTrue(manager.dynamicRequestIssued.await(5, TimeUnit.SECONDS));
            assertEquals(
                    Arrays.asList(secondProfile, thirdProfile), manager.requestedDynamicResources);
            assertFalse(request.isDone());
            switch (scenario) {
                case "failure":
                    manager.dynamicResult.completeExceptionally(applyFailure);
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
            Throwable cause = requestFailure(request).getCause();
            if ("failure".equals(scenario)) {
                assertSame(applyFailure, cause);
            } else {
                assertInstanceOf(IllegalStateException.class, cause);
            }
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

    @Test
    void closeWinningFinalGrantCommitRollsBackOnceWithoutPublishingSuccess() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        CountDownLatch enteredFinalCommit = new CountDownLatch(1);
        CountDownLatch allowFinalCommit = new CountDownLatch(1);
        AtomicInteger commitDecisions = new AtomicInteger();
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, second) {
                    @Override
                    boolean tryCommitSlotAllocation(BooleanSupplier commitAction) {
                        commitDecisions.incrementAndGet();
                        enteredFinalCommit.countDown();
                        try {
                            assertTrue(allowFinalCommit.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                        return super.tryCommitSlotAllocation(commitAction);
                    }

                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        assertFalse(Thread.holdsLock(this));
                        return super.releaseResource(jobId, slotProfile);
                    }
                };
        ExecutorService rpcCompletionExecutor =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread thread = new Thread(r, "test-final-commit-race");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            assertTrue(manager.retryIssued.await(5, TimeUnit.SECONDS));
            assertEquals(0, manager.getPendingSlotRequestRetryCount());

            CompletableFuture<Void> completionTask =
                    CompletableFuture.runAsync(
                            () ->
                                    manager.retryResponse.complete(
                                            new SlotAndWorkerProfile(
                                                    workerProfile(
                                                            address,
                                                            Arrays.asList(first, second),
                                                            second),
                                                    second)),
                            rpcCompletionExecutor);

            assertTrue(enteredFinalCommit.await(5, TimeUnit.SECONDS));
            assertFalse(request.isDone());
            assertTrue(manager.releasedSlots.isEmpty());

            manager.close();
            allowFinalCommit.countDown();
            completionTask.get(5, TimeUnit.SECONDS);

            assertInstanceOf(IllegalStateException.class, requestFailure(request).getCause());
            assertEquals(1, commitDecisions.get());
            assertEquals(2, manager.releasedSlots.size());
            assertTrue(manager.releasedSlots.containsAll(Arrays.asList(first, second)));
            assertEquals(3, manager.requestCount.get());
        } finally {
            allowFinalCommit.countDown();
            manager.retryResponse.cancel(false);
            manager.close();
            rpcCompletionExecutor.shutdownNow();
            assertTrue(rpcCompletionExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void finalGrantPublicationRunsOutsideManagerLocks() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        PendingRetryResourceManager manager = new PendingRetryResourceManager(first, second);
        CountDownLatch enteredExternalCallback = new CountDownLatch(1);
        CountDownLatch allowExternalCallback = new CountDownLatch(1);
        ExecutorService rpcCompletionExecutor =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread thread = new Thread(r, "test-external-completion");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            CompletableFuture<List<SlotProfile>> observed =
                    request.whenComplete(
                            (slots, error) -> {
                                assertFalse(Thread.holdsLock(manager));
                                enteredExternalCallback.countDown();
                                try {
                                    assertTrue(allowExternalCallback.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(e);
                                }
                            });
            assertTrue(manager.retryIssued.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> completionTask =
                    CompletableFuture.runAsync(
                            () ->
                                    manager.retryResponse.complete(
                                            new SlotAndWorkerProfile(
                                                    workerProfile(
                                                            address,
                                                            Arrays.asList(first, second),
                                                            second),
                                                    second)),
                            rpcCompletionExecutor);

            assertTrue(enteredExternalCallback.await(5, TimeUnit.SECONDS));
            // close() acquires both manager and retrySchedulerLock; completing here proves neither
            // lock is held while publishing request completion.
            manager.close();
            allowExternalCallback.countDown();
            completionTask.get(5, TimeUnit.SECONDS);

            assertEquals(Arrays.asList(first, second), observed.get(5, TimeUnit.SECONDS));
            assertTrue(manager.releasedSlots.isEmpty());
        } finally {
            allowExternalCallback.countDown();
            manager.retryResponse.cancel(false);
            manager.close();
            rpcCompletionExecutor.shutdownNow();
            assertTrue(rpcCompletionExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void dynamicWorkerFallbackDoesNotBlockRetrySchedulerThread() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile dynamicallyAllocated = slot(address, 2);
        CountDownLatch provisionStarted = new CountDownLatch(1);
        CountDownLatch releaseProvision = new CountDownLatch(1);
        AtomicReference<Thread> retryThread = new AtomicReference<>();
        AtomicReference<Thread> provisionThread = new AtomicReference<>();
        DynamicResourceManager manager =
                new DynamicResourceManager(slot(address, 1), dynamicallyAllocated) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
                        super.scheduleSlotRequestRetry(
                                delayMillis,
                                () -> {
                                    retryThread.set(Thread.currentThread());
                                    retryTask.run();
                                },
                                onClosed);
                    }

                    @Override
                    protected void findNewWorker(
                            List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
                        super.findNewWorker(resourceProfiles, tagFilter);
                        provisionThread.set(Thread.currentThread());
                        provisionStarted.countDown();
                        try {
                            assertTrue(releaseProvision.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                };
        try {
            // Empty unassigned slots force every round to miss pre-check so the exhaustion round
            // completes inline on the retry-scheduler thread.
            ConcurrentMap<Address, WorkerProfile> emptyWorkers = workers(address);
            emptyWorkers.put(
                    address,
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[0],
                            Collections.emptyMap()));
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    117L,
                                    Collections.singletonList(new ResourceProfile()),
                                    emptyWorkers,
                                    manager,
                                    new RandomStrategy(),
                                    2,
                                    0L,
                                    0L)
                            .request(Collections.emptyMap());

            assertTrue(provisionStarted.await(5, TimeUnit.SECONDS));
            assertFalse(
                    "seatunnel-resource-manager-retry-scheduler"
                            .equals(provisionThread.get().getName()));
            assertNotSame(retryThread.get(), provisionThread.get());

            CountDownLatch siblingRetryRan = new CountDownLatch(1);
            manager.scheduleSlotRequestRetry(
                    0L,
                    siblingRetryRan::countDown,
                    error -> {
                        throw new AssertionError(error);
                    });
            assertTrue(
                    siblingRetryRan.await(5, TimeUnit.SECONDS),
                    "blocked dynamic worker provisioning must not stall other scheduled retries");

            releaseProvision.countDown();
            assertEquals(
                    Collections.singletonList(dynamicallyAllocated),
                    request.get(5, TimeUnit.SECONDS));
        } finally {
            releaseProvision.countDown();
            manager.close();
        }
    }

    @Test
    void blockingExternalCallbackOnExhaustedRetryDoesNotStallRetryScheduler() throws Exception {
        Address address = new Address("localhost", 5801);
        CountDownLatch allowFirstRetry = new CountDownLatch(1);
        AtomicInteger scheduledCount = new AtomicInteger();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
                        if (scheduledCount.incrementAndGet() == 1) {
                            super.scheduleSlotRequestRetry(
                                    delayMillis,
                                    () -> {
                                        try {
                                            assertTrue(allowFirstRetry.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new AssertionError(e);
                                        }
                                        retryTask.run();
                                    },
                                    onClosed);
                            return;
                        }
                        super.scheduleSlotRequestRetry(delayMillis, retryTask, onClosed);
                    }
                };
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch siblingRetryRan = new CountDownLatch(1);
        try {
            ConcurrentMap<Address, WorkerProfile> emptyWorkers = workers(address);
            emptyWorkers.put(
                    address,
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[0],
                            Collections.emptyMap()));
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    118L,
                                    Collections.singletonList(new ResourceProfile()),
                                    emptyWorkers,
                                    manager,
                                    new RandomStrategy(),
                                    2,
                                    0L,
                                    0L)
                            .request(Collections.emptyMap());
            AtomicReference<String> callbackThreadName = new AtomicReference<>();
            AtomicBoolean callbackUnblocked = new AtomicBoolean();
            CompletableFuture<List<SlotProfile>> observed =
                    request.whenComplete(
                            (slots, error) -> {
                                callbackThreadName.set(Thread.currentThread().getName());
                                callbackEntered.countDown();
                                try {
                                    callbackUnblocked.set(
                                            siblingRetryRan.await(5, TimeUnit.SECONDS));
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
            allowFirstRetry.countDown();

            assertTrue(callbackEntered.await(5, TimeUnit.SECONDS));
            assertFalse(
                    "seatunnel-resource-manager-retry-scheduler".equals(callbackThreadName.get()));
            manager.scheduleSlotRequestRetry(
                    0L,
                    siblingRetryRan::countDown,
                    error -> {
                        throw new AssertionError(error);
                    });
            assertTrue(
                    siblingRetryRan.await(5, TimeUnit.SECONDS),
                    "blocking external callback must not stall the shared retry scheduler");
            requestFailure(observed);
            assertTrue(callbackUnblocked.get());
        } finally {
            allowFirstRetry.countDown();
            siblingRetryRan.countDown();
            manager.close();
        }
    }

    @Test
    void cancellingHandlerFutureBeforeCompletionReleasesOrphanedSlotsWithRetry() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        CountDownLatch allReleased = new CountDownLatch(2);
        AtomicInteger secondReleaseAttempts = new AtomicInteger();
        List<Long> releaseJobIds = Collections.synchronizedList(new ArrayList<>());
        PendingRetryResourceManager manager =
                new PendingRetryResourceManager(first, second) {
                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        releaseJobIds.add(jobId);
                        if (slotProfile == second && secondReleaseAttempts.incrementAndGet() == 1) {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException("transient release error"));
                            return failed;
                        }
                        super.releaseResource(jobId, slotProfile);
                        allReleased.countDown();
                        return CompletableFuture.completedFuture(null);
                    }
                };
        try {
            CompletableFuture<List<SlotProfile>> request = requestTwoSlots(address, manager);
            assertTrue(manager.retryIssued.await(5, TimeUnit.SECONDS));
            assertTrue(request.cancel(false));

            manager.retryResponse.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Arrays.asList(first, second), second), second));

            assertTrue(allReleased.await(5, TimeUnit.SECONDS));
            assertTrue(request.isCancelled());
            assertEquals(2, secondReleaseAttempts.get());
            assertEquals(2, manager.releasedSlots.size());
            assertTrue(manager.releasedSlots.containsAll(Arrays.asList(first, second)));
            assertTrue(releaseJobIds.stream().allMatch(id -> id == 100L));
        } finally {
            manager.retryResponse.cancel(false);
            manager.close();
        }
    }

    @Test
    void cancellingApplyResourceFutureReleasesOrphanedSlotWithRetry() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile slot = slot(address, 1);
        CountDownLatch released = new CountDownLatch(1);
        AtomicInteger releaseAttempts = new AtomicInteger();
        AtomicReference<Long> releasedJobId = new AtomicReference<>();
        HeldRetryResourceManager manager =
                new HeldRetryResourceManager() {
                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        releasedJobId.set(jobId);
                        if (releaseAttempts.incrementAndGet() == 1) {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(
                                    new IllegalStateException("transient release error"));
                            return failed;
                        }
                        super.releaseResource(jobId, slotProfile);
                        released.countDown();
                        return CompletableFuture.completedFuture(null);
                    }
                };
        try {
            manager.registerWorker.put(
                    address, workerProfile(address, Collections.singletonList(slot), null));
            CompletableFuture<SlotProfile> request =
                    manager.applyResource(201L, new ResourceProfile(), Collections.emptyMap());
            assertTrue(request.cancel(false));

            manager.firstAttemptFuture.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Collections.singletonList(slot), slot), slot));

            assertTrue(released.await(5, TimeUnit.SECONDS));
            assertTrue(request.isCancelled());
            assertEquals(2, releaseAttempts.get());
            assertEquals(201L, releasedJobId.get().longValue());
            assertEquals(Collections.singletonList(slot), manager.releasedSlots);
        } finally {
            manager.firstAttemptFuture.cancel(false);
            manager.close();
        }

        AbstractResourceManager emptyResultManager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    public CompletableFuture<List<SlotProfile>> applyResources(
                            long jobId,
                            List<ResourceProfile> resourceProfiles,
                            Map<String, String> tagFilter) {
                        return CompletableFuture.completedFuture(Collections.emptyList());
                    }
                };
        try {
            CompletableFuture<SlotProfile> emptyFuture =
                    emptyResultManager.applyResource(
                            202L, new ResourceProfile(), Collections.emptyMap());
            requestFailure(emptyFuture);
        } finally {
            emptyResultManager.close();
        }
    }

    @Test
    void mutatingTagFilterAfterApplyResourcesDoesNotAffectRetries() throws Exception {
        Address batchAddress = new Address("localhost", 5801);
        Address streamAddress = new Address("localhost", 5802);
        SlotProfile batchSlot = slot(batchAddress, 1);
        SlotProfile streamSlot = slot(streamAddress, 2);
        Map<String, String> mutableTags = new HashMap<>();
        mutableTags.put("pool", "batch");
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        AtomicReference<Address> requestedAddress = new AtomicReference<>();
        HeldRetryResourceManager manager =
                new HeldRetryResourceManager() {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delay, Runnable retry, Consumer<Throwable> onClosed) {
                        scheduled.set(retry);
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        requestedAddress.set(address);
                        return super.sendToMember(operation, address);
                    }
                };
        try {
            manager.registerWorker.put(
                    batchAddress,
                    new WorkerProfile(
                            batchAddress,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[] {batchSlot},
                            new SlotProfile[0],
                            Collections.singletonMap("pool", "batch")));
            manager.registerWorker.put(
                    streamAddress,
                    new WorkerProfile(
                            streamAddress,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[] {streamSlot},
                            Collections.singletonMap("pool", "stream")));

            CompletableFuture<SlotProfile> request =
                    manager.applyResource(203L, new ResourceProfile(), mutableTags);
            // Mutate caller map after request submission; retry must still use original "batch"
            // tag.
            mutableTags.put("pool", "stream");

            WorkerProfile updatedBatch =
                    new WorkerProfile(
                            batchAddress,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            new SlotProfile[0],
                            new SlotProfile[] {batchSlot},
                            Collections.singletonMap("pool", "batch"));
            manager.registerWorker.put(batchAddress, updatedBatch);
            scheduled.get().run();

            assertEquals(batchAddress, requestedAddress.get());
            manager.firstAttemptFuture.complete(new SlotAndWorkerProfile(updatedBatch, batchSlot));
            assertSame(batchSlot, request.get(5, TimeUnit.SECONDS));
        } finally {
            manager.firstAttemptFuture.cancel(false);
            manager.close();
        }
    }

    @Test
    void closingManagerAfterFixedSlotReservationReleasesLeaseAndRollsBack() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile first = slot(address, 1);
        SlotProfile second = slot(address, 2);
        CompletableFuture<SlotAndWorkerProfile> firstRpc = new CompletableFuture<>();
        AtomicInteger sends = new AtomicInteger();
        List<SlotProfile> released = Collections.synchronizedList(new ArrayList<>());
        AtomicInteger reserveCount = new AtomicInteger();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    FixedSlotReservations.FixedSlotReservation reserveFixedSlot(
                            WorkerProfile worker, ResourceProfile required) {
                        FixedSlotReservations.FixedSlotReservation reservation =
                                super.reserveFixedSlot(worker, required);
                        if (reserveCount.incrementAndGet() == 2) {
                            // Close right after reserving the second fixed slot, before
                            // singleResourceRequestToMember checks isRunning().
                            close();
                        }
                        return reservation;
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        sends.incrementAndGet();
                        return completedGate(firstRpc);
                    }

                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        released.add(slotProfile);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    204L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(address, first, second),
                                    manager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap());

            // Second reservation was dropped immediately when checkRunning() failed; first RPC is
            // still in flight so the request waits before rolling back.
            assertEquals(1, sends.get());
            assertTrue(manager.isFixedSlotReserved(address, first.getSlotID()));
            assertFalse(manager.isFixedSlotReserved(address, second.getSlotID()));
            assertEquals(1, manager.fixedSlotReservationCount());
            assertFalse(request.isDone());

            firstRpc.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Arrays.asList(first, second), first), first));
            NoEnoughResourceException failure = requestFailure(request);
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertEquals(Collections.singletonList(first), released);
            assertEquals(0, manager.fixedSlotReservationCount());
        } finally {
            firstRpc.cancel(false);
            manager.close();
        }
    }

    @Test
    void heartbeatFailureAfterAcknowledgedSlotRollsBackSlotAndReleasesFixedReservation()
            throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile slot = slot(address, 1);
        AtomicInteger sends = new AtomicInteger();
        List<SlotProfile> released = Collections.synchronizedList(new ArrayList<>());
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        sends.incrementAndGet();
                        WorkerProfile worker =
                                workerProfile(address, Collections.singletonList(slot), slot);
                        return completed(new SlotAndWorkerProfile(worker, slot));
                    }

                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        released.add(slotProfile);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {
                        throw new IllegalStateException("heartbeat boom");
                    }
                };

        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    205L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address, slot),
                                    manager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap());

            NoEnoughResourceException failure = requestFailure(request);
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertEquals(1, sends.get());
            assertEquals(Collections.singletonList(slot), released);
            assertEquals(0, manager.fixedSlotReservationCount());
            assertFalse(manager.isFixedSlotReserved(address, slot.getSlotID()));
        } finally {
            manager.close();
        }
    }

    @Test
    void liveProfileRefreshFailureWaitsForInFlightRpcAndReleasesReservationAndSlot()
            throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(address, 1);
        CompletableFuture<SlotAndWorkerProfile> firstRpc = new CompletableFuture<>();
        List<SlotProfile> released = Collections.synchronizedList(new ArrayList<>());
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    WorkerProfile syncLiveWorkerProfile(Address worker) {
                        throw new IllegalStateException("live sync boom");
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        return completedGate(firstRpc);
                    }

                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile slotProfile) {
                        released.add(slotProfile);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    206L,
                                    Arrays.asList(new ResourceProfile(), new ResourceProfile()),
                                    workers(address, onlySlot),
                                    manager,
                                    new RandomStrategy())
                            .request(Collections.emptyMap());

            // Index 0 sent an RPC while index 1 failed inside live-profile refresh; the handler
            // must wait for index 0's in-flight RPC before rolling back.
            assertTrue(manager.isFixedSlotReserved(address, onlySlot.getSlotID()));
            assertFalse(request.isDone());

            firstRpc.complete(
                    new SlotAndWorkerProfile(
                            workerProfile(address, Collections.singletonList(onlySlot), onlySlot),
                            onlySlot));
            NoEnoughResourceException failure = requestFailure(request);
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertEquals(Collections.singletonList(onlySlot), released);
            assertEquals(0, manager.fixedSlotReservationCount());
        } finally {
            firstRpc.cancel(false);
            manager.close();
        }
    }

    @Test
    void asyncRetryReleasesFixedSlotReservationDuringBackoffAndReacquiresSlot() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(address, 1);
        AtomicInteger sends = new AtomicInteger();
        AtomicReference<Runnable> scheduledRetry = new AtomicReference<>();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    void scheduleSlotRequestRetry(
                            long delayMillis, Runnable retryTask, Consumer<Throwable> onClosed) {
                        scheduledRetry.set(retryTask);
                    }

                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        int attempt = sends.incrementAndGet();
                        SlotProfile assigned = attempt == 1 ? null : onlySlot;
                        WorkerProfile worker =
                                workerProfile(
                                        address, Collections.singletonList(onlySlot), assigned);
                        return completed(new SlotAndWorkerProfile(worker, assigned));
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    207L,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address, onlySlot),
                                    manager,
                                    new RandomStrategy(),
                                    3,
                                    50L,
                                    1000L)
                            .request(Collections.emptyMap());

            assertEquals(1, sends.get());
            assertNotNull(scheduledRetry.get());
            assertEquals(0, manager.fixedSlotReservationCount());
            assertFalse(manager.isFixedSlotReserved(address, onlySlot.getSlotID()));

            scheduledRetry.get().run();
            assertEquals(Collections.singletonList(onlySlot), request.get(5, TimeUnit.SECONDS));
            assertEquals(2, sends.get());
            assertEquals(0, manager.fixedSlotReservationCount());
        } finally {
            manager.close();
        }
    }

    @Test
    void jobScopedSlotAllocationStrategyReceivesJobIdAcrossAsyncRetries() throws Exception {
        Address address = new Address("localhost", 5801);
        SlotProfile onlySlot = slot(address, 1);
        long expectedJobId = 208L;
        List<Long> observedJobIds = Collections.synchronizedList(new ArrayList<>());
        SlotAllocationStrategy strategy =
                new SlotAllocationStrategy() {
                    @Override
                    public Optional<WorkerProfile> selectWorker(
                            List<WorkerProfile> availableWorkers) {
                        throw new AssertionError(
                                "Expected job-scoped selectWorker(workers, jobId)");
                    }

                    @Override
                    public Optional<WorkerProfile> selectWorker(
                            List<WorkerProfile> availableWorkers, long jobId) {
                        observedJobIds.add(jobId);
                        return availableWorkers.stream().findFirst();
                    }
                };
        AtomicInteger sends = new AtomicInteger();
        AbstractResourceManager manager =
                new AbstractResourceManager(null, isolatedEngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address target) {
                        int attempt = sends.incrementAndGet();
                        SlotProfile assigned = attempt == 1 ? null : onlySlot;
                        WorkerProfile worker =
                                workerProfile(
                                        address, Collections.singletonList(onlySlot), assigned);
                        return completed(new SlotAndWorkerProfile(worker, assigned));
                    }

                    @Override
                    public void heartbeat(WorkerProfile workerProfile) {}
                };

        try {
            CompletableFuture<List<SlotProfile>> request =
                    new ResourceRequestHandler(
                                    expectedJobId,
                                    Collections.singletonList(new ResourceProfile()),
                                    workers(address, onlySlot),
                                    manager,
                                    strategy,
                                    3,
                                    5L,
                                    20L)
                            .request(Collections.emptyMap());

            assertEquals(Collections.singletonList(onlySlot), request.get(5, TimeUnit.SECONDS));
            assertEquals(Arrays.asList(expectedJobId, expectedJobId), observedJobIds);
            assertEquals(0, manager.fixedSlotReservationCount());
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
        private final List<SlotProfile> releasedSlots =
                Collections.synchronizedList(new ArrayList<>());
        private final CountDownLatch dynamicRequestIssued = new CountDownLatch(1);
        private CompletableFuture<List<SlotProfile>> dynamicResult;
        private volatile RuntimeException findNewWorkerFailure;
        private volatile List<ResourceProfile> requestedDynamicResources = Collections.emptyList();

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
            if (findNewWorkerFailure != null) {
                throw findNewWorkerFailure;
            }
        }

        @Override
        public CompletableFuture<List<SlotProfile>> applyResources(
                long jobId, List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
            dynamicRequestIssued.countDown();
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

    @SuppressWarnings("unchecked")
    private static <E> CompletableFuture<E> completedGate(
            CompletableFuture<SlotAndWorkerProfile> gate) {
        return (CompletableFuture<E>) gate;
    }

    /**
     * Allocates the lowest free slot id at send time, the way {@code DefaultSlotService} does on
     * the worker, and lets the test complete those responses out of order.
     */
    private static final class WorkerSideAllocatingResourceManager extends AbstractResourceManager {
        private final SlotProfile[] slots;
        private final List<PendingWorkerAllocation> pending;
        private final Set<Integer> allocatedIds = new HashSet<>();

        private WorkerSideAllocatingResourceManager(
                SlotProfile[] slots, List<PendingWorkerAllocation> pending) {
            super(null, new EngineConfig());
            this.slots = slots;
            this.pending = pending;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            SlotProfile chosen;
            synchronized (this) {
                chosen = null;
                for (SlotProfile slot : slots) {
                    if (allocatedIds.contains(slot.getSlotID())) {
                        continue;
                    }
                    if (chosen == null || slot.getSlotID() < chosen.getSlotID()) {
                        chosen = slot;
                    }
                }
                if (chosen != null) {
                    allocatedIds.add(chosen.getSlotID());
                }
            }
            CompletableFuture<SlotAndWorkerProfile> gate = new CompletableFuture<>();
            pending.add(new PendingWorkerAllocation(gate, chosen, address, slots));
            return completedGate(gate);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {}
    }

    private static final class PendingWorkerAllocation {
        private final CompletableFuture<SlotAndWorkerProfile> gate;
        private final SlotProfile allocated;
        private final Address address;
        private final SlotProfile[] slots;

        private PendingWorkerAllocation(
                CompletableFuture<SlotAndWorkerProfile> gate,
                SlotProfile allocated,
                Address address,
                SlotProfile[] slots) {
            this.gate = gate;
            this.allocated = allocated;
            this.address = address;
            this.slots = slots;
        }

        private void complete() {
            List<SlotProfile> unassigned = new ArrayList<>();
            for (SlotProfile slot : slots) {
                if (allocated == null || slot.getSlotID() != allocated.getSlotID()) {
                    unassigned.add(slot);
                }
            }
            WorkerProfile worker =
                    new WorkerProfile(
                            address,
                            new ResourceProfile(),
                            new ResourceProfile(),
                            false,
                            allocated == null ? new SlotProfile[0] : new SlotProfile[] {allocated},
                            unassigned.toArray(new SlotProfile[0]),
                            Collections.emptyMap());
            gate.complete(new SlotAndWorkerProfile(worker, allocated));
        }
    }

    private static final class StaleSnapshotResourceManager extends AbstractResourceManager {
        private final List<CompletableFuture<SlotAndWorkerProfile>> gates;
        private final AtomicInteger sends;

        private StaleSnapshotResourceManager(
                List<CompletableFuture<SlotAndWorkerProfile>> gates, AtomicInteger sends) {
            super(null, new EngineConfig());
            this.gates = gates;
            this.sends = sends;
        }

        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            sends.incrementAndGet();
            CompletableFuture<SlotAndWorkerProfile> gate = new CompletableFuture<>();
            gates.add(gate);
            return completedGate(gate);
        }

        @Override
        public void heartbeat(WorkerProfile workerProfile) {
            // Leave the original snapshot in place so later handlers still see every slot as free.
        }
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
