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
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.ApplicationOptions;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ConfirmSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotReleaseUpdate;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotRequestId;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;
import org.apache.seatunnel.engine.server.service.slot.SlotAndWorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class ResourceManagerTest extends AbstractSeaTunnelServerTest<ResourceManagerTest> {

    private ResourceManager resourceManager;

    private final long jobId = 5;

    @BeforeAll
    public void before() {
        super.before();
        resourceManager = server.getCoordinatorService().getResourceManager();
        server.getSlotService();
    }

    @Test
    void processSlotKeepsItsHeapRequestAndPermissionLimitAcrossSerialization() {
        var codec = nodeEngine.getSerializationService();
        var resources = new ResourceProfile();
        JobRunIdentity run = new JobRunIdentity(1L, UUID.randomUUID());
        String requestId = SlotRequestId.namespace(UUID.randomUUID()) + UUID.randomUUID() + ":0";
        RequestSlotOperation request =
                new RequestSlotOperation(jobId, resources, requestId, run, 2048);
        RequestSlotOperation restoredRequest = codec.toObject(codec.toData(request));
        Assertions.assertEquals(
                run, ReflectionUtils.getField(restoredRequest, "run").orElseThrow());
        Assertions.assertEquals(
                2048, ReflectionUtils.getField(restoredRequest, "requestedHeapMb").orElseThrow());
        var worker = server.getSlotService().getWorkerProfile();
        worker.setAttributes(Collections.singletonMap("team", "ingest"));
        worker.setProcessCapacity(1, Set.of(), Set.of(), null);
        worker.setProcessHeapLimitMb(4096);
        worker.setNewJobHeapLimitMb(256);
        worker.markUnclaimed(1);
        String sequence =
                SlotRequestId.allocation(nodeEngine.getLocalMember().getUuid(), requestId);
        SlotProfile grant = new SlotProfile(worker.getAddress(), 1, resources, sequence, 15000L);
        grant.assign(jobId);
        SlotAndWorkerProfile response =
                codec.toObject(codec.toData(new SlotAndWorkerProfile(worker, grant)));
        Assertions.assertEquals(4096, response.getWorkerProfile().processHeapLimitMb());
        Assertions.assertTrue(response.getWorkerProfile().isUnclaimed(1));
        Assertions.assertNotNull(response.getWorkerProfile().processRejection(jobId, 512));
        Assertions.assertNull(response.getWorkerProfile().processRejection(jobId, 192));
        Assertions.assertEquals(
                Collections.singletonMap("available", "1"),
                response.getWorkerProfile().processSummary());
        Assertions.assertEquals(
                worker.getAttributes(), response.getWorkerProfile().getAttributes());
        Assertions.assertEquals(grant, response.getSlotProfile());
        Assertions.assertEquals(15000L, response.getSlotProfile().getLeaseHardLimitMillis());

        SlotProfile thread = new SlotProfile(worker.getAddress(), 1, resources, sequence);
        Assertions.assertEquals(ResourceDataSerializerHook.SLOT_PROFILE_TYPE, thread.getClassId());
        SlotProfile restored = codec.toObject(codec.toData(thread));
        Assertions.assertEquals(0L, restored.getLeaseHardLimitMillis());
        Assertions.assertEquals(
                ResourceDataSerializerHook.REQUEST_SLOT_TYPE,
                new RequestSlotOperation(jobId, resources).getClassId());
    }

    @Test
    void workerTagsCannotChangeAdmissionOrSlotOwnershipAcrossSerialization() {
        var codec = nodeEngine.getSerializationService();
        var worker = server.getSlotService().getWorkerProfile();
        UUID member = nodeEngine.getLocalMember().getUuid();
        String prefix = "__seatunnel.process.v1.";
        String available = prefix + "available";
        Map<String, String> tags =
                Map.of(
                        "team",
                        "ingest",
                        available,
                        "0",
                        prefix + "tag." + available,
                        "second tag",
                        prefix + "workerId",
                        "team-worker",
                        prefix + "unclaimed.2",
                        "true",
                        prefix + jobId,
                        "false");
        worker.setAttributes(tags);
        WorkerProfile thread = codec.toObject(codec.toData(worker));
        Assertions.assertEquals(tags, thread.getAttributes());
        Assertions.assertFalse(thread.supportsProcessAdmission());
        Assertions.assertTrue(thread.isSnapshotOf(member));

        thread.setProcessCapacity(1, Set.of(), Set.of(), null);
        thread.recordSnapshot(member.toString(), 2L);
        thread.markUnclaimed(1);
        WorkerProfile process = codec.toObject(codec.toData(thread));
        Assertions.assertEquals(tags, process.getAttributes());
        Assertions.assertTrue(process.supportsProcessAdmission());
        Assertions.assertTrue(process.accepts(jobId));
        Assertions.assertTrue(process.isSnapshotOf(member));
        Assertions.assertTrue(process.isUnclaimed(1));
        Assertions.assertFalse(process.isUnclaimed(2));
    }

    @Test
    void delayedReleaseSnapshotCannotReviveAReleasedSlot() throws Exception {
        var slots = server.getSlotService();
        var codec = nodeEngine.getSerializationService();
        var resources = new ResourceProfile(CPU.of(0), Memory.of(100));
        SlotProfile first = slots.requestSlot(jobId, resources).getSlotProfile();
        SlotProfile second = slots.requestSlot(jobId, resources).getSlotProfile();
        StandaloneResourceManager master =
                new StandaloneResourceManager(nodeEngine, new EngineConfig());
        try {
            master.registerWorker.put(nodeEngine.getThisAddress(), slots.getWorkerProfile());
            slots.releaseSlot(jobId, first);
            var delayed = codec.toData(slots.getWorkerProfile());
            var assignedSnapshot = codec.toData(second);
            slots.releaseSlot(jobId, second);
            Assertions.assertEquals(
                    assignedSnapshot,
                    codec.toData(second),
                    "Returning a slot must not mutate a previously published local grant");
            WorkerProfile current = codec.toObject(codec.toData(slots.getWorkerProfile()));
            master.heartbeat(current);
            Assertions.assertFalse(master.slotActiveCheck(second));
            master.heartbeat(codec.toObject(delayed));
            Assertions.assertFalse(
                    master.slotActiveCheck(second),
                    "An older release reply must not undo the later release");
        } finally {
            master.close();
        }
    }

    @Test
    void heartbeatReclaimsOnlyTheAbandonedGrantAfterRecordingItsReleaseFailed() {
        Address address = nodeEngine.getThisAddress();
        UUID member = nodeEngine.getLocalMember().getUuid();
        NodeEngine node = mock(NodeEngine.class, RETURNS_DEEP_STUBS);
        when(node.getLocalMember()).thenReturn(nodeEngine.getLocalMember());
        when(node.getClusterService()).thenReturn(nodeEngine.getClusterService());
        when(node.getThisAddress()).thenReturn(address);
        when(node.getMasterAddress()).thenReturn(address);
        IMap<UUID, List<SlotProfile>> pending = mock(IMap.class);
        when(node.getHazelcastInstance()
                        .<UUID, List<SlotProfile>>getMap("engine_pendingSlotReleases"))
                .thenReturn(pending);
        when(pending.submitToKey(eq(member), any(SlotReleaseUpdate.class)))
                .thenThrow(new IllegalStateException("Release record unavailable"))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(pending.getAsync(member)).thenReturn(CompletableFuture.completedFuture(List.of()));

        WorkerProfile afterRelease = new WorkerProfile(address);
        afterRelease.setProcessCapacity(0, Set.of(jobId), Set.of(jobId), null);
        afterRelease.recordSnapshot(member.toString(), 2L);
        List<SlotProfile> released = new ArrayList<>();
        StandaloneResourceManager manager =
                new StandaloneResourceManager(node, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(Operation op, Address target) {
                        Assertions.assertTrue(op instanceof ReleaseSlotOperation);
                        released.add(
                                (SlotProfile)
                                        ReflectionUtils.getField(op, "slotProfile").orElseThrow());
                        return CompletableFuture.completedFuture((E) afterRelease);
                    }
                };
        try {
            ProcessSlotRequests requests = manager.processSlots();
            String prefix = requests.prefix(UUID.randomUUID().toString());
            SlotProfile[] slots = new SlotProfile[3];
            for (int i = 0; i < slots.length; i++) {
                String sequence = SlotRequestId.allocation(member, prefix + ":" + i);
                slots[i] = new SlotProfile(address, i, new ResourceProfile(), sequence, 15000L);
                slots[i].assign(jobId);
            }
            WorkerProfile worker = new WorkerProfile(address);
            worker.setProcessCapacity(0, Set.of(jobId), Set.of(jobId), null);
            worker.recordSnapshot(member.toString(), 1L);
            worker.setAssignedSlots(slots);
            worker.markUnclaimed(0);
            worker.markUnclaimed(1);
            afterRelease.setAssignedSlots(new SlotProfile[] {slots[1], slots[2]});
            afterRelease.markUnclaimed(1);
            // The sibling grant is still reserved. Slot 2 has already been consumed by deployment.
            requests.begin(prefix);
            requests.finish(prefix, List.of(slots[0], slots[1]));

            Assertions.assertThrows(
                    ExecutionException.class,
                    () -> manager.releaseResource(jobId, slots[0]).get(5, TimeUnit.SECONDS));
            Assertions.assertTrue(released.isEmpty(), "The release intent must precede the RPC");
            manager.onWorkerHeartbeat(worker);
            Assertions.assertEquals(List.of(slots[0]), released);
            Assertions.assertEquals(List.of(slots[1], slots[2]), manager.getAssignedSlots(null));
        } finally {
            manager.close();
        }
    }

    @Test
    void closingManagerReleasesPartialAllocationAfterTheRealSlotReplyArrives() throws Exception {
        var slots = server.getSlotService();
        long requestJob =
                nodeEngine.getHazelcastInstance().getFlakeIdGenerator("slot-test").newId();
        int initiallyAssigned = slots.getWorkerProfile().getAssignedSlots().length;
        CompletableFuture<Void> deliver = new CompletableFuture<>();
        CompletableFuture<SlotProfile> granted = new CompletableFuture<>();
        AbstractResourceManager manager =
                new AbstractResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        CompletableFuture<E> reply = super.sendToMember(operation, address);
                        if (!(operation instanceof RequestSlotOperation)) {
                            return reply;
                        }
                        return new CompletableFuture<>(
                                reply.thenCompose(
                                        value -> {
                                            SlotProfile slot =
                                                    ((SlotAndWorkerProfile) value).getSlotProfile();
                                            if (slot == null) {
                                                return CompletableFuture.completedFuture(value);
                                            }
                                            granted.complete(slot);
                                            return deliver.thenApply(ignored -> value);
                                        }));
                    }
                };
        manager.registerWorker.put(nodeEngine.getThisAddress(), slots.getWorkerProfile());

        ResourceProfile small = new ResourceProfile(CPU.of(0), Memory.of(1));
        ResourceProfile tooLarge = new ResourceProfile(CPU.of(Integer.MAX_VALUE), Memory.of(1));
        CompletableFuture<List<SlotProfile>> request =
                manager.applyResources(requestJob, List.of(small, tooLarge), null);
        try {
            SlotProfile late = granted.get(15, TimeUnit.SECONDS);
            Assertions.assertEquals(requestJob, late.getOwnerJobID());
            Assertions.assertEquals(
                    initiallyAssigned + 1, slots.getWorkerProfile().getAssignedSlots().length);
            manager.close();
            Assertions.assertFalse(request.isDone(), "Rollback must wait for the in-flight grant");

            deliver.complete(null);
            Assertions.assertThrows(
                    ExecutionException.class, () -> request.get(15, TimeUnit.SECONDS));
            Assertions.assertEquals(
                    initiallyAssigned, slots.getWorkerProfile().getAssignedSlots().length);

            SlotProfile replacement = slots.requestSlot(requestJob, small).getSlotProfile();
            Assertions.assertNotNull(replacement);
            try {
                Assertions.assertNotEquals(late.getSequence(), replacement.getSequence());
                Assertions.assertThrows(
                        WrongTargetSlotException.class, () -> slots.releaseSlot(requestJob, late));
                Assertions.assertTrue(
                        Arrays.asList(slots.getWorkerProfile().getAssignedSlots())
                                .contains(replacement));
            } finally {
                slots.releaseSlot(requestJob, replacement);
            }
            Assertions.assertEquals(
                    initiallyAssigned, slots.getWorkerProfile().getAssignedSlots().length);
        } finally {
            deliver.complete(null);
            manager.close();
            SlotProfile late = granted.getNow(null);
            if (late != null
                    && Arrays.asList(slots.getWorkerProfile().getAssignedSlots()).contains(late)) {
                slots.releaseSlot(requestJob, late);
            }
        }
    }

    @Test
    public void testHaveWorkerWhenUseHybridDeployment() {
        Assertions.assertEquals(1, resourceManager.workerCount(null));
    }

    @Test
    void testFactorySelectsStandaloneWithoutApplicationDependencies() {
        ResourceManager manager =
                new ResourceManagerFactory().createResourceManager(nodeEngine, new EngineConfig());
        try {
            Assertions.assertEquals(StandaloneResourceManager.class, manager.getClass());
            manager.init();
            Assertions.assertEquals(1, manager.workerCount(Collections.emptyMap()));
        } finally {
            manager.close();
        }
    }

    @Test
    void testApplicationFactoryUsesInjectedDriverAndClosesResourcesOnlyOnce() throws Exception {
        ApplicationSpecification specification = applicationSpecification(DeployType.KUBERNETES);
        ResourceManagerDriver<ResourceID> driver = mock(ResourceManagerDriver.class);
        ResourceID worker = new ResourceID("test-worker");
        when(driver.requestWorker(specification.getWorkerSpecification()))
                .thenReturn(CompletableFuture.completedFuture(worker));
        when(driver.releaseWorker(worker)).thenReturn(CompletableFuture.completedFuture(null));
        ResourceManager manager =
                new ResourceManagerFactory(
                                DeployType.KUBERNETES, "test-application", specification, driver)
                        .createResourceManager(nodeEngine, new EngineConfig());
        try {
            Assertions.assertEquals(ApplicationResourceManager.class, manager.getClass());
            verifyNoInteractions(driver);
            manager.init();
            ((ApplicationResourceManager<?>) manager).awaitWorkerRegistration();
            verify(driver, times(1)).initialize(any(), any(), any(), any());
            verify(driver, times(1)).requestWorker(specification.getWorkerSpecification());
        } finally {
            manager.close();
            manager.close();
        }
        verify(driver, times(1)).releaseWorker(worker);
        verify(driver, times(1)).close();
        Assertions.assertThrows(IllegalStateException.class, manager::init);
    }

    @Test
    void testApplicationFactoryRejectsIncompleteDependencies() {
        ResourceManagerFactory incomplete =
                new ResourceManagerFactory(DeployType.KUBERNETES, null, null, null);
        Assertions.assertThrows(
                IllegalStateException.class,
                () -> incomplete.createResourceManager(nodeEngine, new EngineConfig()));
        Assertions.assertThrows(
                UnsupportedDeployTypeException.class,
                () ->
                        new ResourceManagerFactory(null, null, null, null)
                                .createResourceManager(nodeEngine, new EngineConfig()));
    }

    @Test
    void testHandlerAndExecutorsAreAvailableDuringInitializationAndAddressIsReadFromNode()
            throws Exception {
        NodeEngine node = mock(NodeEngine.class);
        when(node.getThisAddress()).thenReturn(new Address("127.0.0.1", 5801));
        ResourceManagerDriver<ResourceID> driver = mock(ResourceManagerDriver.class);
        AtomicReference<Supplier<String>> address = new AtomicReference<>();
        AtomicReference<ScheduledExecutorService> mainThreadExecutor = new AtomicReference<>();
        AtomicReference<ExecutorService> ioExecutor = new AtomicReference<>();
        IllegalStateException cause = new IllegalStateException("driver initialization failed");
        doAnswer(
                        invocation -> {
                            address.set(invocation.getArgument(3));
                            mainThreadExecutor.set(invocation.getArgument(1));
                            ioExecutor.set(invocation.getArgument(2));
                            ResourceEventHandler<ResourceID> events = invocation.getArgument(0);
                            events.onError(cause);
                            return null;
                        })
                .when(driver)
                .initialize(any(), any(), any(), any());
        doAnswer(
                        invocation -> {
                            Assertions.assertFalse(mainThreadExecutor.get().isShutdown());
                            Assertions.assertFalse(ioExecutor.get().isShutdown());
                            return null;
                        })
                .when(driver)
                .close();
        ApplicationResourceManager<ResourceID> manager =
                new ApplicationResourceManager<ResourceID>(
                        node,
                        new EngineConfig(),
                        "test-application",
                        applicationSpecification(DeployType.KUBERNETES),
                        driver) {
                    @Override
                    protected void syncExistingWorkerProfiles() {}
                };
        try {
            manager.init();
            Assertions.assertThrows(Exception.class, manager::awaitWorkerRegistration);
            Assertions.assertSame(
                    cause,
                    Assertions.assertThrows(
                                    ExecutionException.class,
                                    () -> manager.getFailureFuture().get())
                            .getCause());
            Assertions.assertEquals("127.0.0.1:5801", address.get().get());
            Address updated = mock(Address.class);
            when(updated.getHost()).thenReturn("::1");
            when(updated.getPort()).thenReturn(5802);
            when(node.getThisAddress()).thenReturn(updated);
            Assertions.assertEquals("[::1]:5802", address.get().get());
            verify(driver, never()).requestWorker(any());
        } finally {
            manager.close();
        }
        Assertions.assertTrue(mainThreadExecutor.get().isShutdown());
        Assertions.assertTrue(ioExecutor.get().isShutdown());
    }

    @Test
    void testWorkerEventsPreserveFirstFailureAndIgnoreEventsAfterClose() throws Exception {
        for (boolean closeFirst : new boolean[] {false, true}) {
            ResourceManagerDriver<ResourceID> driver = mock(ResourceManagerDriver.class);
            ResourceID worker = new ResourceID("event-worker");
            when(driver.requestWorker(any())).thenReturn(CompletableFuture.completedFuture(worker));
            when(driver.releaseWorker(worker)).thenReturn(CompletableFuture.completedFuture(null));
            ApplicationResourceManager<?> manager =
                    (ApplicationResourceManager<?>)
                            new ResourceManagerFactory(
                                            DeployType.KUBERNETES,
                                            "event-application",
                                            applicationSpecification(DeployType.KUBERNETES),
                                            driver)
                                    .createResourceManager(nodeEngine, new EngineConfig());
            try {
                manager.init();
                manager.awaitWorkerRegistration();
                ArgumentCaptor<ResourceEventHandler<ResourceID>> events =
                        ArgumentCaptor.forClass(ResourceEventHandler.class);
                verify(driver).initialize(events.capture(), any(), any(), any());
                if (closeFirst) {
                    manager.close();
                }
                events.getValue().onWorkerTerminated(worker, "unexpected exit");
                events.getValue().onError(new IOException("later failure"));
                if (closeFirst) {
                    Assertions.assertFalse(manager.getFailureFuture().isDone());
                } else {
                    Throwable failure =
                            Assertions.assertThrows(
                                            ExecutionException.class,
                                            () -> manager.getFailureFuture().get())
                                    .getCause();
                    Assertions.assertEquals(
                            "Application worker event-worker terminated: unexpected exit",
                            failure.getMessage());
                }
            } finally {
                manager.close();
            }
            verify(driver, times(1)).close();
        }
    }

    @Test
    void staleSlotReplyAndRemovalCannotReplaceCurrentWorker() throws Exception {
        Address address = nodeEngine.getThisAddress();
        UUID oldId = UUID.randomUUID();
        WorkerProfile old = new WorkerProfile(address);
        old.setProcessCapacity(2, Collections.emptySet(), Collections.emptySet(), null);
        old.recordProcessUsage(0, 0, oldId.toString(), 100, 0);
        WorkerProfile current = new WorkerProfile(address);
        current.setProcessCapacity(1, Collections.emptySet(), Collections.emptySet(), null);
        current.recordProcessUsage(0, 0, nodeEngine.getLocalMember().getUuid().toString(), 1, 0);
        current.setDynamicSlot(true);
        current.setUnassignedSlots(new SlotProfile[0]);
        AtomicReference<SlotProfile> grant = new AtomicReference<>();
        AtomicInteger confirmations = new AtomicInteger();
        AtomicInteger requests = new AtomicInteger();
        StandaloneResourceManager manager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address worker) {
                        if (operation instanceof ConfirmSlotOperation) {
                            confirmations.incrementAndGet();
                            Assertions.assertSame(
                                    grant.get(),
                                    ReflectionUtils.getField(operation, "slot").orElseThrow());
                            return CompletableFuture.completedFuture((E) Boolean.TRUE);
                        }
                        if (requests.getAndIncrement() == 0) {
                            return CompletableFuture.completedFuture(
                                    (E)
                                            new SlotAndWorkerProfile(
                                                    old,
                                                    new SlotProfile(
                                                            address,
                                                            1,
                                                            new ResourceProfile(),
                                                            "old")));
                        }
                        String requestId =
                                (String)
                                        ReflectionUtils.getField(operation, "requestId")
                                                .orElseThrow();
                        String sequence =
                                SlotRequestId.allocation(
                                        nodeEngine.getLocalMember().getUuid(), requestId);
                        SlotProfile currentGrant =
                                new SlotProfile(
                                        address, 1, new ResourceProfile(), sequence, 15000L);
                        currentGrant.assign(jobId, sequence);
                        grant.set(currentGrant);
                        return CompletableFuture.completedFuture(
                                (E) new SlotAndWorkerProfile(current, currentGrant));
                    }
                };
        manager.registerWorker.put(address, current);
        MembershipServiceEvent event = mock(MembershipServiceEvent.class, RETURNS_DEEP_STUBS);
        when(event.getMember().getAddress()).thenReturn(address);
        when(event.getMember().getUuid()).thenReturn(oldId);
        try {
            SlotProfile applied =
                    manager.applyResource(
                                    jobId,
                                    new ResourceProfile(),
                                    Collections.emptyMap(),
                                    new JobRunIdentity(1L, UUID.randomUUID()))
                            .get(5, TimeUnit.SECONDS);
            Assertions.assertSame(grant.get(), applied);
            Assertions.assertEquals(1, confirmations.get());
            Assertions.assertEquals(2, requests.get());
            Assertions.assertSame(current, manager.registerWorker.get(address));
            manager.memberRemoved(event);
            Assertions.assertSame(current, manager.registerWorker.get(address));
            WorkerProfile legacy = new WorkerProfile(address);
            manager.heartbeat(legacy);
            Assertions.assertSame(current, manager.registerWorker.get(address));
            manager.registerWorker.put(address, old);
            manager.heartbeat(legacy);
            Assertions.assertSame(legacy, manager.registerWorker.get(address));
        } finally {
            manager.close();
        }
    }

    @Test
    void testMemberRemovalOnlyUnregistersWorkerUntilPlatformReportsItsExit() throws Exception {
        ResourceManagerDriver<ResourceID> driver = mock(ResourceManagerDriver.class);
        ApplicationResourceManager<?> manager =
                (ApplicationResourceManager<?>)
                        new ResourceManagerFactory(
                                        DeployType.KUBERNETES,
                                        "test-application",
                                        applicationSpecification(DeployType.KUBERNETES),
                                        driver)
                                .createResourceManager(nodeEngine, new EngineConfig());
        Address workerAddress = new Address("127.0.0.1", 5802);
        MembershipServiceEvent event = mock(MembershipServiceEvent.class, RETURNS_DEEP_STUBS);
        when(event.getMember().getAddress()).thenReturn(workerAddress);
        manager.registerWorker.put(workerAddress, mock(WorkerProfile.class));
        try {
            manager.memberRemoved(event);
            Assertions.assertFalse(manager.registerWorker.containsKey(workerAddress));
            Assertions.assertFalse(manager.getFailureFuture().isDone());
        } finally {
            manager.close();
        }
    }

    @Test
    void testApplicationInitializationFailureClosesDriverAndPreservesCause() throws Exception {
        ResourceManagerDriver<ResourceID> driver = mock(ResourceManagerDriver.class);
        IllegalStateException syncFailure = new IllegalStateException("profile sync failed");
        Exception cleanupFailure = new Exception("driver close failed");
        doThrow(cleanupFailure).when(driver).close();
        ApplicationResourceManager<ResourceID> manager =
                new ApplicationResourceManager<ResourceID>(
                        nodeEngine,
                        new EngineConfig(),
                        "test-application",
                        applicationSpecification(DeployType.KUBERNETES),
                        driver) {
                    @Override
                    protected void syncExistingWorkerProfiles() {
                        throw syncFailure;
                    }
                };
        IllegalStateException failure =
                Assertions.assertThrows(IllegalStateException.class, manager::init);
        Assertions.assertSame(syncFailure, failure.getCause());
        Assertions.assertEquals(1, failure.getSuppressed().length);
        Assertions.assertSame(cleanupFailure, failure.getSuppressed()[0].getCause());
        verify(driver, never()).initialize(any(), any(), any(), any());
        verify(driver, times(1)).close();
        manager.close();
        Assertions.assertThrows(IllegalStateException.class, manager::init);
    }

    @Test
    void testStandaloneInitializationSynchronizesProfilesAndCannotRestartAfterClose() {
        AtomicInteger synchronizations = new AtomicInteger();
        StandaloneResourceManager manager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    protected void syncExistingWorkerProfiles() {
                        synchronizations.incrementAndGet();
                    }
                };
        manager.init();
        Assertions.assertEquals(1, synchronizations.get());
        manager.close();
        Assertions.assertThrows(IllegalStateException.class, manager::init);
    }

    private ApplicationSpecification applicationSpecification(DeployType type) {
        return SeatunnelApplicationConfig.parse(
                "env { job.mode = BATCH }",
                Collections.singletonMap(ApplicationOptions.STARTUP_TIMEOUT_MILLIS.key(), "10000"));
    }

    @Test
    public void testSlotActiveCheckRejectsSlotReassignedToDifferentJob()
            throws UnknownHostException {
        FakeResourceManager fakeResourceManager = new FakeResourceManager(nodeEngine);
        Address worker = new Address("localhost", 5801);
        String sequence = "worker-slot-service-sequence";

        SlotProfile liveSlot = new SlotProfile(worker, 1, new ResourceProfile(), sequence);
        liveSlot.assign(jobId + 1);
        fakeResourceManager
                .getRegisterWorker()
                .put(
                        worker,
                        new WorkerProfile(
                                worker,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                true,
                                new SlotProfile[] {liveSlot},
                                new SlotProfile[] {},
                                Collections.emptyMap()));

        SlotProfile currentSnapshot = new SlotProfile(worker, 1, new ResourceProfile(), sequence);
        currentSnapshot.assign(jobId + 1);
        SlotProfile staleSnapshot = new SlotProfile(worker, 1, new ResourceProfile(), sequence);
        staleSnapshot.assign(jobId);

        Assertions.assertTrue(fakeResourceManager.slotActiveCheck(currentSnapshot));
        Assertions.assertFalse(fakeResourceManager.slotActiveCheck(staleSnapshot));
    }

    @Test
    public void testSlotActiveCheckFailsClosedForMissingWorkerOrSequence()
            throws UnknownHostException {
        FakeResourceManager fakeResourceManager = new FakeResourceManager(nodeEngine);
        Address worker = new Address("localhost", 5801);
        SlotProfile snapshot = new SlotProfile(worker, 1, new ResourceProfile(), null);
        snapshot.assign(jobId);

        Assertions.assertFalse(fakeResourceManager.slotActiveCheck(snapshot));

        SlotProfile liveSlot = new SlotProfile(worker, 1, new ResourceProfile(), null);
        liveSlot.assign(jobId);
        fakeResourceManager
                .getRegisterWorker()
                .put(
                        worker,
                        new WorkerProfile(
                                worker,
                                new ResourceProfile(),
                                new ResourceProfile(),
                                true,
                                new SlotProfile[] {null, liveSlot},
                                new SlotProfile[] {},
                                Collections.emptyMap()));

        Assertions.assertFalse(fakeResourceManager.slotActiveCheck(snapshot));
    }

    @Test
    public void testApplyRequest() throws ExecutionException, InterruptedException {
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile(CPU.of(0), Memory.of(100)));
        resourceProfiles.add(new ResourceProfile(CPU.of(0), Memory.of(200)));
        resourceProfiles.add(new ResourceProfile(CPU.of(0), Memory.of(300)));
        List<SlotProfile> slotProfiles =
                resourceManager.applyResources(jobId, resourceProfiles, null).get();

        Assertions.assertEquals(
                resourceProfiles.get(0).getHeapMemory().getBytes(),
                slotProfiles.get(0).getResourceProfile().getHeapMemory().getBytes());
        Assertions.assertEquals(
                resourceProfiles.get(1).getHeapMemory().getBytes(),
                slotProfiles.get(1).getResourceProfile().getHeapMemory().getBytes());
        Assertions.assertEquals(
                resourceProfiles.get(2).getHeapMemory().getBytes(),
                slotProfiles.get(2).getResourceProfile().getHeapMemory().getBytes());

        // release not existed job id
        resourceManager.releaseResources(jobId + 1, slotProfiles).get();
        resourceManager.releaseResources(jobId, slotProfiles).get();
        // release already released resource
        resourceManager.releaseResources(jobId, slotProfiles).get();
        Assertions.assertThrows(
                ExecutionException.class,
                () ->
                        resourceManager
                                .applyResource(
                                        jobId,
                                        new ResourceProfile(CPU.of(0), Memory.of(Long.MAX_VALUE)),
                                        null)
                                .get());
    }

    @Test
    public void testApplyResourceWithRandomResult()
            throws ExecutionException, InterruptedException {
        FakeResourceManager resourceManager = new FakeResourceManager(nodeEngine);
        resourceManager
                .getEngineConfig()
                .getSlotServiceConfig()
                .setAllocateStrategy(AllocateStrategy.RANDOM);
        boolean hasDifferentWorker = false;
        for (int i = 0; i < 5; i++) {
            List<ResourceProfile> resourceProfiles = new ArrayList<>();
            resourceProfiles.add(new ResourceProfile());
            resourceProfiles.add(new ResourceProfile());
            resourceProfiles.add(new ResourceProfile());
            resourceProfiles.add(new ResourceProfile());
            resourceProfiles.add(new ResourceProfile());
            List<SlotProfile> slotProfiles =
                    resourceManager.applyResources(1L, resourceProfiles, null).get();
            Assertions.assertEquals(slotProfiles.size(), 5);
            Set<Address> addresses =
                    slotProfiles.stream().map(SlotProfile::getWorker).collect(Collectors.toSet());
            hasDifferentWorker |= addresses.size() > 1;
        }
        Assertions.assertTrue(hasDifferentWorker, "should have different worker for each slot");
    }

    @Test
    public void testApplyResourceWithRetryWhenSameNodeNoSlotSuited()
            throws ExecutionException, InterruptedException {
        List<ResourceProfile> profiles =
                Arrays.asList(new ResourceProfile(), new ResourceProfile());
        FakeResourceManagerForRequestSlotRetryTest succeedsAfterRetry =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 1);
        try {
            List<SlotProfile> slots = succeedsAfterRetry.applyResources(1L, profiles, null).get();
            Assertions.assertEquals(2, slots.size());
        } finally {
            succeedsAfterRetry.close();
        }

        FakeResourceManagerForRequestSlotRetryTest noAvailableSlots =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 2);
        try {
            ExecutionException exception =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () -> noAvailableSlots.applyResources(1L, profiles, null).get());
            Assertions.assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
        } finally {
            noAvailableSlots.close();
        }

        FakeResourceManagerForRequestSlotRetryTest exceedsRetryLimit =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 5, 4);
        try {
            ExecutionException exception =
                    Assertions.assertThrows(
                            ExecutionException.class,
                            () ->
                                    exceedsRetryLimit
                                            .applyResources(
                                                    1L,
                                                    Collections.singletonList(
                                                            new ResourceProfile()),
                                                    null)
                                            .get());
            Assertions.assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
            Assertions.assertEquals(
                    "can't apply resource request with retry times: 3",
                    exception.getCause().getMessage());
        } finally {
            exceedsRetryLimit.close();
        }
    }

    @Test
    public void testRequestSlotOperationStatsForSuccessAndNoSlot()
            throws ExecutionException, InterruptedException {
        FakeResourceManagerForRequestSlotRetryTest resourceManager =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 1);
        try {
            List<SlotProfile> slotProfiles =
                    resourceManager
                            .applyResources(
                                    1L, Collections.singletonList(new ResourceProfile()), null)
                            .get();

            Assertions.assertEquals(1, slotProfiles.size());
            RequestSlotOperationStats stats = resourceManager.getRequestSlotOperationStats();
            Assertions.assertEquals(1, stats.getSuccessCount());
            Assertions.assertEquals(1, stats.getNoSlotCount());
            Assertions.assertEquals(0, stats.getFailureCount());
        } finally {
            resourceManager.close();
        }
    }

    @Test
    public void testRequestSlotOperationStatsAggregation() {
        FakeResourceManagerForRequestSlotRetryTest resourceManager =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 0, 0);

        resourceManager.recordRequestSlotOperationSuccess(10L);
        resourceManager.recordRequestSlotOperationNoSlot(20L);
        resourceManager.recordRequestSlotOperationFailure(15L);

        RequestSlotOperationStats stats = resourceManager.getRequestSlotOperationStats();
        Assertions.assertEquals(1, stats.getSuccessCount());
        Assertions.assertEquals(1, stats.getNoSlotCount());
        Assertions.assertEquals(1, stats.getFailureCount());
        Assertions.assertEquals(15L, stats.getLastInvocationLatencyMs());
        Assertions.assertEquals(20L, stats.getMaxInvocationLatencyMs());
    }

    @Test
    public void testApplyResourcesPreserveCauseForExternalException()
            throws ExecutionException, InterruptedException {
        FakeResourceManagerForExternalExceptionTest resourceManager =
                new FakeResourceManagerForExternalExceptionTest(nodeEngine);
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        ExecutionException exception =
                Assertions.assertThrows(
                        ExecutionException.class,
                        () -> resourceManager.applyResources(1L, resourceProfiles, null).get());
        Assertions.assertInstanceOf(NoEnoughResourceException.class, exception.getCause());
        Assertions.assertInstanceOf(
                IllegalStateException.class,
                ((NoEnoughResourceException) exception.getCause()).getCause());

        RequestSlotOperationStats stats = resourceManager.getRequestSlotOperationStats();
        Assertions.assertEquals(0, stats.getSuccessCount());
        Assertions.assertEquals(0, stats.getNoSlotCount());
        Assertions.assertEquals(1, stats.getFailureCount());
    }

    @Test
    public void testPreCheckWorkerResourceWithDynamicSlot() throws UnknownHostException {
        testPreCheckWorkerResource(true);
        testPreCheckWorkerResource(false);
    }

    public void testPreCheckWorkerResource(boolean dynamicSlot) throws UnknownHostException {
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        ConcurrentMap<Address, WorkerProfile> registerWorker = new ConcurrentHashMap<>();
        Address address1 = new Address("127.0.0.1", 5801);
        WorkerProfile workerProfile1 =
                new WorkerProfile(
                        address1,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        dynamicSlot,
                        new SlotProfile[] {},
                        new SlotProfile[] {},
                        Collections.emptyMap());
        registerWorker.put(address1, workerProfile1);

        Address address2 = new Address("127.0.0.1", 5802);
        WorkerProfile workerProfile2 =
                new WorkerProfile(
                        address2,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        dynamicSlot,
                        new SlotProfile[] {},
                        new SlotProfile[] {},
                        Collections.emptyMap());
        registerWorker.put(address2, workerProfile2);
        Optional<WorkerProfile> result =
                new ResourceRequestHandler(
                                jobId,
                                resourceProfiles,
                                registerWorker,
                                (AbstractResourceManager) this.resourceManager,
                                new RandomStrategy())
                        .preCheckWorkerResource(new ResourceProfile());
        Assertions.assertEquals(result.isPresent(), dynamicSlot);
    }

    @Test
    void testCombinedMemberStartupEmitsRegistrationLogOnceAndSkipsRejectedSnapshots() {
        Address address = nodeEngine.getThisAddress();
        List<Address> registeredAddresses = new CopyOnWriteArrayList<>();
        StandaloneResourceManager startupManager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    void onWorkerRegistered(Address workerAddress) {
                        super.onWorkerRegistered(workerAddress);
                        registeredAddresses.add(workerAddress);
                    }
                };
        try {
            startupManager.init();
            Assertions.assertNotNull(startupManager.registerWorker.get(address));
            Assertions.assertEquals(
                    Collections.singletonList(address),
                    registeredAddresses,
                    "combined-member startup sync must announce worker registration once");

            startupManager.heartbeat(startupManager.registerWorker.get(address));
            Assertions.assertEquals(
                    Collections.singletonList(address),
                    registeredAddresses,
                    "subsequent heartbeats must not duplicate registration announcement");
        } finally {
            startupManager.close();
        }

        registeredAddresses.clear();
        StandaloneResourceManager heartbeatManager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address worker) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    void onWorkerRegistered(Address workerAddress) {
                        super.onWorkerRegistered(workerAddress);
                        registeredAddresses.add(workerAddress);
                    }
                };
        try {
            WorkerProfile stale = new WorkerProfile(address);
            stale.setProcessCapacity(1, Collections.emptySet(), Collections.emptySet(), null);
            stale.recordProcessUsage(0, 0, UUID.randomUUID().toString(), 1, 0);
            heartbeatManager.heartbeat(stale);
            Assertions.assertNull(heartbeatManager.registerWorker.get(address));
            Assertions.assertTrue(
                    registeredAddresses.isEmpty(),
                    "rejected stale snapshot must not announce worker registration");

            WorkerProfile live = new WorkerProfile(address);
            live.setProcessCapacity(1, Collections.emptySet(), Collections.emptySet(), null);
            live.recordProcessUsage(0, 0, nodeEngine.getLocalMember().getUuid().toString(), 1, 0);
            heartbeatManager.heartbeat(live);
            Assertions.assertSame(live, heartbeatManager.registerWorker.get(address));
            Assertions.assertEquals(
                    Collections.singletonList(address),
                    registeredAddresses,
                    "accepted first heartbeat must announce worker registration once");
        } finally {
            heartbeatManager.close();
        }
    }
}
