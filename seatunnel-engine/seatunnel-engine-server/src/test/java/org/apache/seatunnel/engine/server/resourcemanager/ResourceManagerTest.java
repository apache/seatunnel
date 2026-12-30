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
import org.apache.seatunnel.engine.common.config.SeatunnelApplicationConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.ApplicationOptions;
import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.common.runtime.DeployType;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceID;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.mockito.ArgumentMatchers.any;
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

    /**
     * A Worker must be able to learn that this master decodes the compact fixed-slot heartbeat, and
     * the compact payload must reach the resource manager with its allocation identity intact.
     *
     * <p>This is the negotiation that keeps a mixed-version rolling upgrade working: the response
     * of a legacy heartbeat advertises the codec, so a Worker only switches after the master
     * answered, and the switch does not change what the master registers. The test registers a
     * synthetic profile on this node's own address, so the previous registration is restored
     * afterwards and the slot accounting of the other tests is untouched.
     */
    @Test
    void testWorkerHeartbeatAdvertisesAndDecodesTheCompactCodec() throws Exception {
        Address worker = nodeEngine.getThisAddress();
        ResourceProfile resource = new ResourceProfile(CPU.of(1), Memory.of(1024L));
        SlotProfile assigned = new SlotProfile(worker, 0, resource, "heartbeat-sequence");
        assigned.assign(42L, UUID.randomUUID().toString());
        WorkerProfile profile =
                new WorkerProfile(
                        worker,
                        resource,
                        resource,
                        false,
                        new SlotProfile[] {assigned},
                        new SlotProfile[0],
                        Collections.singletonMap("group", "heartbeat"));

        Map<Address, WorkerProfile> registerWorker =
                server.getCoordinatorService().getResourceManager().getRegisterWorker();
        WorkerProfile previous = registerWorker.put(profile.getAddress(), profile);
        try {
            DefaultSlotService slotService = (DefaultSlotService) server.getSlotService();
            Object legacyResponse =
                    slotService.sendToMaster(new WorkerHeartbeatOperation(profile, false)).join();
            Assertions.assertEquals(
                    WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION,
                    legacyResponse,
                    "a legacy heartbeat must be answered with the codec this master decodes");

            Object compactResponse =
                    slotService.sendToMaster(new WorkerHeartbeatOperation(profile, true)).join();
            Assertions.assertEquals(
                    WorkerHeartbeatOperation.COMPACT_HEARTBEAT_VERSION,
                    compactResponse,
                    "a compact heartbeat must be answered like a legacy one");

            WorkerProfile registered = registerWorker.get(profile.getAddress());
            Assertions.assertNotNull(registered);
            Assertions.assertEquals(1, registered.getAssignedSlots().length);
            SlotProfile registeredSlot = registered.getAssignedSlots()[0];
            Assertions.assertEquals(assigned, registeredSlot);
            Assertions.assertEquals(assigned.getOwnerJobID(), registeredSlot.getOwnerJobID());
            Assertions.assertEquals(
                    assigned.getResourceProfile(), registeredSlot.getResourceProfile());
        } finally {
            if (previous != null) {
                registerWorker.put(profile.getAddress(), previous);
            } else {
                registerWorker.remove(profile.getAddress());
            }
        }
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
        // test retry request slot times 1
        FakeResourceManagerForRequestSlotRetryTest resourceManager =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 1);
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        List<SlotProfile> slotProfiles =
                resourceManager.applyResources(1L, resourceProfiles, null).get();
        Assertions.assertEquals(slotProfiles.size(), 2);

        // test retry request slot time 2 but no enough slot with worker
        resourceManager = new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 2);
        FakeResourceManagerForRequestSlotRetryTest finalResourceManager = resourceManager;
        List<ResourceProfile> finalResourceProfiles = resourceProfiles;
        ExecutionException exception =
                Assertions.assertThrows(
                        ExecutionException.class,
                        () ->
                                finalResourceManager
                                        .applyResources(1L, finalResourceProfiles, null)
                                        .get());
        Assertions.assertInstanceOf(NoEnoughResourceException.class, exception.getCause());

        // test retry request slot time 4 so that more than max retry times
        resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        resourceManager = new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 5, 4);
        List<ResourceProfile> finalResourceProfiles2 = resourceProfiles;
        FakeResourceManagerForRequestSlotRetryTest finalResourceManager2 = resourceManager;
        ExecutionException exception2 =
                Assertions.assertThrows(
                        ExecutionException.class,
                        () ->
                                finalResourceManager2
                                        .applyResources(1L, finalResourceProfiles2, null)
                                        .get());
        Assertions.assertInstanceOf(NoEnoughResourceException.class, exception2.getCause());
        Assertions.assertEquals(
                "can't apply resource request with retry times: 3",
                exception2.getCause().getMessage());
    }

    @Test
    public void testRequestSlotOperationStatsForSuccessAndNoSlot()
            throws ExecutionException, InterruptedException {
        FakeResourceManagerForRequestSlotRetryTest resourceManager =
                new FakeResourceManagerForRequestSlotRetryTest(nodeEngine, 2, 1);

        List<SlotProfile> slotProfiles =
                resourceManager
                        .applyResources(1L, Collections.singletonList(new ResourceProfile()), null)
                        .get();

        Assertions.assertEquals(1, slotProfiles.size());
        RequestSlotOperationStats stats = resourceManager.getRequestSlotOperationStats();
        Assertions.assertEquals(1, stats.getSuccessCount());
        Assertions.assertEquals(1, stats.getNoSlotCount());
        Assertions.assertEquals(0, stats.getFailureCount());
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
}
