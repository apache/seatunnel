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
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.WorkerHeartbeatOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SystemLoadInfo;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public class ResourceReleaseRefreshTest {

    private static final long JOB_ID = 100L;

    @Test
    public void testWorkerReturnsPostReleaseProfileForLegacyMasters() throws Exception {
        Address worker = new Address("localhost", 5801);
        SlotProfile slot = new SlotProfile(worker, 1, new ResourceProfile(), "sequence");
        WorkerProfile released = workerProfile(worker, new SlotProfile[0]);
        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(server.getSlotService().getWorkerProfile()).thenReturn(released);
        ReleaseSlotOperation operation = new ReleaseSlotOperation(JOB_ID, slot);
        operation.setService(server);

        operation.runInternal();

        InOrder order = Mockito.inOrder(server.getSlotService());
        order.verify(server.getSlotService()).releaseSlot(JOB_ID, slot);
        order.verify(server.getSlotService()).getWorkerProfile();
        Assertions.assertSame(released, operation.getResponse());
    }

    @Test
    public void testReleaseResourcesRefreshesWorkerProfileAfterBatchRelease() throws Exception {
        Address worker = new Address("localhost", 5801);
        SlotProfile firstSlot = new SlotProfile(worker, 1, new ResourceProfile(), "sequence");
        SlotProfile secondSlot = new SlotProfile(worker, 2, new ResourceProfile(), "sequence");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(worker),
                        workerProfile(worker, new SlotProfile[] {firstSlot, secondSlot}),
                        workerProfile(worker, new SlotProfile[] {}));

        Assertions.assertTrue(resourceManager.slotActiveCheck(firstSlot));
        Assertions.assertTrue(resourceManager.slotActiveCheck(secondSlot));

        resourceManager.releaseResources(JOB_ID, Arrays.asList(firstSlot, secondSlot)).join();

        Assertions.assertFalse(resourceManager.slotActiveCheck(firstSlot));
        Assertions.assertFalse(resourceManager.slotActiveCheck(secondSlot));
        Assertions.assertEquals(2, resourceManager.releaseCalls);
        Assertions.assertEquals(1, resourceManager.refreshCalls);
        // The stale release response must never be applied by the master: the sentinel
        // returned by the release mock never lands in registerWorker, and the registry
        // ends up holding exactly the profile returned by the post-batch sync.
        Assertions.assertFalse(
                resourceManager.registerWorker.containsKey(
                        resourceManager.staleReleaseResponse.getAddress()));
        Assertions.assertSame(
                resourceManager.refreshedWorkerProfile, resourceManager.registerWorker.get(worker));
    }

    @Test
    public void testReleaseResourceRefreshesWorkerProfileAfterSingleRelease() throws Exception {
        Address worker = new Address("localhost", 5801);
        SlotProfile slot = new SlotProfile(worker, 1, new ResourceProfile(), "sequence");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(worker),
                        workerProfile(worker, new SlotProfile[] {slot}),
                        workerProfile(worker, new SlotProfile[] {}));

        Assertions.assertTrue(resourceManager.slotActiveCheck(slot));

        resourceManager.releaseResource(JOB_ID, slot).join();

        Assertions.assertFalse(resourceManager.slotActiveCheck(slot));
        Assertions.assertEquals(1, resourceManager.releaseCalls);
        Assertions.assertEquals(1, resourceManager.refreshCalls);
        // The single-slot path shares the consumption discipline of the batch path: the
        // stale release response never lands in registerWorker, and the registry ends up
        // holding exactly the profile returned by the post-release sync.
        Assertions.assertFalse(
                resourceManager.registerWorker.containsKey(
                        resourceManager.staleReleaseResponse.getAddress()));
        Assertions.assertSame(
                resourceManager.refreshedWorkerProfile, resourceManager.registerWorker.get(worker));
    }

    @Test
    public void testProfileApplicationFailureFailsTheReleaseFuture() throws Exception {
        Address worker = new Address("localhost", 5801);
        SlotProfile slot = new SlotProfile(worker, 1, new ResourceProfile(), "sequence");
        // The worker is absent from registerWorker (the membership-removal window) and the
        // reset the profile application joins fails: applying the refreshed snapshot now
        // throws synchronously, which used to leave the release future JobMaster joins
        // incomplete forever instead of failing loudly.
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(worker),
                        workerProfile(worker, new SlotProfile[] {slot}),
                        workerProfile(worker, new SlotProfile[] {}),
                        false,
                        true);

        CompletableFuture<Void> release =
                resourceManager.releaseResources(JOB_ID, Collections.singletonList(slot));

        ExecutionException failure =
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
                failure.getCause().getMessage().contains(TestResourceManager.RESET_FAILURE_MESSAGE),
                "the profile-application failure must be propagated with its original cause");
        Assertions.assertEquals(1, resourceManager.releaseCalls);
        Assertions.assertEquals(1, resourceManager.refreshCalls);
    }

    @Test
    public void testFailedWorkerReleaseStillRefreshesSuccessfulWorkers() throws Exception {
        Address healthyWorker = new Address("localhost", 5801);
        Address failedWorker = new Address("localhost", 5803);
        SlotProfile healthySlot =
                new SlotProfile(healthyWorker, 1, new ResourceProfile(), "sequence");
        SlotProfile failedSlot =
                new SlotProfile(failedWorker, 2, new ResourceProfile(), "sequence");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(healthyWorker, failedWorker),
                        workerProfile(healthyWorker, new SlotProfile[] {healthySlot}),
                        workerProfile(healthyWorker, new SlotProfile[] {}));
        resourceManager.failReleaseFor(failedWorker);

        CompletableFuture<Void> release =
                resourceManager.releaseResources(JOB_ID, Arrays.asList(healthySlot, failedSlot));

        // The release error stays the propagated failure...
        ExecutionException failure =
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
                failure.getCause().getMessage().contains("simulated release failure"),
                "the original release error must remain the propagated failure");
        // ...while the worker whose release succeeded is still synchronized exactly once.
        Assertions.assertEquals(2, resourceManager.releaseCalls);
        Assertions.assertEquals(
                Collections.singletonList(healthyWorker), resourceManager.refreshAddresses);
        Assertions.assertSame(
                resourceManager.refreshedWorkerProfile,
                resourceManager.registerWorker.get(healthyWorker));
    }

    @Test
    public void testFailedProfileRefreshStillAppliesHealthyWorkerProfile() throws Exception {
        Address healthyWorker = new Address("localhost", 5801);
        Address refreshFailedWorker = new Address("localhost", 5803);
        SlotProfile healthySlot =
                new SlotProfile(healthyWorker, 1, new ResourceProfile(), "sequence");
        SlotProfile refreshFailedSlot =
                new SlotProfile(refreshFailedWorker, 2, new ResourceProfile(), "sequence");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(healthyWorker, refreshFailedWorker),
                        workerProfile(healthyWorker, new SlotProfile[] {healthySlot}),
                        workerProfile(healthyWorker, new SlotProfile[] {}));
        resourceManager.failRefreshFor(refreshFailedWorker);

        // Both releases succeed; only the later profile refresh of one worker fails.
        CompletableFuture<Void> release =
                resourceManager.releaseResources(
                        JOB_ID, Arrays.asList(healthySlot, refreshFailedSlot));

        // The aggregate still fails loudly with the refresh failure...
        ExecutionException failure =
                Assertions.assertThrows(
                        ExecutionException.class, () -> release.get(10, TimeUnit.SECONDS));
        Assertions.assertTrue(
                failure.getCause().getMessage().contains("simulated profile refresh failure"),
                "the refresh failure must be propagated to the release caller");
        // ...each worker is synchronized exactly once...
        Assertions.assertEquals(2, resourceManager.releaseCalls);
        Assertions.assertEquals(
                Arrays.asList(healthyWorker, refreshFailedWorker).size(),
                resourceManager.refreshAddresses.size());
        Assertions.assertEquals(
                1, Collections.frequency(resourceManager.refreshAddresses, healthyWorker));
        Assertions.assertEquals(
                1, Collections.frequency(resourceManager.refreshAddresses, refreshFailedWorker));
        // ...and the healthy worker's fresh profile is applied despite the sibling failure.
        Assertions.assertSame(
                resourceManager.refreshedWorkerProfile,
                resourceManager.registerWorker.get(healthyWorker));
        Assertions.assertFalse(resourceManager.slotActiveCheck(healthySlot));
    }

    @Test
    public void testOutOfOrderReleaseRefreshesDoNotRegressTheSlotView() throws Exception {
        Address worker = new Address("localhost", 5801);
        SlotProfile slot0 = new SlotProfile(worker, 0, new ResourceProfile(), "sequence-0");
        SlotProfile slot1 = new SlotProfile(worker, 1, new ResourceProfile(), "sequence-1");
        SlotProfile slot2 = new SlotProfile(worker, 2, new ResourceProfile(), "sequence-2");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(worker),
                        workerProfile(worker, new SlotProfile[] {slot0, slot1, slot2}),
                        workerProfile(worker, new SlotProfile[] {}));
        resourceManager.deferResponses();

        Assertions.assertTrue(resourceManager.slotActiveCheck(slot0));
        Assertions.assertTrue(resourceManager.slotActiveCheck(slot1));
        Assertions.assertTrue(resourceManager.slotActiveCheck(slot2));

        // JobMaster releases the three task groups of this worker independently, as three
        // concurrent single-slot release batches.
        CompletableFuture<Void> release0 = resourceManager.releaseResource(JOB_ID, slot0);
        CompletableFuture<Void> release1 = resourceManager.releaseResource(JOB_ID, slot1);
        CompletableFuture<Void> release2 = resourceManager.releaseResource(JOB_ID, slot2);
        Assertions.assertEquals(3, resourceManager.pendingReleaseResponses.size());

        resourceManager.completeNextRelease();
        resourceManager.completeNextRelease();
        resourceManager.completeNextRelease();
        Assertions.assertEquals(3, resourceManager.pendingRefreshResponses.size());

        // The worker builds the three refreshed snapshots in order: after release 0 it has one
        // free slot (version 2), after release 1 two free slots (version 3), and after release 2
        // all three slots are free (version 4). The responses arrive in the opposite order.
        resourceManager
                .pendingRefreshResponses
                .get(2)
                .complete(
                        versionedWorkerProfile(worker, new SlotProfile[] {slot0, slot1, slot2}, 4));
        resourceManager
                .pendingRefreshResponses
                .get(1)
                .complete(versionedWorkerProfile(worker, new SlotProfile[] {slot0, slot1}, 3));
        resourceManager
                .pendingRefreshResponses
                .get(0)
                .complete(versionedWorkerProfile(worker, new SlotProfile[] {slot0}, 2));

        release0.get(10, TimeUnit.SECONDS);
        release1.get(10, TimeUnit.SECONDS);
        release2.get(10, TimeUnit.SECONDS);

        // The older snapshots must not bring the released slots back. The master must see all
        // three slots as free, so the next three-slot allocation can succeed.
        Assertions.assertFalse(resourceManager.slotActiveCheck(slot0));
        Assertions.assertFalse(resourceManager.slotActiveCheck(slot1));
        Assertions.assertFalse(resourceManager.slotActiveCheck(slot2));
        Assertions.assertEquals(
                3,
                resourceManager.getUnassignedSlots(Collections.emptyMap()).size(),
                "the refreshed slot view must expose all three released slots");
        Assertions.assertEquals(4, resourceManager.registerWorker.get(worker).getProfileVersion());
    }

    @Test
    public void testUnversionedHeartbeatCannotOverwriteAcceptedVersionedSnapshot()
            throws Exception {
        Address worker = new Address("localhost", 5801);
        WorkerProfile accepted = workerProfile(worker, new SlotProfile[0]);
        accepted.setProfileVersion(4);
        accepted.setProfileIncarnation("worker-incarnation-a");
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngineWithMember(worker),
                        accepted,
                        workerProfile(worker, new SlotProfile[0]));

        WorkerProfile stale = workerProfile(worker, new SlotProfile[0]);
        stale.setProfileVersion(3);
        stale.setProfileIncarnation("worker-incarnation-a");
        resourceManager.heartbeat(stale);
        Assertions.assertSame(accepted, resourceManager.registerWorker.get(worker));

        // The legacy heartbeat layout has no ordering metadata and must not replace a snapshot
        // known to come from the versioned protocol.
        resourceManager.heartbeat(workerProfile(worker, new SlotProfile[0]));
        Assertions.assertSame(accepted, resourceManager.registerWorker.get(worker));

        WorkerProfile restarted = workerProfile(worker, new SlotProfile[0]);
        restarted.setProfileVersion(1);
        restarted.setProfileIncarnation("worker-incarnation-b");
        resourceManager.heartbeat(restarted);
        Assertions.assertSame(restarted, resourceManager.registerWorker.get(worker));
    }

    @Test
    public void testDelayedProfileFromRetiredMemberCannotOverwriteReplacement() throws Exception {
        Address worker = new Address("localhost", 5801);
        UUID oldMemberUuid = UUID.randomUUID();
        UUID newMemberUuid = UUID.randomUUID();
        Map<Address, MemberImpl> members = new ConcurrentHashMap<>();
        members.put(worker, memberWithUuid(oldMemberUuid));
        NodeEngine nodeEngine = nodeEngineWithMembers(members);

        SlotProfile releasedSlot = new SlotProfile(worker, 1, new ResourceProfile(), "sequence");
        WorkerProfile oldIncarnation =
                workerProfile(worker, new SlotProfile[] {releasedSlot}, new SlotProfile[0], 1);
        oldIncarnation.setProfileIncarnation("worker-incarnation-old");
        oldIncarnation.setProfileMemberUuid(oldMemberUuid.toString());

        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngine, oldIncarnation, workerProfile(worker, new SlotProfile[0]));
        resourceManager.deferResponses();

        // Start a release on the old member and hold its refresh reply in flight.
        CompletableFuture<Void> release = resourceManager.releaseResource(JOB_ID, releasedSlot);
        Assertions.assertEquals(1, resourceManager.pendingReleaseResponses.size());
        resourceManager.completeNextRelease();
        Assertions.assertEquals(1, resourceManager.pendingRefreshResponses.size());

        // The old member is replaced at the same address and its own profile is installed.
        members.put(worker, memberWithUuid(newMemberUuid));
        SlotProfile replacementSlot0 =
                new SlotProfile(worker, 10, new ResourceProfile(), "replacement-0");
        SlotProfile replacementSlot1 =
                new SlotProfile(worker, 11, new ResourceProfile(), "replacement-1");
        WorkerProfile replacement =
                versionedWorkerProfile(
                        worker, new SlotProfile[] {replacementSlot0, replacementSlot1}, 1);
        replacement.setProfileIncarnation("worker-incarnation-new");
        replacement.setProfileMemberUuid(newMemberUuid.toString());
        resourceManager.heartbeat(replacement);
        Assertions.assertSame(replacement, resourceManager.registerWorker.get(worker));

        // Deliver the retired incarnation's refresh reply last.
        WorkerProfile delayedReply =
                versionedWorkerProfile(worker, new SlotProfile[] {releasedSlot}, 2);
        delayedReply.setProfileIncarnation("worker-incarnation-old");
        delayedReply.setProfileMemberUuid(oldMemberUuid.toString());
        resourceManager.pendingRefreshResponses.get(0).complete(delayedReply);
        release.get(10, TimeUnit.SECONDS);

        Assertions.assertSame(
                replacement,
                resourceManager.registerWorker.get(worker),
                "a delayed reply from the retired member must not replace the new member");
        Assertions.assertEquals(
                2,
                resourceManager.getUnassignedSlots(Collections.emptyMap()).size(),
                "allocator capacity must still match the replacement worker");
        Assertions.assertFalse(resourceManager.slotActiveCheck(releasedSlot));

        // The heartbeat path is bound to the producer's member identity too.
        WorkerProfile retiredHeartbeat = workerProfile(worker, new SlotProfile[0]);
        retiredHeartbeat.setProfileVersion(99);
        retiredHeartbeat.setProfileIncarnation("worker-incarnation-old");
        retiredHeartbeat.setProfileMemberUuid(oldMemberUuid.toString());
        resourceManager.heartbeat(retiredHeartbeat);
        Assertions.assertSame(replacement, resourceManager.registerWorker.get(worker));
        Assertions.assertEquals(
                2, resourceManager.getUnassignedSlots(Collections.emptyMap()).size());
    }

    @Test
    public void testDelayedLegacyHeartbeatFromRetiredMemberIsFencedDuringNegotiation()
            throws Exception {
        Address worker = new Address("localhost", 5801);
        UUID oldMemberUuid = UUID.randomUUID();
        UUID newMemberUuid = UUID.randomUUID();
        Map<Address, MemberImpl> members = new ConcurrentHashMap<>();
        members.put(worker, memberWithUuid(oldMemberUuid));
        NodeEngine nodeEngine = nodeEngineWithMembers(members);

        SlotProfile oldSlot = new SlotProfile(worker, 1, new ResourceProfile(), "old-sequence");
        WorkerProfile oldProfile =
                workerProfile(worker, new SlotProfile[] {oldSlot}, new SlotProfile[] {}, 0);
        TestResourceManager resourceManager =
                new TestResourceManager(
                        nodeEngine, oldProfile, workerProfile(worker, new SlotProfile[0]));

        SeaTunnelServer server = Mockito.mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = Mockito.mock(CoordinatorService.class);
        Mockito.when(nodeEngine.getService(SeaTunnelServer.SERVICE_NAME)).thenReturn(server);
        Mockito.when(server.getCoordinatorService()).thenReturn(coordinatorService);
        Mockito.when(coordinatorService.getResourceManager()).thenReturn(resourceManager);

        // The replacement's first heartbeat after joining is the unversioned negotiation probe.
        members.put(worker, memberWithUuid(newMemberUuid));
        SlotProfile newSlot = new SlotProfile(worker, 10, new ResourceProfile(), "new-sequence");
        WorkerProfile replacement =
                workerProfile(worker, new SlotProfile[] {}, new SlotProfile[] {newSlot}, 0);
        WorkerHeartbeatOperation replacementProbe = new WorkerHeartbeatOperation(replacement);
        replacementProbe.setNodeEngine(nodeEngine);
        replacementProbe.setCallerUuid(newMemberUuid);
        replacementProbe.run();
        Assertions.assertSame(replacement, resourceManager.registerWorker.get(worker));
        Assertions.assertEquals(
                1, resourceManager.getUnassignedSlots(Collections.emptyMap()).size());

        // The retired member's delayed legacy heartbeat has no payload identity either; its
        // operation sender identity must still prevent it from replacing the new worker's view.
        WorkerHeartbeatOperation delayedOldHeartbeat = new WorkerHeartbeatOperation(oldProfile);
        delayedOldHeartbeat.setNodeEngine(nodeEngine);
        delayedOldHeartbeat.setCallerUuid(oldMemberUuid);
        delayedOldHeartbeat.run();

        Assertions.assertSame(replacement, resourceManager.registerWorker.get(worker));
        Assertions.assertEquals(
                1, resourceManager.getUnassignedSlots(Collections.emptyMap()).size());
        Assertions.assertFalse(resourceManager.slotActiveCheck(oldSlot));
    }

    @Test
    public void testOlderSnapshotLoadSampleCannotPublishAfterANewerSnapshot() throws Exception {
        Address worker = new Address("localhost", 5801);
        EngineConfig config = new EngineConfig();
        config.getSlotServiceConfig().setAllocateStrategy(AllocateStrategy.SYSTEM_LOAD);
        NodeEngine nodeEngine = nodeEngineWithMember(worker);
        CountDownLatch enteredLoadInstall = new CountDownLatch(1);
        CountDownLatch releaseOlderLoad = new CountDownLatch(1);

        WorkerProfile older = workerProfile(worker, new SlotProfile[0], new SlotProfile[0], 3);
        older.setSystemLoadInfo(new SystemLoadInfo(0.11, 0.11));
        WorkerProfile newer = workerProfile(worker, new SlotProfile[0], new SlotProfile[0], 4);
        newer.setSystemLoadInfo(new SystemLoadInfo(0.22, 0.22));
        // Callback A accepted the older revision and pauses while its load sample is installed;
        // callback B accepts the newer revision in the meantime.
        WorkerProfile pausedOlder = Mockito.spy(older);
        Mockito.doAnswer(
                        invocation -> {
                            enteredLoadInstall.countDown();
                            releaseOlderLoad.await(10, TimeUnit.SECONDS);
                            return older.getSystemLoadInfo();
                        })
                .when(pausedOlder)
                .getSystemLoadInfo();

        AbstractResourceManager resourceManager =
                new AbstractResourceManager(nodeEngine, config) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        return CompletableFuture.completedFuture(null);
                    }
                };
        try {
            resourceManager
                    .getRegisterWorker()
                    .put(worker, workerProfile(worker, new SlotProfile[0]));

            Thread olderApply = new Thread(() -> resourceManager.heartbeat(pausedOlder));
            olderApply.start();
            Assertions.assertTrue(
                    enteredLoadInstall.await(10, TimeUnit.SECONDS),
                    "the older snapshot must reach its load-sample installation");

            Thread newerApply = new Thread(() -> resourceManager.heartbeat(newer));
            newerApply.start();

            releaseOlderLoad.countDown();
            olderApply.join(10_000);
            newerApply.join(10_000);
            Assertions.assertFalse(olderApply.isAlive(), "the older apply must have finished");
            Assertions.assertFalse(newerApply.isAlive(), "the newer apply must have finished");

            Assertions.assertSame(
                    newer,
                    resourceManager.getRegisterWorker().get(worker),
                    "the newer snapshot must stay the accepted capacity view");
            SystemLoadStrategy strategy =
                    (SystemLoadStrategy) resourceManager.getSlotAllocationStrategy();
            Assertions.assertEquals(
                    Double.valueOf(0.22),
                    strategy.latestWorkerLoad(worker).getCpuPercentage(),
                    "the load sample installed last must belong to the accepted newer snapshot");
        } finally {
            resourceManager.close();
        }
    }

    private static NodeEngine nodeEngineWithMember(Address... workers) {
        NodeEngine nodeEngine = Mockito.mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        for (Address worker : workers) {
            Mockito.when(nodeEngine.getClusterService().getMember(worker))
                    .thenReturn(Mockito.mock(MemberImpl.class));
        }
        return nodeEngine;
    }

    private static NodeEngine nodeEngineWithMembers(Map<Address, MemberImpl> members) {
        NodeEngine nodeEngine = Mockito.mock(NodeEngine.class, Mockito.RETURNS_DEEP_STUBS);
        Mockito.when(nodeEngine.getClusterService().getMember(Mockito.any(Address.class)))
                .thenAnswer(invocation -> members.get(invocation.getArgument(0)));
        return nodeEngine;
    }

    private static MemberImpl memberWithUuid(UUID memberUuid) {
        MemberImpl member = Mockito.mock(MemberImpl.class);
        Mockito.when(member.getUuid()).thenReturn(memberUuid);
        return member;
    }

    private static WorkerProfile workerProfile(Address worker, SlotProfile[] assignedSlots) {
        return workerProfile(worker, assignedSlots, new SlotProfile[] {}, 0);
    }

    private static WorkerProfile versionedWorkerProfile(
            Address worker, SlotProfile[] unassignedSlots, long profileVersion) {
        return workerProfile(worker, new SlotProfile[] {}, unassignedSlots, profileVersion);
    }

    private static WorkerProfile workerProfile(
            Address worker,
            SlotProfile[] assignedSlots,
            SlotProfile[] unassignedSlots,
            long profileVersion) {
        WorkerProfile workerProfile =
                new WorkerProfile(
                        worker,
                        new ResourceProfile(),
                        new ResourceProfile(),
                        false,
                        assignedSlots,
                        unassignedSlots,
                        Collections.emptyMap());
        workerProfile.setProfileVersion(profileVersion);
        return workerProfile;
    }

    private static class TestResourceManager extends AbstractResourceManager {
        private static final String RESET_FAILURE_MESSAGE = "simulated reset failure";

        private final WorkerProfile refreshedWorkerProfile;
        private final WorkerProfile staleReleaseResponse;
        private final Set<Address> releaseFailures = ConcurrentHashMap.newKeySet();
        private final Set<Address> refreshFailures = ConcurrentHashMap.newKeySet();
        private final List<Address> refreshAddresses = new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<Object>> pendingReleaseResponses =
                new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<Object>> pendingRefreshResponses =
                new CopyOnWriteArrayList<>();
        private final boolean resetOperationFails;
        private boolean deferResponses;
        private int releaseCalls;
        private int refreshCalls;

        private TestResourceManager(
                NodeEngine nodeEngine,
                WorkerProfile initialWorkerProfile,
                WorkerProfile refreshedWorkerProfile)
                throws Exception {
            this(nodeEngine, initialWorkerProfile, refreshedWorkerProfile, true, false);
        }

        private TestResourceManager(
                NodeEngine nodeEngine,
                WorkerProfile initialWorkerProfile,
                WorkerProfile refreshedWorkerProfile,
                boolean registerInitialWorker,
                boolean resetOperationFails)
                throws Exception {
            super(nodeEngine, new EngineConfig());
            this.refreshedWorkerProfile = refreshedWorkerProfile;
            this.resetOperationFails = resetOperationFails;
            // The release mock answers with this stale snapshot under a foreign address,
            // so a master that (wrongly) applies the release response leaves a detectable
            // extra entry in registerWorker instead of being silently overwritten by the
            // later profile sync.
            this.staleReleaseResponse =
                    workerProfile(
                            new Address(
                                    initialWorkerProfile.getAddress().getHost(),
                                    initialWorkerProfile.getAddress().getPort() + 1),
                            initialWorkerProfile.getAssignedSlots());
            if (registerInitialWorker) {
                registerWorker.put(initialWorkerProfile.getAddress(), initialWorkerProfile);
            }
        }

        private void failReleaseFor(Address worker) {
            releaseFailures.add(worker);
        }

        private void failRefreshFor(Address worker) {
            refreshFailures.add(worker);
        }

        private void deferResponses() {
            deferResponses = true;
        }

        private void completeNextRelease() {
            pendingReleaseResponses.remove(0).complete(null);
        }

        @SuppressWarnings("unchecked")
        @Override
        protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
            if (operation instanceof ReleaseSlotOperation) {
                releaseCalls++;
                if (releaseFailures.contains(address)) {
                    CompletableFuture<Object> failed = new CompletableFuture<>();
                    failed.completeExceptionally(
                            new IllegalStateException("simulated release failure for " + address));
                    return (CompletableFuture<E>) failed;
                }
                if (deferResponses) {
                    CompletableFuture<Object> response = new CompletableFuture<>();
                    pendingReleaseResponses.add(response);
                    return (CompletableFuture<E>) response;
                }
                return (CompletableFuture<E>)
                        CompletableFuture.completedFuture(staleReleaseResponse);
            }
            if (operation instanceof SyncWorkerProfileOperation) {
                refreshCalls++;
                refreshAddresses.add(address);
                if (refreshFailures.contains(address)) {
                    CompletableFuture<Object> failed = new CompletableFuture<>();
                    failed.completeExceptionally(
                            new IllegalStateException(
                                    "simulated profile refresh failure for " + address));
                    return (CompletableFuture<E>) failed;
                }
                if (deferResponses) {
                    CompletableFuture<Object> response = new CompletableFuture<>();
                    pendingRefreshResponses.add(response);
                    return (CompletableFuture<E>) response;
                }
                return (CompletableFuture<E>)
                        CompletableFuture.completedFuture(refreshedWorkerProfile);
            }
            if (operation instanceof ResetResourceOperation && resetOperationFails) {
                CompletableFuture<Object> failed = new CompletableFuture<>();
                failed.completeExceptionally(new IllegalStateException(RESET_FAILURE_MESSAGE));
                return (CompletableFuture<E>) failed;
            }
            return (CompletableFuture<E>) CompletableFuture.completedFuture(null);
        }
    }
}
