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
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

public class FixSlotResourceTest extends AbstractSeaTunnelServerTest<FixSlotResourceTest> {

    private final int totalSlots = 3;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(totalSlots);
        seaTunnelConfig.getEngineConfig().setSlotServiceConfig(slotServiceConfig);
        return seaTunnelConfig;
    }

    @Test
    public void testEnoughResource() throws ExecutionException, InterruptedException {
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        // wait all slot ready
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    totalSlots, resourceManager.getUnassignedSlots(null).size());
                        });
        long jobId = System.currentTimeMillis();
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        List<SlotProfile> slotProfiles =
                resourceManager.applyResources(jobId, resourceProfiles, null).get();
        Assertions.assertEquals(slotProfiles.size(), 3);
        resourceManager.releaseResources(jobId, slotProfiles);
        Assertions.assertEquals(
                0, ((AbstractResourceManager) resourceManager).fixedSlotReservationCount());
    }

    @Test
    public void testNotEnoughResource() throws ExecutionException, InterruptedException {
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        long jobId = System.currentTimeMillis();
        List<ResourceProfile> resourceProfiles = new ArrayList<>();
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        resourceProfiles.add(new ResourceProfile());
        try {
            resourceManager.applyResources(jobId, resourceProfiles, null).get();
        } catch (ExecutionException e) {
            Assertions.assertTrue(e.getMessage().contains("NoEnoughResourceException"));
        }
        // wait for release resource complete
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    totalSlots, resourceManager.getUnassignedSlots(null).size());
                            Assertions.assertEquals(
                                    0,
                                    ((AbstractResourceManager) resourceManager)
                                            .fixedSlotReservationCount());
                        });
        resourceProfiles.remove(0);
        List<SlotProfile> slotProfiles =
                resourceManager.applyResources(jobId, resourceProfiles, null).get();
        Assertions.assertEquals(slotProfiles.size(), 3);
        resourceManager.releaseResources(jobId, slotProfiles);
        Assertions.assertEquals(
                0, ((AbstractResourceManager) resourceManager).fixedSlotReservationCount());
    }

    @Test
    public void testConcurrentFixedSlotRequestsLeaveNoReservations() throws Exception {
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    totalSlots, resourceManager.getUnassignedSlots(null).size());
                        });

        long baseJobId = System.nanoTime();
        List<Long> jobIds = new ArrayList<>();
        List<
                        org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture<
                                List<SlotProfile>>>
                requests = new ArrayList<>();
        for (int i = 0; i < totalSlots; i++) {
            long jobId = baseJobId + i;
            jobIds.add(jobId);
            List<ResourceProfile> resourceProfiles = new ArrayList<>();
            resourceProfiles.add(new ResourceProfile());
            requests.add(resourceManager.applyResources(jobId, resourceProfiles, null));
        }

        List<SlotProfile> assigned = new ArrayList<>();
        Set<Integer> assignedIds = new HashSet<>();
        try {
            for (int i = 0; i < requests.size(); i++) {
                List<SlotProfile> slots = requests.get(i).get(20, TimeUnit.SECONDS);
                Assertions.assertEquals(1, slots.size());
                assigned.add(slots.get(0));
                Assertions.assertTrue(assignedIds.add(slots.get(0).getSlotID()));
            }
            Assertions.assertEquals(totalSlots, assignedIds.size());
        } finally {
            for (int i = 0; i < assigned.size(); i++) {
                List<SlotProfile> owned = new ArrayList<>();
                owned.add(assigned.get(i));
                resourceManager.releaseResources(jobIds.get(i), owned);
            }
        }
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    totalSlots, resourceManager.getUnassignedSlots(null).size());
                            Assertions.assertEquals(
                                    0,
                                    ((AbstractResourceManager) resourceManager)
                                            .fixedSlotReservationCount());
                        });
    }

    @Test
    public void testResetKeepsLiveSlotAssignment() {
        assertResetKeepsLiveSlotAssignment(() -> server.getSlotService().reset());
    }

    @Test
    public void testResetResourceOperationKeepsLiveSlotAssignment() {
        assertResetKeepsLiveSlotAssignment(this::sendResetResourceOperation);
    }

    @Test
    public void testResetResourceOperationOnEmptyWorkerCanAllocate() {
        SlotService slotService = server.getSlotService();
        // Other tests release their slots asynchronously.
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        0,
                                        slotService.getWorkerProfile().getAssignedSlots().length));
        Set<String> sequencesBeforeReset =
                slotSequences(slotService.getWorkerProfile().getUnassignedSlots());

        sendResetResourceOperation();

        WorkerProfile workerProfile = slotService.getWorkerProfile();
        Assertions.assertEquals(0, workerProfile.getAssignedSlots().length);
        Assertions.assertEquals(totalSlots, workerProfile.getUnassignedSlots().length);
        Set<String> sequencesAfterReset = slotSequences(workerProfile.getUnassignedSlots());
        sequencesAfterReset.retainAll(sequencesBeforeReset);
        Assertions.assertTrue(
                sequencesAfterReset.isEmpty(), "an idle worker should be rebuilt on reset");

        long jobId = System.currentTimeMillis();
        SlotProfile slot = slotService.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(slot);
        try {
            Assertions.assertNotNull(slotService.getSlotContext(slot));
        } finally {
            slotService.releaseSlot(jobId, slot);
        }
    }

    @Test
    public void testMasterStartupSyncReclaimsOnlySlotsOfFinishedJobs() {
        SlotService slotService = server.getSlotService();
        StandaloneResourceManager resourceManager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig());
        IMap<Long, JobInfo> runningJobInfo =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        // Other tests release their slots asynchronously.
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        0,
                                        slotService.getWorkerProfile().getAssignedSlots().length));
        long runningJobId = System.currentTimeMillis();
        long finishedJobId = runningJobId + 1;
        runningJobInfo.put(runningJobId, new JobInfo(System.currentTimeMillis(), null));
        SlotProfile tracked =
                slotService.requestSlot(runningJobId, new ResourceProfile()).getSlotProfile();
        SlotProfile orphan =
                slotService.requestSlot(finishedJobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(tracked);
        Assertions.assertNotNull(orphan);
        try {
            // On takeover the startup sync registers this worker before its first heartbeat.
            resourceManager.syncExistingWorkerProfiles();
            Assertions.assertTrue(
                    resourceManager
                            .getRegisterWorker()
                            .containsKey(slotService.getWorkerProfile().getAddress()));
            Assertions.assertTrue(isAssigned(slotService, orphan));
            resourceManager.heartbeat(slotService.getWorkerProfile());

            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                SlotProfile[] assigned =
                                        slotService.getWorkerProfile().getAssignedSlots();
                                Assertions.assertEquals(1, assigned.length);
                                Assertions.assertEquals(
                                        tracked.getSlotID(), assigned[0].getSlotID());
                                Assertions.assertEquals(
                                        tracked.getSequence(), assigned[0].getSequence());
                                Assertions.assertEquals(runningJobId, assigned[0].getOwnerJobID());
                            });
            Assertions.assertNotNull(slotService.getSlotContext(tracked));
        } finally {
            slotService.releaseSlot(runningJobId, tracked);
            if (isAssigned(slotService, orphan)) {
                slotService.releaseSlot(finishedJobId, orphan);
            }
            runningJobInfo.remove(runningJobId);
        }
    }

    @Test
    public void testFailedReleaseOfFinishedJobSlotIsRetriedOnNextHeartbeat() {
        SlotService slotService = server.getSlotService();
        IMap<Long, JobInfo> runningJobInfo =
                nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_RUNNING_JOB_INFO);
        // Other tests release their slots asynchronously.
        await().atMost(20000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        0,
                                        slotService.getWorkerProfile().getAssignedSlots().length));
        long runningJobId = System.currentTimeMillis();
        long finishedJobId = runningJobId + 1;
        runningJobInfo.put(runningJobId, new JobInfo(System.currentTimeMillis(), null));
        SlotProfile tracked =
                slotService.requestSlot(runningJobId, new ResourceProfile()).getSlotProfile();
        SlotProfile orphan =
                slotService.requestSlot(finishedJobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(tracked);
        Assertions.assertNotNull(orphan);
        AtomicInteger releaseCalls = new AtomicInteger();
        // A master that has not registered this worker yet, whose first release fails.
        ResourceManager resourceManager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    public CompletableFuture<Void> releaseResource(
                            long jobId, SlotProfile profile) {
                        if (releaseCalls.getAndIncrement() == 0) {
                            CompletableFuture<Void> failed = new CompletableFuture<>();
                            failed.completeExceptionally(new RuntimeException("release failed"));
                            return failed;
                        }
                        return super.releaseResource(jobId, profile);
                    }
                };
        try {
            // The worker registers while busy, so its reset is skipped and the release fails.
            resourceManager.heartbeat(slotService.getWorkerProfile());
            Assertions.assertEquals(1, releaseCalls.get());
            Assertions.assertTrue(isAssigned(slotService, orphan));

            // An ordinary heartbeat retries the release.
            resourceManager.heartbeat(slotService.getWorkerProfile());

            await().atMost(20000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                SlotProfile[] assigned =
                                        slotService.getWorkerProfile().getAssignedSlots();
                                Assertions.assertEquals(1, assigned.length);
                                Assertions.assertEquals(
                                        tracked.getSlotID(), assigned[0].getSlotID());
                                Assertions.assertEquals(
                                        tracked.getSequence(), assigned[0].getSequence());
                                Assertions.assertEquals(runningJobId, assigned[0].getOwnerJobID());
                            });
            Assertions.assertEquals(2, releaseCalls.get());
            Assertions.assertNotNull(slotService.getSlotContext(tracked));
        } finally {
            slotService.releaseSlot(runningJobId, tracked);
            if (isAssigned(slotService, orphan)) {
                slotService.releaseSlot(finishedJobId, orphan);
            }
            runningJobInfo.remove(runningJobId);
        }
    }

    @Test
    public void testLateReclaimFailureDoesNotRetryOnReplacementWorker() {
        SlotService service = server.getSlotService();
        await().atMost(20, TimeUnit.SECONDS)
                .until(() -> service.getWorkerProfile().getAssignedSlots().length == 0);
        long jobId = System.currentTimeMillis();
        SlotProfile orphan = service.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(orphan);
        CompletableFuture<Void> lateRelease = new CompletableFuture<>();
        AtomicInteger attempts = new AtomicInteger();
        StandaloneResourceManager manager =
                new StandaloneResourceManager(nodeEngine, new EngineConfig()) {
                    @Override
                    public CompletableFuture<Void> releaseResource(long owner, SlotProfile slot) {
                        return attempts.incrementAndGet() == 1
                                ? lateRelease
                                : CompletableFuture.completedFuture(null);
                    }
                };
        try {
            WorkerProfile profile = service.getWorkerProfile();
            manager.heartbeat(profile);
            Assertions.assertEquals(1, attempts.get());
            MembershipServiceEvent departure =
                    Mockito.mock(MembershipServiceEvent.class, Mockito.RETURNS_DEEP_STUBS);
            Mockito.when(departure.getMember().getAddress()).thenReturn(profile.getAddress());
            manager.memberRemoved(departure);

            // The replacement registers through the normal heartbeat path and finishes its own
            // attempt.
            manager.heartbeat(profile);
            Assertions.assertEquals(2, attempts.get());
            lateRelease.completeExceptionally(new IllegalStateException("old worker departed"));
            manager.heartbeat(profile);
            Assertions.assertEquals(
                    2, attempts.get(), "The old attempt must not requeue this address");
            Assertions.assertTrue(isAssigned(service, orphan));
        } finally {
            service.releaseSlot(jobId, orphan);
        }
    }

    private static boolean isAssigned(SlotService slotService, SlotProfile slot) {
        return Arrays.stream(slotService.getWorkerProfile().getAssignedSlots())
                .anyMatch(
                        s ->
                                s.getSlotID() == slot.getSlotID()
                                        && s.getSequence().equals(slot.getSequence()));
    }

    private void assertResetKeepsLiveSlotAssignment(Runnable reset) {
        SlotService slotService = server.getSlotService();
        long jobId = System.currentTimeMillis();
        SlotProfile slot = slotService.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        Assertions.assertNotNull(slot);
        try {
            reset.run();

            WorkerProfile workerProfile = slotService.getWorkerProfile();
            Assertions.assertEquals(1, workerProfile.getAssignedSlots().length);
            SlotProfile assigned = workerProfile.getAssignedSlots()[0];
            Assertions.assertEquals(slot.getSlotID(), assigned.getSlotID());
            Assertions.assertEquals(slot.getSequence(), assigned.getSequence());
            Assertions.assertEquals(totalSlots - 1, workerProfile.getUnassignedSlots().length);
            Assertions.assertNotNull(slotService.getSlotContext(slot));
        } finally {
            slotService.releaseSlot(jobId, slot);
        }
    }

    private void sendResetResourceOperation() {
        NodeEngineUtil.sendOperationToMemberNode(
                        nodeEngine, new ResetResourceOperation(), nodeEngine.getThisAddress())
                .join();
    }

    private static Set<String> slotSequences(SlotProfile[] slots) {
        return Arrays.stream(slots).map(SlotProfile::getSequence).collect(Collectors.toSet());
    }
}
