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

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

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
    public void testDeploymentRequiresCurrentAllocationEvenForSameJob() {
        SlotService slots = server.getSlotService();
        await().atMost(20, TimeUnit.SECONDS)
                .until(() -> slots.getWorkerProfile().getUnassignedSlots().length == totalSlots);
        long jobId = System.nanoTime();
        ResourceProfile resources = new ResourceProfile();
        List<SlotProfile> held = new ArrayList<>();
        try {
            // Leave a single slot available so the same job must reuse its previous slot ID.
            for (int i = 1; i < totalSlots; i++) {
                held.add(slots.requestSlot(jobId, resources).getSlotProfile());
            }
            SlotProfile previous = slots.requestSlot(jobId, resources).getSlotProfile();
            String previousSequence = previous.getSequence();
            slots.releaseSlot(jobId, previous);
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(previous));

            SlotProfile current = slots.requestSlot(jobId, resources).getSlotProfile();
            held.add(current);
            Assertions.assertEquals(previous.getSlotID(), current.getSlotID());
            Assertions.assertNotEquals(previousSequence, current.getSequence());
            SlotContext context = slots.getSlotContext(current);
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(previous));

            SlotProfile wrongOwner =
                    new SlotProfile(
                            current.getWorker(),
                            current.getSlotID(),
                            current.getResourceProfile(),
                            current.getSequence());
            wrongOwner.assign(jobId + 1);
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(wrongOwner));
            Assertions.assertSame(context, slots.getSlotContext(current));
        } finally {
            held.forEach(slot -> slots.releaseSlot(jobId, slot));
        }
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
}
