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
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.execution.WorkerJobTable;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotContext;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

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
    public void testReusedSlotRejectsExpiredDeploymentAndRelease() {
        DefaultSlotService slots = singleSlotService(server.getTaskExecutionService());
        WorkerJobTable jobs = server.getTaskExecutionService().getJobTable();
        long jobId = System.nanoTime();
        try {
            SlotProfile previous = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
            SlotContext expired = slots.getSlotContext(previous);
            Assertions.assertTrue(jobs.containsJob(jobId));
            Assertions.assertNull(
                    slots.requestSlot(jobId + 1, new ResourceProfile()).getSlotProfile());
            Assertions.assertFalse(jobs.containsJob(jobId + 1));
            slots.releaseSlot(jobId, previous);
            Assertions.assertFalse(jobs.containsJob(jobId));

            SlotProfile current = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
            SlotContext active = slots.getSlotContext(current);
            Assertions.assertEquals(previous.getSlotID(), current.getSlotID());
            Assertions.assertEquals(expired.getSequence(), previous.getSequence());
            Assertions.assertNotEquals(expired.getSequence(), active.getSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> expired.ensureValid(jobId));
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(previous));
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.releaseSlot(jobId, previous));

            SlotProfile wrongOwner =
                    new SlotProfile(
                            current.getWorker(),
                            current.getSlotID(),
                            current.getResourceProfile(),
                            current.getSequence());
            wrongOwner.assign(jobId + 1);
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(wrongOwner));
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.releaseSlot(jobId + 1, current));
            Assertions.assertSame(active, slots.getSlotContext(current));
            active.ensureValid(jobId);
            Assertions.assertTrue(jobs.containsJob(jobId));
        } finally {
            slots.close();
        }
        Assertions.assertFalse(jobs.containsJob(jobId));
    }

    @Test
    public void testSlotResetPreservesIndependentDeploymentReference() {
        DefaultSlotService slots = singleSlotService(server.getTaskExecutionService());
        WorkerJobTable jobs = server.getTaskExecutionService().getJobTable();
        long jobId = System.nanoTime();
        try {
            SlotProfile first = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
            SlotContext context = slots.getSlotContext(first);
            try (WorkerJobTable.Deployment ignored = jobs.beginDeployment(context.getJobSlot())) {
                slots.reset();
                Assertions.assertThrows(
                        WrongTargetSlotException.class, () -> context.ensureValid(jobId));
                Assertions.assertTrue(jobs.containsJob(jobId));
                SlotProfile next =
                        slots.requestSlot(jobId + 1, new ResourceProfile()).getSlotProfile();
                SlotContext replacement = slots.getSlotContext(next);
                slots.close();
                slots.reset();
                Assertions.assertThrows(
                        WrongTargetSlotException.class, () -> replacement.ensureValid(jobId + 1));
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () -> slots.requestSlot(jobId + 1, new ResourceProfile()));
                Assertions.assertFalse(jobs.containsJob(jobId + 1));
                Assertions.assertTrue(jobs.containsJob(jobId));
            }
            Assertions.assertFalse(jobs.containsJob(jobId));
        } finally {
            slots.close();
        }
    }

    @Test
    public void testStoppedJobAdmissionAllowsSlotReturnAndLeavesCapacityIntact() {
        WorkerJobTable jobs = new WorkerJobTable(server.getClassLoaderService());
        TaskExecutionService tasks = Mockito.mock(TaskExecutionService.class);
        Mockito.when(tasks.getJobTable()).thenReturn(jobs);
        DefaultSlotService slots = singleSlotService(tasks);
        long jobId = System.nanoTime();
        try {
            SlotProfile current = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
            jobs.close();
            slots.releaseSlot(jobId, current);
            Assertions.assertFalse(jobs.containsJob(jobId));
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () -> slots.requestSlot(jobId, new ResourceProfile()));
            Assertions.assertEquals(0, slots.getWorkerProfile().getAssignedSlots().length);
            Assertions.assertEquals(1, slots.getWorkerProfile().getUnassignedSlots().length);
        } finally {
            slots.close();
            jobs.close();
        }
    }

    /** Exercises real worker bookkeeping without advertising a second slot pool to the master. */
    private DefaultSlotService singleSlotService(TaskExecutionService tasks) {
        SlotServiceConfig config = new SlotServiceConfig();
        config.setDynamicSlot(false);
        config.setSlotNum(1);
        DefaultSlotService slots =
                Mockito.spy(new DefaultSlotService(server.getNodeEngine(), tasks, config));
        Mockito.doReturn(Mockito.mock(InvocationFuture.class))
                .when(slots)
                .sendToMaster(Mockito.any());
        slots.init();
        return slots;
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
