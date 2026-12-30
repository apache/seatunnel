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
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.exception.TaskGroupContextNotFoundException;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TestTask;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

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

    private TaskGroupImmutableInformation deployment(TaskGroupLocation group) {
        return new TaskGroupImmutableInformation(
                group.getJobId(),
                1L,
                TaskGroupType.DEFAULT,
                group,
                "late-deploy",
                Collections.singletonList(
                        nodeEngine
                                .getSerializationService()
                                .toData(new TestTask(new AtomicBoolean(true), 0, false))),
                Collections.singletonList(Collections.emptySet()),
                Collections.singletonList(Collections.emptySet()));
    }

    @Test
    void cancelBeforeDeployClosesTheOriginalAllocation() throws Exception {
        controlBeforeDeployment(true);
    }

    @Test
    void cleanupBeforeDeployClosesTheOriginalAllocation() throws Exception {
        controlBeforeDeployment(false);
    }

    private void controlBeforeDeployment(boolean cancel) throws Exception {
        SlotService slots = server.getSlotService();
        long jobId = cancel ? 871L : 872L;
        SlotProfile slot = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        try {
            TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1);
            TaskExecutionService tasks = slots.getSlotContext(slot).getTaskExecutionService();
            String sequence = slot.getSequence();
            TaskGroupImmutableInformation deployment = deployment(group);

            // Hold the original deployment after slot lookup until its control RPC returns.
            for (int delivery = 0; delivery < 2; delivery++) {
                nodeEngine
                        .getOperationService()
                        .createInvocationBuilder(
                                SeaTunnelServer.SERVICE_NAME,
                                cancel
                                        ? new CancelTaskOperation(group, 1L, sequence)
                                        : new CleanTaskGroupContextOperation(group, 1L, sequence),
                                nodeEngine.getThisAddress())
                        .invoke()
                        .get(10, TimeUnit.SECONDS);
            }
            TaskDeployState late = tasks.deployAllocated(deployment, sequence);
            Assertions.assertFalse(
                    late.isSuccess(), "Accepted late deployment after control acknowledgement");
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> tasks.getActiveExecutionContext(group));
        } finally {
            slots.releaseSlot(jobId, slot);
        }
    }

    @Test
    public void testFixedSlotRejectsPreviousAllocationOfSameJob() {
        SlotService slots = server.getSlotService();
        long jobId = 42L;
        SlotProfile first = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        String sequence = first.getSequence();
        // The old RPC has already passed slot lookup when the restore reassigns its slot.
        TaskExecutionService execution = slots.getSlotContext(first).getTaskExecutionService();
        slots.releaseSlot(jobId, first);
        SlotProfile current = slots.requestSlot(jobId, new ResourceProfile()).getSlotProfile();
        try {
            Assertions.assertEquals(first.getSlotID(), current.getSlotID());
            Assertions.assertEquals(sequence, first.getSequence());
            Assertions.assertNotEquals(sequence, current.getSequence());
            Assertions.assertThrows(
                    WrongTargetSlotException.class, () -> slots.getSlotContext(first));
            TaskGroupLocation group = new TaskGroupLocation(jobId, 1, 1);
            TaskGroupImmutableInformation deployment = deployment(group);
            TaskDeployState result = execution.deployAllocated(deployment, sequence);
            Assertions.assertFalse(result.isSuccess());
            Assertions.assertTrue(result.getThrowableMsg().contains(sequence));
            Assertions.assertThrows(
                    TaskGroupContextNotFoundException.class,
                    () -> execution.getActiveExecutionContext(group));
            Assertions.assertNotNull(slots.getSlotContext(current));
        } finally {
            slots.releaseSlot(jobId, current);
        }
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
        ExecutionException failure =
                Assertions.assertThrows(
                        ExecutionException.class,
                        () -> resourceManager.applyResources(jobId, resourceProfiles, null).get());
        Assertions.assertTrue(failure.getMessage().contains("NoEnoughResourceException"));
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
}
