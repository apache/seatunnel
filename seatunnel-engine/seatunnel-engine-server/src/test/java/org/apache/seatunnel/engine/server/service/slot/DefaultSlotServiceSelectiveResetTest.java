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

package org.apache.seatunnel.engine.server.service.slot;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Verifies that a reset boundary recycles only assignments whose owner job is gone.
 *
 * <p>The tests drive the real slot service of a fixed-slot cluster. The locally-running-task check
 * is driven with a mocked {@link TaskExecutionService} because deploying a real task group would
 * not produce a deterministic boundary.
 */
public class DefaultSlotServiceSelectiveResetTest
        extends AbstractSeaTunnelServerTest<DefaultSlotServiceSelectiveResetTest> {

    private static final int SLOT_NUM = 4;
    private static final long LIVE_JOB_ID = 9001L;
    private static final long DEAD_JOB_ID = 9002L;
    private static final long OTHER_JOB_ID = 9003L;
    private static final ResourceProfile REQUEST = new ResourceProfile(CPU.of(0), Memory.of(1024));

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }

    @Test
    void testResetKeepsLiveJobAssignmentAndContext() {
        SlotService slotService = server.getSlotService();
        SlotProfile slot = requestSlot(slotService, LIVE_JOB_ID);
        try {
            slotService.reset(Collections.singleton(slot));

            Assertions.assertTrue(isAssigned(slotService, slot));
            // The context survives too: a re-initialized service would have cleared it and made
            // the restored master fail its slot lookup.
            Assertions.assertDoesNotThrow(() -> slotService.getSlotContext(slot));
            // Same assignment identity, not a new one.
            Assertions.assertEquals(
                    slot.getSequence(),
                    Arrays.stream(slotService.getWorkerProfile().getAssignedSlots())
                            .filter(s -> s.getSlotID() == slot.getSlotID())
                            .findFirst()
                            .map(SlotProfile::getSequence)
                            .orElseThrow(AssertionError::new));
        } finally {
            releaseQuietly(slotService, LIVE_JOB_ID, slot);
        }
    }

    @Test
    void testResetRecyclesAssignmentMissingFromMasterOwnershipView() {
        SlotService slotService = server.getSlotService();
        SlotProfile slot = requestSlot(slotService, LIVE_JOB_ID);

        // The master still tracks the job as live, but this grant only ever lived in the old
        // master's memory: ownedSlotProfilesIMap has no entry for it. A job-level check would keep
        // the slot (and strand the capacity); identity matching must reclaim it.
        slotService.reset(Collections.emptySet());

        Assertions.assertFalse(isAssigned(slotService, slot));
        Assertions.assertThrows(
                WrongTargetSlotException.class, () -> slotService.getSlotContext(slot));
        Assertions.assertTrue(isUnassigned(slotService, slot));
    }

    @Test
    void testResetMatchesAllocationIdentityNotJustJobAndSlotId() {
        SlotService slotService = server.getSlotService();
        SlotProfile slot = requestSlot(slotService, LIVE_JOB_ID);
        try {
            // Same job and slot id, different allocation sequence: a persisted mapping of an older
            // allocation. It must not keep the current assignment.
            SlotProfile staleView =
                    new SlotProfile(
                            slot.getWorker(),
                            slot.getSlotID(),
                            slot.getResourceProfile(),
                            "stale-allocation-sequence");

            slotService.reset(Collections.singleton(staleView));

            Assertions.assertFalse(isAssigned(slotService, slot));
        } finally {
            releaseQuietly(slotService, LIVE_JOB_ID, slot);
        }
    }

    @Test
    void testResetRecyclesAssignmentOfDeadJob() {
        SlotService slotService = server.getSlotService();
        SlotProfile slot = requestSlot(slotService, DEAD_JOB_ID);

        slotService.reset(Collections.emptySet());

        Assertions.assertFalse(isAssigned(slotService, slot));
        Assertions.assertThrows(
                WrongTargetSlotException.class, () -> slotService.getSlotContext(slot));
        // Fixed slots return to the pool and are allocatable again.
        Assertions.assertTrue(isUnassigned(slotService, slot));

        SlotProfile reused = requestSlot(slotService, OTHER_JOB_ID);
        releaseQuietly(slotService, OTHER_JOB_ID, reused);
    }

    @Test
    void testResetWithoutLiveJobViewKeepsEveryAssignment() {
        SlotService slotService = server.getSlotService();
        SlotProfile slot = requestSlot(slotService, DEAD_JOB_ID);
        try {
            // The compatibility entry point carried no view in older masters: keeping the
            // assignment is the only safe choice.
            slotService.reset();

            Assertions.assertTrue(isAssigned(slotService, slot));
            Assertions.assertDoesNotThrow(() -> slotService.getSlotContext(slot));
        } finally {
            releaseQuietly(slotService, DEAD_JOB_ID, slot);
        }
    }

    @Test
    void testResetKeepsAssignmentWithLocallyRunningTaskEvenWhenMasterViewLags()
            throws UnknownHostException {
        NodeEngineImpl mockedNodeEngine = mock(NodeEngineImpl.class);
        HazelcastInstance mockedHazelcast = mock(HazelcastInstance.class);
        MemberImpl mockedMember = mock(MemberImpl.class);
        when(mockedNodeEngine.getHazelcastInstance()).thenReturn(mockedHazelcast);
        when(mockedHazelcast.getName()).thenReturn("selective-reset-local-check");
        when(mockedNodeEngine.getThisAddress()).thenReturn(new Address("127.0.0.1", 5701));
        when(mockedNodeEngine.getLocalMember()).thenReturn(mockedMember);
        when(mockedMember.getAttributes()).thenReturn(Collections.emptyMap());
        TaskExecutionService taskExecutionService = mock(TaskExecutionService.class);
        when(taskExecutionService.hasActiveJob(LIVE_JOB_ID)).thenReturn(true);

        SlotServiceConfig config = new SlotServiceConfig();
        config.setDynamicSlot(false);
        config.setSlotNum(1);
        DefaultSlotService slotService =
                new DefaultSlotService(mockedNodeEngine, taskExecutionService, config);
        slotService.init();
        try {
            SlotProfile slot = requestSlot(slotService, LIVE_JOB_ID);

            // The master's view does not contain the job yet, but the worker is still running it.
            slotService.reset(Collections.emptySet());

            Assertions.assertTrue(isAssigned(slotService, slot));
            Assertions.assertDoesNotThrow(() -> slotService.getSlotContext(slot));
        } finally {
            slotService.close();
        }
    }

    private SlotProfile requestSlot(SlotService slotService, long jobId) {
        SlotProfile slot = slotService.requestSlot(jobId, REQUEST).getSlotProfile();
        Assertions.assertNotNull(slot, "expected a free fixed slot for job " + jobId);
        return slot;
    }

    private void releaseQuietly(SlotService slotService, long jobId, SlotProfile slot) {
        try {
            slotService.releaseSlot(jobId, slot);
        } catch (WrongTargetSlotException ignored) {
            // The reset boundary already recycled the assignment.
        }
    }

    private boolean isAssigned(SlotService slotService, SlotProfile slot) {
        WorkerProfile profile = slotService.getWorkerProfile();
        return profile.getAssignedSlots() != null
                && Arrays.stream(profile.getAssignedSlots())
                        .anyMatch(
                                s ->
                                        s.getSlotID() == slot.getSlotID()
                                                && s.getSequence().equals(slot.getSequence()));
    }

    private boolean isUnassigned(SlotService slotService, SlotProfile slot) {
        WorkerProfile profile = slotService.getWorkerProfile();
        Set<Integer> unassignedSlotIds = new HashSet<>();
        if (profile.getUnassignedSlots() != null) {
            Arrays.stream(profile.getUnassignedSlots())
                    .forEach(s -> unassignedSlotIds.add(s.getSlotID()));
        }
        return unassignedSlotIds.contains(slot.getSlotID());
    }
}
