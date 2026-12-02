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

package org.apache.seatunnel.engine.server.master;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.service.slot.SlotService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Fixed-slot declarative matching: a pipeline that cannot be satisfied registers into the {@link
 * ResourceMatcher} without sending any request, and the matcher grants its whole slot set once the
 * worker truth can satisfy it.
 */
public class JobMasterFixedSlotMatcherTest
        extends AbstractSeaTunnelServerTest<JobMasterFixedSlotMatcherTest> {

    private static final int SLOT_NUM = 5;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }

    /** With zero free slots the whole-job pre-apply must decline instead of starting empty. */
    @Test
    void wholeJobStaysPendingWhenNoFreeSlotsRemain() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-matcher-guard").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM);

        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(jobMaster.preApplyResources());
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
        }
    }

    /**
     * A waiting pipeline registered into the matcher is granted its whole slot set by one
     * synchronous match attempt once the free-slot view can satisfy it — no partial holding.
     */
    @Test
    void tryAllocateGrantsWholePipelineWhenFreeSlotsSuffice() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-matcher-grant").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        // Leave one free slot: less than the pipeline's task-group demand.
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM - 1);

        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            Assertions.assertFalse(jobMaster.preApplyResources());
            Assertions.assertFalse(jobMaster.prepareWaitingPipeline(subPlan));
            Assertions.assertFalse(jobMaster.isPipelinePreApplied(subPlan));

            resourceManager.releaseResources(jobId + 1, blockerSlots).join();

            Assertions.assertTrue(jobMaster.tryAllocateWaitingPipeline(subPlan));
            Assertions.assertFalse(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
            Assertions.assertTrue(jobMaster.isPipelinePreApplied(subPlan));
        } finally {
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * The matcher trigger fires on worker-truth updates: a registered pipeline is granted without
     * any explicit caller action once slots free up (release acknowledgments flow through the same
     * heartbeat path).
     */
    @Test
    void matcherGrantsRegisteredPipelineOnTruthChange() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-matcher-trigger").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM);

        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            Assertions.assertFalse(jobMaster.preApplyResources());
            // production flow: the pipeline state process registers itself when it reaches the
            // SCHEDULED branch and finds no pre-applied slots
            subPlan.startSubPlanStateProcess();
            Assertions.assertFalse(jobMaster.isPipelinePreApplied(subPlan));

            resourceManager.releaseResources(jobId + 1, blockerSlots).join();

            // Release acknowledgments flow through the heartbeat path, so the truth listener is
            // already triggered; poll for the asynchronous match round to grant the pipeline.
            long deadline = System.currentTimeMillis() + 10_000;
            while (!jobMaster.isPipelinePreApplied(subPlan)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(200);
            }
            assertTrue(
                    jobMaster.isPipelinePreApplied(subPlan),
                    "matcher should grant the registered pipeline after slots were freed");
        } finally {
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A slot request must not mark the worker slot service uninitialized: a later master-failover
     * reset would otherwise close() and init() the service and wipe the assigned-slot table while
     * running tasks still own those slots.
     */
    @Test
    void slotRequestKeepsServiceInitializedAgainstFailoverReset() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-service-reset").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        SlotProfile slot = resourceManager.applyResource(jobId, new ResourceProfile(), null).get();
        try {
            SlotService slotService = server.getSlotService();
            Assertions.assertNotNull(slotService);

            slotService.reset();

            Assertions.assertTrue(resourceManager.slotActiveCheck(slot));
        } finally {
            resourceManager.releaseResource(jobId, slot).join();
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_inmemory_with_sleep.conf",
                        "fixed_slot_matcher_deployment",
                        jobId);
        JobImmutableInformation jobImmutableInformation =
                new JobImmutableInformation(
                        jobId,
                        "Test",
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        return nodeEngine.getSerializationService().toData(jobImmutableInformation);
    }

    private JobMaster newJobMaster(long jobId) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");
        IMap<PipelineLocation, java.util.Map<TaskGroupLocation, SlotProfile>>
                ownedSlotProfilesIMap =
                        nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");

        return new JobMaster(
                jobId,
                createJobImmutableInformationData(jobId),
                nodeEngine,
                ForkJoinPool.commonPool(),
                server.getCoordinatorService().getResourceManager(),
                server.getCoordinatorService().getJobHistoryService(),
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                ownedSlotProfilesIMap,
                nodeEngine.getHazelcastInstance().getMap("runningJobInfo"),
                loadSeaTunnelConfig().getEngineConfig(),
                server);
    }

    /** Occupies up to {@code max} fixed slots and stops when allocation is exhausted. */
    private List<SlotProfile> occupySlots(ResourceManager resourceManager, long jobId, int max)
            throws Exception {
        List<SlotProfile> slots = new ArrayList<>();
        for (int index = 0; index < max; index++) {
            try {
                slots.add(resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            } catch (ExecutionException exception) {
                if (exception.getCause() instanceof NoEnoughResourceException) {
                    return slots;
                }
                throw exception;
            }
        }
        return slots;
    }

    private void releasePreAppliedSlots(
            ResourceManager resourceManager, JobMaster jobMaster, long jobId) {
        List<SlotProfile> slots = new ArrayList<>();
        jobMaster
                .getPhysicalPlan()
                .getPreApplyResourceFutures()
                .forEach(
                        (location, future) -> {
                            try {
                                if (future != null && future.join() != null) {
                                    slots.add(future.join());
                                }
                            } catch (Exception ignored) {
                                // failed futures hold no slots
                            }
                        });
        if (!slots.isEmpty()) {
            resourceManager.releaseResources(jobId, slots).join();
        }
    }
}
