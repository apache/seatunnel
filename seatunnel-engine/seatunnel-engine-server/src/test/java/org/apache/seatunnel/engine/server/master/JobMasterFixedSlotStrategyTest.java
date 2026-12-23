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
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.Collections;
import java.util.concurrent.ForkJoinPool;

/**
 * The fixed-slot declarative pre-apply routes slot requests through the same allocation strategies
 * as the dynamic mode. The strategies keep their assigned-slot bookkeeping per job and create it
 * lazily on the first job-scoped {@code selectWorker}, so a fixed-slot pre-apply must allocate and
 * reset its own bookkeeping with nothing installed by any caller: before that laziness existed, a
 * null bookkeeping map made {@code selectWorker} throw an NPE on the first allocation attempt — the
 * pending-job-schedule thread then kept erroring forever and the job never started.
 */
public class JobMasterFixedSlotStrategyTest
        extends AbstractSeaTunnelServerTest<JobMasterFixedSlotStrategyTest> {

    private static final int SLOT_NUM = 5;

    @Override
    public SeaTunnelConfig loadSeaTunnelConfig() {
        SeaTunnelConfig seaTunnelConfig = super.loadSeaTunnelConfig();
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setSlotNum(SLOT_NUM);
        slotServiceConfig.setAllocateStrategy(AllocateStrategy.SLOT_RATIO);
        return seaTunnelConfig;
    }

    @Test
    void fixedSlotPreApplyAllocatesWithoutInstalledStrategyBookkeeping() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-strategy-init").newId();
        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        try {
            // The strategy holds no caller-installed bookkeeping here: this fresh coordinator's
            // strategy was never handed a map, and no pre-apply installs one any more. The whole
            // pre-apply therefore exercises the lazy per-job bookkeeping end to end — an NPE here
            // is exactly the regression this test pins.
            Assertions.assertTrue(jobMaster.preApplyResources());
            Assertions.assertTrue(jobMaster.isPipelinePreApplied(subPlan));

            // The per-job reset is a public no-throw contract of the resource manager: safe to
            // call repeatedly, standalone and out of order with allocation rounds.
            Assertions.assertDoesNotThrow(() -> resourceManager.resetSlotAllocationState(jobId));
            Assertions.assertDoesNotThrow(() -> resourceManager.resetSlotAllocationState(jobId));
        } finally {
            resourceManager.resetSlotAllocationState(jobId);
            releasePreAppliedSlots(jobMaster, jobId);
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_inmemory_with_sleep.conf",
                        "fixed_slot_strategy_deployment",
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

    private void releasePreAppliedSlots(JobMaster jobMaster, long jobId) {
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        java.util.List<SlotProfile> slots = new java.util.ArrayList<>();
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
