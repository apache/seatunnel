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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.core.HazelcastException;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/** Verifies that a restored master keeps using active fixed slots owned by its job. */
public class JobMasterMasterFailoverResourceTest
        extends AbstractSeaTunnelServerTest<JobMasterMasterFailoverResourceTest> {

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

    @Test
    void testRestoreReusesActiveSlotsWhenNoFreeFixedSlotsRemain() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-resource").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);

        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);

        try {
            Assertions.assertTrue(restored.preApplyResources());
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void testRestoreDoesNotRequestSlotForFinishedTaskGroup() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-finished-task").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        SubPlan pipeline = original.getPhysicalPlan().getPipelineList().get(0);
        TaskGroupLocation finished = pipeline.getPhysicalVertexList().get(0).getTaskGroupLocation();
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlots =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<TaskGroupLocation, SlotProfile> runningSlots =
                ownedSlots.get(pipeline.getPipelineLocation());
        SlotProfile finishedSlot = runningSlots.remove(finished);
        ownedSlots.set(pipeline.getPipelineLocation(), runningSlots);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(jobId, JobStatus.RUNNING);
        states.set(pipeline.getPipelineLocation(), PipelineStatus.RUNNING);
        runningSlots.keySet().forEach(location -> states.set(location, ExecutionState.RUNNING));
        states.set(finished, ExecutionState.FINISHED);
        resourceManager.releaseResource(jobId, finishedSlot).join();

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        try {
            JobMaster restored = newJobMaster(jobId, jobData);
            restored.init(System.currentTimeMillis(), true);

            Assertions.assertTrue(
                    restored.preApplyResources(),
                    "The finished task group must not prevent reusing the still-owned slots");
            var futures = restored.getPhysicalPlan().getPreApplyResourceFutures();
            Assertions.assertEquals(runningSlots.keySet(), futures.keySet());
            runningSlots.forEach(
                    (location, slot) ->
                            Assertions.assertEquals(slot, futures.get(location).join()));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void testPreApplyPersistsSlotOwnershipBeforePipelineDeployment() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-pre-apply-persistence").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster jobMaster = newJobMaster(jobId, jobImmutableInformationData);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertTrue(jobMaster.preApplyResources());

            // No pipeline has been started, so this mapping can only come from the pre-apply.
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                    nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
            for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
                Map<TaskGroupLocation, SlotProfile> persisted =
                        ownedSlotProfilesIMap.get(subPlan.getPipelineLocation());
                Assertions.assertNotNull(
                        persisted,
                        "pre-applied slots must be persisted before the pipeline is scheduled");
                Assertions.assertEquals(
                        subPlan.getCoordinatorVertexList().size()
                                + subPlan.getPhysicalVertexList().size(),
                        persisted.size());
            }
        } finally {
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A write that returns without an exception is not enough: when the written ownership does not
     * read back unchanged, the pre-apply must reject the job instead of admitting it with
     * unconfirmed ownership.
     *
     * <p>The write may have committed even though its confirmation was lost, and a successor master
     * may already have adopted that exact allocation. Removing the record and releasing the slots
     * would then hand a slot in use to another job, so the failed round has to keep both until the
     * job ends without retrying.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testUnconfirmedOwnershipKeepsPossiblyAdoptedAllocation() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-ownership-read-back").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        // The write commits to the real map, but the acknowledgement and the confirmation reads are
        // lost until the flag flips, which is how a lost acknowledgement looks to the old master.
        AtomicBoolean confirmationVisible = new AtomicBoolean(false);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> lostAckOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(lostAckOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                confirmationVisible.get()
                                        ? realOwnershipMap.get(
                                                (PipelineLocation) invocation.getArgument(0))
                                        : null);
        Mockito.when(lostAckOwnershipMap.put(Mockito.any(), Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.put(
                                        invocation.getArgument(0), invocation.getArgument(1)));
        Mockito.when(lostAckOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        delegateConditionalOwnershipUpdates(lostAckOwnershipMap, realOwnershipMap);

        JobMaster jobMaster = newJobMaster(jobId, jobImmutableInformationData, lostAckOwnershipMap);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "a pre-apply whose written ownership does not read back must not admit the job");
            Mockito.verify(lostAckOwnershipMap, Mockito.atLeastOnce())
                    .put(Mockito.any(), Mockito.any());
            // The confirmation must retry the read-back before the ownership is treated as unknown.
            Mockito.verify(lostAckOwnershipMap, Mockito.atLeast(2)).get(Mockito.any());

            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> committedOwnership =
                    readPersistedSlots(realOwnershipMap, jobMaster);
            Assertions.assertFalse(
                    committedOwnership.isEmpty(),
                    "a committed ownership record must not be removed by the failed round");
            // The Worker reports the allocation on its next heartbeat, so the state of a slot is
            // awaited instead of assuming that the report is already visible.
            awaitSlotsActive(resourceManager, committedOwnership.values());
            Mockito.verify(lostAckOwnershipMap, Mockito.never()).remove(Mockito.any());

            // The job is cancelled before any retry, so the terminal cleanup owns the release.
            // Cleanup runs after cancelJob returns, so both the ownership record and the slots of
            // the cancelled job are awaited instead of asserted right away.
            confirmationVisible.set(true);
            jobMaster.cancelJob();
            awaitNoOwnershipRecord(realOwnershipMap, jobMaster);
            awaitAllFixedSlotsReturned(resourceManager, jobId + 1);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            confirmationVisible.set(true);
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A failed write of a restored pre-apply must not erase ownership that already existed before
     * the round. The retained mapping is the only way a successor master can reuse or release the
     * slots a previous master allocated, so compensation has to keep it.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testFailedPreApplyKeepsRetainedSlotOwnership() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-retained-ownership").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> retainedOwnership =
                readPersistedSlots(realOwnershipMap, original);
        Assertions.assertFalse(retainedOwnership.isEmpty());

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> rejectingOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(rejectingOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(rejectingOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        Mockito.doThrow(new HazelcastException("owned slot profiles IMap is unavailable"))
                .when(rejectingOwnershipMap)
                .put(Mockito.any(), Mockito.any());
        delegateConditionalOwnershipUpdates(rejectingOwnershipMap, realOwnershipMap);

        JobMaster restored =
                newJobMaster(jobId, jobImmutableInformationData, rejectingOwnershipMap);
        restored.init(System.currentTimeMillis(), true);
        try {
            Assertions.assertFalse(
                    restored.preApplyResources(),
                    "a restored pre-apply whose ownership write fails must not admit the job");

            retainedOwnership.forEach(
                    (pipelineLocation, slotProfiles) -> {
                        Assertions.assertEquals(
                                slotProfiles,
                                realOwnershipMap.get(pipelineLocation),
                                "the failed round must not remove ownership it reused from the previous master");
                    });
            awaitSlotsActive(resourceManager, retainedOwnership.values());

            // The reuse of the previous master's profiles must not hide them from the terminal
            // cleanup: a pending job that is cancelled or rejected never deploys a pipeline, so
            // this drain is the only release left for the capacity the job inherited.
            restored.cancelJob();
            Assertions.assertEquals(JobStatus.CANCELED, restored.getPhysicalPlan().getJobStatus());
            // The ownership map of this scenario rejects writes by construction, so the record of
            // the inherited allocation cannot be rewritten here; the release of the slots is what
            // the terminal cleanup owes the cluster. The cleanup runs after cancelJob returned, so
            // the release is awaited instead of racing it.
            awaitSlotsReleased(resourceManager, retainedOwnership.values());
            // Once the unrelated job returns its own slots, a whole fixed pool is available again,
            // which is what the terminal cleanup of the cancelled job had to make possible.
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            blockerSlots.clear();
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    /**
     * When one pipeline of a round is persisted and another one fails, the confirmed record belongs
     * to ownership that a successor master may already have adopted, and the failed write may have
     * committed as well. The failed round therefore keeps every slot it allocated instead of
     * removing records and releasing capacity that may already be in use.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testPartiallyFailedPreApplyKeepsConfirmedOwnership() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-partial-persist").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData =
                createJobImmutableInformationData(
                        jobId, "stream_two_pipelines_savepoint_partial_failure.conf");
        JobMaster planningJobMaster = newJobMaster(jobId, jobImmutableInformationData);
        planningJobMaster.init(System.currentTimeMillis(), false);
        List<SubPlan> pipelines = planningJobMaster.getPhysicalPlan().getPipelineList();
        Assertions.assertEquals(2, pipelines.size());
        PipelineLocation confirmedPipeline = pipelines.get(0).getPipelineLocation();
        PipelineLocation failedPipeline = pipelines.get(1).getPipelineLocation();

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> partiallyAvailableOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(partiallyAvailableOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(partiallyAvailableOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        Mockito.doAnswer(
                        invocation -> {
                            PipelineLocation pipelineLocation = invocation.getArgument(0);
                            if (confirmedPipeline.equals(pipelineLocation)) {
                                return realOwnershipMap.put(
                                        pipelineLocation, invocation.getArgument(1));
                            }
                            throw new HazelcastException("owned slot profiles IMap is unavailable");
                        })
                .when(partiallyAvailableOwnershipMap)
                .put(Mockito.any(), Mockito.any());
        delegateConditionalOwnershipUpdates(partiallyAvailableOwnershipMap, realOwnershipMap);

        JobMaster jobMaster =
                newJobMaster(jobId, jobImmutableInformationData, partiallyAvailableOwnershipMap);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(jobMaster.preApplyResources());

            Map<TaskGroupLocation, SlotProfile> confirmedOwnership =
                    realOwnershipMap.get(confirmedPipeline);
            Assertions.assertNotNull(
                    confirmedOwnership,
                    "a confirmed ownership record must not be removed by a failed round");
            Assertions.assertFalse(confirmedOwnership.isEmpty());
            // The confirmed allocation is kept because a successor master may already have adopted
            // it; the Worker report is awaited instead of assumed.
            awaitSlotsActive(resourceManager, Collections.singletonList(confirmedOwnership));
            Assertions.assertNull(
                    realOwnershipMap.get(failedPipeline),
                    "a pipeline whose write threw has no ownership record");

            // Every slot of the round is still allocated to the job, including the pipeline without
            // a record: only its remaining capacity is available to another job.
            int jobSlotCount = jobSlotCount(jobMaster);
            List<SlotProfile> probeSlots = new ArrayList<>();
            try {
                for (int index = 0; index < SLOT_NUM - jobSlotCount; index++) {
                    probeSlots.add(
                            resourceManager
                                    .applyResource(jobId + 1, new ResourceProfile(), null)
                                    .get());
                }
                assertNoFreeFixedSlot(resourceManager, jobId + 1);
            } finally {
                resourceManager.releaseResources(jobId + 1, probeSlots).join();
            }

            // Cancelling the pending job returns everything the failed round still holds.
            jobMaster.cancelJob();
            assertNoOwnershipRecord(realOwnershipMap, jobMaster);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A cancellation that lands between the ownership write and the hand-off must not leave the
     * plan owning slots the terminal cleanup already finished with.
     *
     * <p>A pending job is cancellable while its pre-apply round runs. The cleanup of the cancelled
     * job drains the ledger, finds nothing for a round that never retained anything, and ends. If
     * the round installed its futures afterwards, the plan would own slots that no later terminal
     * drain releases, and the job would keep capacity for good. The hand-off therefore checks the
     * terminal state under the same lock the cleanup uses, and releases its own confirmed slots.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testCancellationDuringAdmissionHandOffReleasesTheSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-admission-cancel").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        AtomicReference<JobMaster> jobMasterReference = new AtomicReference<>();
        AtomicBoolean cancellationRequested = new AtomicBoolean(false);
        // The write commits, and the pending cancellation lands right after it, before the round
        // hands the slots to the plan.
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> racingOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(racingOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(racingOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        Mockito.doAnswer(
                        invocation -> {
                            Object previous =
                                    realOwnershipMap.put(
                                            invocation.getArgument(0), invocation.getArgument(1));
                            if (cancellationRequested.compareAndSet(false, true)) {
                                jobMasterReference.get().cancelJob();
                            }
                            return previous;
                        })
                .when(racingOwnershipMap)
                .put(Mockito.any(), Mockito.any());
        delegateConditionalOwnershipUpdates(racingOwnershipMap, realOwnershipMap);

        JobMaster jobMaster = newJobMaster(jobId, jobImmutableInformationData, racingOwnershipMap);
        jobMasterReference.set(jobMaster);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "a round that races the terminal cleanup must not admit the job");
            Assertions.assertEquals(JobStatus.CANCELED, jobMaster.getPhysicalPlan().getJobStatus());
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "a round that ended during the hand-off must not install its futures");
            awaitNoOwnershipRecord(realOwnershipMap, jobMaster);
            // The released slots are the proof that the round returned the capacity it confirmed.
            awaitAllFixedSlotsReturned(resourceManager, jobId + 1);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A successor master must rediscover the slots its Workers still hold for the job when the
     * ownership write never committed.
     *
     * <p>The ownership record is written after the allocation, so a master that dies in between
     * leaves the allocation only in the Worker slot state. A successor that could not read that
     * state back would ask the cluster for capacity the job already occupies, and with a fixed
     * capacity equal to the job requirement it could never start. The Worker-reported allocation
     * identity is therefore adopted as-is and recorded under the task group it was handed to.
     */
    @Test
    void testSuccessorAdoptsSlotsHeldByWorkersWithoutOwnershipRecord() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-worker-reconcile").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> allocatedOwnership =
                readPersistedSlots(realOwnershipMap, original);
        Assertions.assertFalse(allocatedOwnership.isEmpty());
        // The allocation is alive on the Workers, but its ownership write never committed.
        allocatedOwnership.keySet().forEach(realOwnershipMap::remove);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);

        JobMaster successor = newJobMaster(jobId, jobImmutableInformationData);
        successor.init(System.currentTimeMillis(), true);
        try {
            Assertions.assertTrue(
                    successor.preApplyResources(),
                    "a successor must adopt the slots the Workers still hold for the job");
            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> rewrittenOwnership =
                    readPersistedSlots(realOwnershipMap, successor);
            Assertions.assertEquals(
                    allocatedOwnership.keySet(),
                    rewrittenOwnership.keySet(),
                    "the adopted allocation must be recorded again for every pipeline");
            Set<SlotProfile> adopted = new HashSet<>();
            rewrittenOwnership.values().forEach(profiles -> adopted.addAll(profiles.values()));
            Set<SlotProfile> allocated = new HashSet<>();
            allocatedOwnership.values().forEach(profiles -> allocated.addAll(profiles.values()));
            Assertions.assertEquals(
                    allocated,
                    adopted,
                    "the successor must adopt the exact allocations the Workers report");
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    @Test
    void testFreshGrantFromSameRestoreRoundCannotBeAdoptedByLaterTaskGroup() throws Exception {
        assertSameRoundGrantIsNotAdopted(1, JobMaster.PreApplyResult.CAPACITY_REJECTED);
        assertSameRoundGrantIsNotAdopted(2, JobMaster.PreApplyResult.ADMITTED);
    }

    /**
     * Publishes the first request's grant to the master-side Worker registry before returning its
     * future, so the next task group observes it while the same restore round is still building.
     * With one free slot the second request must fail and the round must roll back; with two free
     * slots both task groups must receive distinct allocations before ownership is persisted.
     */
    private void assertSameRoundGrantIsNotAdopted(
            int freeSlots, JobMaster.PreApplyResult expectedResult) throws Exception {
        ResourceManager realManager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        long jobId = instance.getFlakeIdGenerator("restore-same-round-" + freeSlots).newId();
        long blockerJobId = jobId + 1;
        Data jobData = createJobImmutableInformationData(jobId);
        JobMaster planning = newJobMaster(jobId, jobData);
        planning.init(System.currentTimeMillis(), false);
        Assertions.assertEquals(1, planning.getPhysicalPlan().getPipelineList().size());
        SubPlan pipeline = planning.getPhysicalPlan().getPipelineList().get(0);
        List<TaskGroupLocation> taskGroups = new ArrayList<>();
        pipeline.getCoordinatorVertexList()
                .forEach(vertex -> taskGroups.add(vertex.getTaskGroupLocation()));
        pipeline.getPhysicalVertexList()
                .forEach(vertex -> taskGroups.add(vertex.getTaskGroupLocation()));
        Assertions.assertTrue(taskGroups.size() > 2);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        states.set(jobId, JobStatus.RUNNING);
        states.set(pipeline.getPipelineLocation(), PipelineStatus.RUNNING);
        taskGroups.forEach(location -> states.set(location, ExecutionState.RUNNING));
        // Leave exactly two task groups for the restore round to allocate.
        for (int index = 0; index < taskGroups.size() - 2; index++) {
            states.set(taskGroups.get(index), ExecutionState.FINISHED);
        }

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        List<SlotProfile> blockerSlots = new ArrayList<>();
        List<SlotProfile> sameRoundGrants = new ArrayList<>();
        try {
            for (int index = 0; index < SLOT_NUM - freeSlots; index++) {
                blockerSlots.add(
                        realManager
                                .applyResource(blockerJobId, new ResourceProfile(), null)
                                .get(30, TimeUnit.SECONDS));
            }

            ResourceManager synchronouslyPublished = Mockito.spy(realManager);
            Mockito.doAnswer(
                            invocation -> {
                                long requestJobId = invocation.getArgument(0);
                                if (requestJobId != jobId) {
                                    return invocation.callRealMethod();
                                }
                                @SuppressWarnings("unchecked")
                                CompletableFuture<SlotProfile> request =
                                        (CompletableFuture<SlotProfile>)
                                                invocation.callRealMethod();
                                SlotProfile granted;
                                try {
                                    granted = request.get(30, TimeUnit.SECONDS);
                                } catch (ExecutionException e) {
                                    if (e.getCause() instanceof NoEnoughResourceException) {
                                        throw e.getCause();
                                    }
                                    if (e.getCause() instanceof RuntimeException) {
                                        throw e.getCause();
                                    }
                                    throw e;
                                }
                                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                                while (!realManager.slotActiveCheck(granted)) {
                                    if (System.nanoTime() > deadline) {
                                        Assertions.fail(
                                                "the just-granted slot was not published to the master registry");
                                    }
                                    Thread.sleep(10);
                                }
                                sameRoundGrants.add(granted);
                                return CompletableFuture.completedFuture(granted);
                            })
                    .when(synchronouslyPublished)
                    .applyResource(
                            Mockito.anyLong(),
                            Mockito.any(ResourceProfile.class),
                            Mockito.nullable(Map.class));

            JobMaster successor =
                    newJobMaster(jobId, jobData, ownershipMap, synchronouslyPublished);
            successor.init(System.currentTimeMillis(), true);
            try {
                Assertions.assertEquals(expectedResult, successor.preApplyResourcesWithCause(null));
                Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> persisted =
                        readPersistedSlots(ownershipMap, successor);
                if (freeSlots == 1) {
                    Assertions.assertTrue(
                            persisted.isEmpty(),
                            "a rejected round must not persist the same allocation twice");
                    Assertions.assertEquals(
                            1,
                            sameRoundGrants.size(),
                            "only the first task group can be granted the single free slot");
                } else {
                    List<SlotProfile> allocated = new ArrayList<>();
                    persisted.values().forEach(map -> allocated.addAll(map.values()));
                    Assertions.assertEquals(2, allocated.size());
                    Assertions.assertEquals(
                            2,
                            new HashSet<>(allocated).size(),
                            "the persisted allocations must be distinct");
                    Assertions.assertEquals(
                            2, sameRoundGrants.size(), "both task groups must request a slot");
                }
            } finally {
                releaseActiveSlotsOwnedByJob(realManager, jobId);
                for (SubPlan subPlan : successor.getPhysicalPlan().getPipelineList()) {
                    ownershipMap.remove(subPlan.getPipelineLocation());
                }
            }
        } finally {
            if (!blockerSlots.isEmpty()) {
                realManager.releaseResources(blockerJobId, blockerSlots).join();
            }
            releaseActiveSlotsOwnedByJob(realManager, jobId);
        }
    }

    /**
     * A successor master must also adopt the allocations of a pipeline whose ownership write never
     * committed while the write of a sibling pipeline did.
     *
     * <p>A pre-apply round writes one ownership record per pipeline. The write can succeed for the
     * first pipeline and fail for the second, and the Master can then die before retrying. Both
     * pipelines' allocations are still alive on the Workers, but only one of them has a record. A
     * successor that treats any surviving record as complete recovery reuses the recorded pipeline
     * and asks the cluster for the capacity of the unrecorded one, which a fixed pool already
     * exhausted by the job cannot provide, so the job never leaves Pending despite holding its own
     * slots. The reconciliation must therefore cover the documented remainder: allocations that no
     * surviving record maps, while the recorded allocations keep their authoritative mapping.
     */
    @Test
    void testSuccessorAdoptsUnrecordedRemainderAfterPartialOwnershipWrite() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-partial-reconcile").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData =
                createJobImmutableInformationData(
                        jobId, "stream_two_pipelines_savepoint_partial_failure.conf");
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> allocatedOwnership =
                readPersistedSlots(realOwnershipMap, original);
        List<PipelineLocation> pipelines = new ArrayList<>(allocatedOwnership.keySet());
        Assertions.assertEquals(
                2, pipelines.size(), "the fixture must expose two pipelines of one job");
        PipelineLocation recordedPipeline = pipelines.get(0);
        PipelineLocation unrecordedPipeline = pipelines.get(1);
        // Only the first pipeline's ownership write committed; the second pipeline's allocation is
        // alive on its Workers but no record describes it.
        realOwnershipMap.remove(unrecordedPipeline);
        Assertions.assertNull(realOwnershipMap.get(unrecordedPipeline));

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        JobMaster successor = newJobMaster(jobId, jobImmutableInformationData);
        successor.init(System.currentTimeMillis(), true);
        try {
            Assertions.assertTrue(
                    successor.preApplyResources(),
                    "a successor must reuse the recorded pipeline and adopt the unrecorded remainder"
                            + " instead of asking for capacity the job already occupies");
            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> rewrittenOwnership =
                    readPersistedSlots(realOwnershipMap, successor);
            Assertions.assertEquals(
                    allocatedOwnership.keySet(),
                    rewrittenOwnership.keySet(),
                    "the adopted remainder must be recorded again for its pipeline");
            Assertions.assertFalse(
                    rewrittenOwnership.get(unrecordedPipeline).isEmpty(),
                    "the unrecorded pipeline must get its allocation back");
            Set<SlotProfile> allocated = new HashSet<>();
            allocatedOwnership.values().forEach(profiles -> allocated.addAll(profiles.values()));
            Set<SlotProfile> adopted = new HashSet<>();
            rewrittenOwnership.values().forEach(profiles -> adopted.addAll(profiles.values()));
            Assertions.assertEquals(
                    allocated,
                    adopted,
                    "the successor must adopt exactly the allocations the Workers already hold,"
                            + " never acquire a new one");
            Assertions.assertFalse(
                    rewrittenOwnership.get(recordedPipeline).isEmpty(),
                    "the recorded pipeline keeps its authoritative mapping");
            adopted.forEach(
                    slotProfile ->
                            Assertions.assertTrue(
                                    resourceManager.slotActiveCheck(slotProfile),
                                    "every adopted allocation must stay active for the job"));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    /**
     * A capacity-rejected admission round must hand the Worker-reported slots it adopted to the
     * next round instead of stranding them.
     *
     * <p>An adopted slot is already allocated to the job and carried no ownership record, which is
     * why the round adopted it. When the same round then finds no capacity for its last task group,
     * it returns before it persists or retains anything. Keeping the slot marked as claimed for the
     * whole JobMaster would make every later round skip it while asking the Workers for capacity
     * the job already holds, so a fixed pool whose last free slot returns later would still never
     * start the job. The adopted slots must therefore stay reusable by the same task group of the
     * next round, and must keep an ownership record for a successor master and the terminal
     * cleanup.
     */
    @Test
    void testCapacityRejectedAdoptionKeepsSlotsReusableForTheNextRound() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-rejected-adoption").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> allocatedOwnership =
                readPersistedSlots(realOwnershipMap, original);
        Assertions.assertFalse(allocatedOwnership.isEmpty());
        // The allocations are alive on the Workers, but their ownership write never committed.
        allocatedOwnership.keySet().forEach(realOwnershipMap::remove);
        Set<SlotProfile> allocated = new HashSet<>();
        allocatedOwnership.values().forEach(profiles -> allocated.addAll(profiles.values()));
        Assertions.assertTrue(
                allocated.size() > 1, "the fixture must expose more than one slot of the job");
        // One allocation was lost with its Worker, so the successor can adopt only the remainder
        // and needs the single free slot for its last task group.
        SlotProfile lostSlot = allocated.iterator().next();
        resourceManager.releaseResource(jobId, lostSlot).join();

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        JobMaster successor = newJobMaster(jobId, jobImmutableInformationData);
        successor.init(System.currentTimeMillis(), true);
        try {
            Assertions.assertEquals(
                    JobMaster.PreApplyResult.CAPACITY_REJECTED,
                    successor.preApplyResourcesWithCause(null),
                    "a round without capacity for its last task group must report a capacity"
                            + " rejection");

            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> retainedOwnership =
                    readPersistedSlots(realOwnershipMap, successor);
            Set<SlotProfile> retained = new HashSet<>();
            retainedOwnership.values().forEach(profiles -> retained.addAll(profiles.values()));
            Assertions.assertFalse(
                    retained.isEmpty(),
                    "the adopted slots of a capacity-rejected round must be kept for the next"
                            + " round and recorded for the successor and the terminal cleanup");
            Set<SlotProfile> expectedRetained = new HashSet<>(allocated);
            expectedRetained.remove(lostSlot);
            Assertions.assertEquals(
                    expectedRetained,
                    retained,
                    "the rejected round must keep exactly the allocations it adopted");
            retained.forEach(
                    slotProfile ->
                            Assertions.assertTrue(
                                    resourceManager.slotActiveCheck(slotProfile),
                                    "a kept allocation must stay active for the job"));

            // The missing capacity returns, so the retry of the same master must succeed by reusing
            // the retained slots instead of asking the Workers for capacity the job already holds.
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            blockerSlots.clear();
            Assertions.assertEquals(
                    JobMaster.PreApplyResult.ADMITTED,
                    successor.preApplyResourcesWithCause(null),
                    "the retry must reuse the slots the rejected round adopted");
            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> admittedOwnership =
                    readPersistedSlots(realOwnershipMap, successor);
            Set<SlotProfile> admitted = new HashSet<>();
            admittedOwnership.values().forEach(profiles -> admitted.addAll(profiles.values()));
            Assertions.assertEquals(
                    allocated.size(),
                    admitted.size(),
                    "the admitted job must own exactly the capacity it requires");
            Assertions.assertTrue(
                    admitted.containsAll(expectedRetained),
                    "the admitted job must keep the allocations the rejected round adopted");
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, successor, jobId);
        }
    }

    /**
     * A failed admission round must leave the allocations it keeps in the distributed ownership
     * record, so a successor master can adopt them instead of stranding the capacity.
     *
     * <p>The failed write of the round proves neither that the slot is free nor that the record is
     * absent, so the round keeps both the slots and their record. Keeping them only in this
     * instance's ledger would lose the only handle on live fixed slots as soon as this master dies,
     * which is exactly the window that makes repeated failures exhaust a fixed cluster. The write
     * is retried with a bounded budget: a transient outage of the map is survived here, and a
     * successor can then reuse the same allocation.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testFailedAdmissionRecordsRetainedSlotsForSuccessorMaster() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-retained-record").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        // The first write of the round is lost, every later one is accepted, which is how a
        // transient ownership-map outage looks to the master that allocated the slots.
        AtomicBoolean firstWriteFailed = new AtomicBoolean(false);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> transientlyFailingMap =
                Mockito.mock(IMap.class);
        Mockito.when(transientlyFailingMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(transientlyFailingMap.put(Mockito.any(), Mockito.any()))
                .thenAnswer(
                        invocation -> {
                            if (!firstWriteFailed.getAndSet(true)) {
                                throw new HazelcastException(
                                        "owned slot profiles IMap is unavailable");
                            }
                            return realOwnershipMap.put(
                                    invocation.getArgument(0), invocation.getArgument(1));
                        });
        delegateConditionalOwnershipUpdates(transientlyFailingMap, realOwnershipMap);

        JobMaster jobMaster =
                newJobMaster(jobId, jobImmutableInformationData, transientlyFailingMap);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "a round whose ownership write is lost must not admit the job");
            Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> recordedOwnership =
                    readPersistedSlots(realOwnershipMap, jobMaster);
            Assertions.assertFalse(
                    recordedOwnership.isEmpty(),
                    "the retained allocation must be recorded so a successor master can adopt it");
            List<SlotProfile> retainedSlots = new ArrayList<>();
            recordedOwnership.values().forEach(profiles -> retainedSlots.addAll(profiles.values()));
            Assertions.assertEquals(
                    jobSlotCount(jobMaster),
                    retainedSlots.size(),
                    "every retained slot of the round must be recorded");

            // A successor master restores the same job on the same capacity.
            List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
            JobMaster successor = newJobMaster(jobId, jobImmutableInformationData);
            successor.init(System.currentTimeMillis(), true);
            try {
                Assertions.assertTrue(
                        successor.preApplyResources(),
                        "a successor master must adopt the recorded allocation instead of asking for new slots");
                retainedSlots.forEach(
                        slotProfile ->
                                Assertions.assertTrue(
                                        resourceManager.slotActiveCheck(slotProfile),
                                        "the adopted allocation must stay allocated to the job"));
            } finally {
                successor.cancelJob();
                resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            }
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A terminal release that cannot reach its worker must be retried, because no later production
     * caller releases the slots of a finished job.
     *
     * <p>{@code cleanJob} is the only caller of the terminal drain and it runs once, so a transient
     * release outage used to leave the capacity of a finished job held for good: a later cancel of
     * the same job only sees an end state and returns. The job keeps the ledger entry and the
     * ownership record as evidence until a retry confirms the release.
     */
    @Test
    void testTerminalReleaseRetryReturnsRetainedSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-release-retry").newId();
        long probeJobId = jobId + 1;
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        ResourceManager releaseFailingResourceManager = Mockito.spy(resourceManager);
        Mockito.doThrow(new HazelcastException("worker is not reachable"))
                .doCallRealMethod()
                .when(releaseFailingResourceManager)
                .releaseResources(Mockito.anyLong(), Mockito.anyList());

        JobMaster jobMaster =
                preparePendingJobWithRetainedAdmissionSlots(jobId, releaseFailingResourceManager);
        try {
            occupyFreeFixedSlots(resourceManager, probeJobId, jobSlotCount(jobMaster));

            jobMaster.cancelJob();

            Assertions.assertEquals(JobStatus.CANCELED, jobMaster.getPhysicalPlan().getJobStatus());
            // The first drain fails, so the job must keep its evidence and retry in the background.
            awaitAllFixedSlotsReturned(resourceManager, probeJobId);
            assertNoOwnershipRecord(
                    nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap"), jobMaster);
            occupyAllFixedSlots(resourceManager, probeJobId);
        } finally {
            jobMaster.cancelJob();
            Mockito.reset(releaseFailingResourceManager);
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A pending job cancelled after a failed admission must release the slots that admission
     * retained.
     *
     * <p>No pipeline of the job ever starts, so the pipeline teardown that normally returns slots
     * never runs. Clearing the attempt ledger would leave a job that will never run holding fixed
     * capacity and, after a few failed admissions, the cluster could not schedule anything else.
     */
    @Test
    void testPendingCancellationReleasesRetainedAdmissionSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-pending-cancel").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        JobMaster jobMaster = preparePendingJobWithRetainedAdmissionSlots(jobId);
        try {
            occupyFreeFixedSlots(resourceManager, jobId + 1, jobSlotCount(jobMaster));

            jobMaster.cancelJob();

            Assertions.assertEquals(JobStatus.CANCELED, jobMaster.getPhysicalPlan().getJobStatus());
            assertNoOwnershipRecord(
                    nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap"), jobMaster);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A pending job rejected for insufficient resources must release the slots that the failed
     * admission retained, even though it fails instead of being cancelled.
     */
    @Test
    void testRejectedAdmissionReleasesRetainedAdmissionSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-pending-reject").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        JobMaster jobMaster = preparePendingJobWithRetainedAdmissionSlots(jobId);
        try {
            occupyFreeFixedSlots(resourceManager, jobId + 1, jobSlotCount(jobMaster));

            // Same terminal sequence as CoordinatorService.completeFailJob for a non-waiting
            // strategy: complete the pending plan as failed without deploying any pipeline.
            jobMaster.getPhysicalPlan().updateJobState(JobStatus.FAILED);
            jobMaster.getPhysicalPlan().completeJobEndFuture(new JobResult(JobStatus.FAILED, null));

            Assertions.assertEquals(JobStatus.FAILED, jobMaster.getPhysicalPlan().getJobStatus());
            assertNoOwnershipRecord(
                    nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap"), jobMaster);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A delayed cleanup of an old execution must not delete the ownership record of a newer
     * execution that re-uses the same job ID.
     *
     * <p>The supported SAVEPOINT re-submission re-uses the source job ID ({@code
     * ClientJobExecutionEnvironment}), so the replacement execution records its own allocation
     * under the same pipeline and task-group keys. A release of the old allocation is fenced by the
     * worker's allocation sequence, but the metadata update used to remove whatever the keys
     * pointed to at that moment: the newer execution then kept running while its only recovery
     * handle was gone. The terminal drain and the background retry that re-runs it share the
     * record-removal path, so the replacement mapping is installed before the drain of the old
     * execution and must survive it.
     */
    @Test
    void testDelayedCleanupKeepsNewerExecutionOwnershipRecord() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-delayed-cleanup").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        JobMaster oldExecution = preparePendingJobWithRetainedAdmissionSlots(jobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        SubPlan firstPipeline = oldExecution.getPhysicalPlan().getPipelineList().get(0);
        PipelineLocation pipelineLocation = firstPipeline.getPipelineLocation();
        TaskGroupLocation taskGroupLocation =
                firstPipeline.getCoordinatorVertexList().isEmpty()
                        ? firstPipeline.getPhysicalVertexList().get(0).getTaskGroupLocation()
                        : firstPipeline.getCoordinatorVertexList().get(0).getTaskGroupLocation();
        // The replacement execution persisted a new allocation for the same keys. Its worker,
        // slot and allocation sequence are what fences this release from a newer one; the address
        // and slot number are that of the single-node test cluster, which is where a fresh
        // allocation of this job would land again.
        String newerSequence = "newer-execution-allocation";
        SlotProfile newerAllocation =
                new SlotProfile(
                        instance.getCluster().getLocalMember().getAddress(),
                        0,
                        new ResourceProfile(),
                        newerSequence);
        newerAllocation.assign(jobId, newerSequence);
        Map<TaskGroupLocation, SlotProfile> newerRecord = new HashMap<>();
        newerRecord.put(taskGroupLocation, newerAllocation);
        realOwnershipMap.put(pipelineLocation, newerRecord);
        try {
            oldExecution.cancelJob();

            Assertions.assertEquals(
                    JobStatus.CANCELED, oldExecution.getPhysicalPlan().getJobStatus());
            Assertions.assertEquals(
                    newerRecord,
                    realOwnershipMap.get(pipelineLocation),
                    "the delayed cleanup removed the ownership record of a newer execution");
        } finally {
            realOwnershipMap.remove(pipelineLocation);
            releasePersistedSlots(resourceManager, oldExecution, jobId);
        }
    }

    /**
     * Makes a mocked ownership map keep the real map's atomic conditional update semantics, so a
     * test can reject a specific write without turning the record cleanup into a no-op.
     */
    private static void delegateConditionalOwnershipUpdates(
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> mockedOwnershipMap,
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap) {
        Mockito.when(mockedOwnershipMap.compute(Mockito.any(), Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.compute(
                                        invocation.getArgument(0), invocation.getArgument(1)));
    }

    /**
     * Builds a pending job whose ownership writes all fail, so every slot it pre-applied is only
     * tracked by the attempt ledger of this master.
     */
    @SuppressWarnings("unchecked")
    private JobMaster preparePendingJobWithRetainedAdmissionSlots(long jobId) throws Exception {
        return preparePendingJobWithRetainedAdmissionSlots(
                jobId, server.getCoordinatorService().getResourceManager());
    }

    /**
     * Builds the same pending job with retained admission slots on an explicit resource manager,
     * which lets a test observe the terminal cleanup of those slots.
     */
    @SuppressWarnings("unchecked")
    private JobMaster preparePendingJobWithRetainedAdmissionSlots(
            long jobId, ResourceManager resourceManager) throws Exception {
        Data jobImmutableInformationData =
                createJobImmutableInformationData(
                        jobId, "stream_two_pipelines_savepoint_partial_failure.conf");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> unavailableOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(unavailableOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(unavailableOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        Mockito.doThrow(new HazelcastException("owned slot profiles IMap is unavailable"))
                .when(unavailableOwnershipMap)
                .put(Mockito.any(), Mockito.any());
        delegateConditionalOwnershipUpdates(unavailableOwnershipMap, realOwnershipMap);
        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        jobImmutableInformationData,
                        unavailableOwnershipMap,
                        resourceManager);
        jobMaster.init(System.currentTimeMillis(), false);
        Assertions.assertFalse(
                jobMaster.preApplyResources(),
                "a round that cannot persist its ownership must not admit the job");
        Assertions.assertTrue(
                jobSlotCount(jobMaster) > 0, "the failing round must have allocated some slots");
        return jobMaster;
    }

    /**
     * A failed round that keeps a confirmed pipeline's slots must let the next admission attempt of
     * the same master reuse them.
     *
     * <p>When one pipeline's ownership is persisted and another one's write fails, the confirmed
     * pipeline keeps its ownership and its slots because a successor master may already have
     * adopted them. Those slots stay allocated to the job, so under a fixed capacity the retry of a
     * fresh master, for example the {@code WAIT} strategy retrying this very {@link JobMaster},
     * cannot obtain them again from the resource manager. Here the fixed capacity cannot hold a
     * second copy of the retained slots, so without a retry ledger that reuses them the job stays
     * pending after the IMap recovered; with spare capacity a new allocation would instead
     * overwrite the retained ownership while the old allocations stay untracked.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testRetryReusesConfirmedSlotsAfterPartialPersistenceFailure() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-retry-retained-slots").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData =
                createJobImmutableInformationData(
                        jobId, "stream_two_pipelines_savepoint_partial_failure.conf");
        JobMaster planningJobMaster = newJobMaster(jobId, jobImmutableInformationData);
        planningJobMaster.init(System.currentTimeMillis(), false);
        List<SubPlan> pipelines = planningJobMaster.getPhysicalPlan().getPipelineList();
        Assertions.assertEquals(2, pipelines.size());
        PipelineLocation confirmedPipeline = pipelines.get(0).getPipelineLocation();
        PipelineLocation failedPipeline = pipelines.get(1).getPipelineLocation();
        int jobSlotCount =
                pipelines.stream()
                        .mapToInt(
                                subPlan ->
                                        subPlan.getCoordinatorVertexList().size()
                                                + subPlan.getPhysicalVertexList().size())
                        .sum();
        Assertions.assertTrue(
                jobSlotCount <= SLOT_NUM,
                "the fixed capacity must fit the whole job, otherwise the first round cannot allocate it");

        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> realOwnershipMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        // The ownership IMap is faulty during the first round and restored before the retry, which
        // is how the coordinator sees a transient metadata failure.
        AtomicBoolean ownershipMapAvailable = new AtomicBoolean(false);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> faultInjectableOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.when(faultInjectableOwnershipMap.get(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.get((PipelineLocation) invocation.getArgument(0)));
        Mockito.when(faultInjectableOwnershipMap.remove(Mockito.any()))
                .thenAnswer(
                        invocation ->
                                realOwnershipMap.remove(
                                        (PipelineLocation) invocation.getArgument(0)));
        Mockito.doAnswer(
                        invocation -> {
                            PipelineLocation pipelineLocation = invocation.getArgument(0);
                            if (confirmedPipeline.equals(pipelineLocation)
                                    || ownershipMapAvailable.get()) {
                                return realOwnershipMap.put(
                                        pipelineLocation, invocation.getArgument(1));
                            }
                            throw new HazelcastException("owned slot profiles IMap is unavailable");
                        })
                .when(faultInjectableOwnershipMap)
                .put(Mockito.any(), Mockito.any());

        JobMaster jobMaster =
                newJobMaster(jobId, jobImmutableInformationData, faultInjectableOwnershipMap);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "a round that cannot persist every pipeline must not admit the job");

            Map<TaskGroupLocation, SlotProfile> retainedOwnership =
                    realOwnershipMap.get(confirmedPipeline);
            Assertions.assertNotNull(
                    retainedOwnership, "the confirmed pipeline must keep its ownership record");
            Assertions.assertFalse(retainedOwnership.isEmpty());
            // The master learns a just-assigned slot from the worker heartbeat, which can arrive
            // after the pre-apply future completed. Wait for that update instead of asserting on
            // the potentially stale registry snapshot.
            awaitSlotsActive(resourceManager, Collections.singletonList(retainedOwnership));
            // The retained ownership only names the confirmed pipeline. Wait for a heartbeat that
            // reports the whole fixed capacity, so the retry can also reuse the allocations of the
            // pipeline whose ownership write failed.
            awaitFixedPoolReported(resourceManager);
            Assertions.assertNull(
                    realOwnershipMap.get(failedPipeline),
                    "the unpersisted pipeline ownership must be reverted");
            Assertions.assertTrue(
                    retainedOwnership.size() + jobSlotCount > SLOT_NUM,
                    "the test needs a fixed capacity that cannot hold a second copy of the retained slots");

            // The IMap recovers and the coordinator retries the admission with the same master.
            ownershipMapAvailable.set(true);
            Assertions.assertTrue(
                    jobMaster.preApplyResources(),
                    "the retry must reuse the retained slots and admit the job");

            Assertions.assertEquals(
                    retainedOwnership,
                    realOwnershipMap.get(confirmedPipeline),
                    "the retry must not replace the retained ownership with newly acquired profiles");
            retainedOwnership.forEach(
                    (taskGroupLocation, slotProfile) ->
                            Assertions.assertEquals(
                                    slotProfile,
                                    jobMaster
                                            .getPhysicalPlan()
                                            .getPreApplyResourceFutures()
                                            .get(taskGroupLocation)
                                            .join(),
                                    "the retry must reuse the retained slot instead of applying for a new one"));
            Map<TaskGroupLocation, SlotProfile> failedOwnership =
                    realOwnershipMap.get(failedPipeline);
            Assertions.assertNotNull(
                    failedOwnership, "the retried pipeline must persist its own slot ownership");
            Assertions.assertEquals(
                    jobSlotCount - retainedOwnership.size(),
                    failedOwnership.size(),
                    "the retried pipeline must hold one slot per task group");

            // Exactly the capacity of the whole job is allocated now: the retained slots were
            // reused, not duplicated.
            List<SlotProfile> probeSlots = new ArrayList<>();
            try {
                for (int index = 0; index < SLOT_NUM - jobSlotCount; index++) {
                    try {
                        probeSlots.add(
                                resourceManager
                                        .applyResource(jobId + 1, new ResourceProfile(), null)
                                        .get());
                    } catch (ExecutionException exception) {
                        throw new AssertionError(
                                "the retry must not hold more slots than the job requires",
                                exception);
                    }
                }
                assertNoFreeFixedSlot(resourceManager, jobId + 1);
            } finally {
                resourceManager.releaseResources(jobId + 1, probeSlots).join();
            }
        } finally {
            ownershipMapAvailable.set(true);
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A pre-apply whose slot ownership cannot be persisted must not admit the job.
     *
     * <p>A thrown write does not prove that nothing committed: the exception can also mean the
     * acknowledgement was lost after the put landed. The round therefore keeps every allocation it
     * acquired, and the terminal cleanup of the job releases it when no retry happens.
     */
    @Test
    @SuppressWarnings("unchecked")
    void testPreApplyStopsAdmissionWhenSlotOwnershipCannotBePersisted() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-ownership-write").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> unavailableOwnershipMap =
                Mockito.mock(IMap.class);
        Mockito.doThrow(new HazelcastException("owned slot profiles IMap is unavailable"))
                .when(unavailableOwnershipMap)
                .put(Mockito.any(), Mockito.any());

        JobMaster jobMaster =
                newJobMaster(jobId, jobImmutableInformationData, unavailableOwnershipMap);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "a pre-apply that cannot persist its slot ownership must not admit the job");
            Mockito.verify(unavailableOwnershipMap, Mockito.atLeastOnce())
                    .put(Mockito.any(), Mockito.any());
            // The slots of the failed round stay allocated to the job, because a thrown write does
            // not prove that the allocation has no adopter, and a later attempt reuses them.
            int jobSlotCount = jobSlotCount(jobMaster);
            List<SlotProfile> probeSlots = new ArrayList<>();
            try {
                for (int index = 0; index < SLOT_NUM - jobSlotCount; index++) {
                    probeSlots.add(
                            resourceManager
                                    .applyResource(jobId + 1, new ResourceProfile(), null)
                                    .get());
                }
            } finally {
                resourceManager.releaseResources(jobId + 1, probeSlots).join();
            }

            // Cancelling the pending job releases exactly those retained allocations.
            jobMaster.cancelJob();
            assertNoOwnershipRecord(unavailableOwnershipMap, jobMaster);
            occupyAllFixedSlots(resourceManager, jobId + 1);
        } finally {
            jobMaster.cancelJob();
            releasePersistedSlots(resourceManager, jobMaster, jobId);
        }
    }

    @Test
    void testSubPlanRestoreClearsFailoverSlotReuseFlag() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-sub-plan").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);
        SubPlan subPlan = restored.getPhysicalPlan().getPipelineList().get(0);

        try {
            Assertions.assertTrue(restored.preApplyResources(subPlan));
            Assertions.assertFalse(
                    ReflectionUtils.getField(restored, "masterFailoverRestore")
                            .map(Boolean.class::cast)
                            .orElseThrow(IllegalStateException::new));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePersistedSlots(resourceManager, original, jobId);
        }
    }

    /**
     * Verifies that a slot reassigned to another task group of the same job cannot satisfy a stale
     * persisted mapping after master failover.
     */
    @Test
    void testRestoreRejectsSlotReassignedWithinSameJob() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-same-job-reassignment").newId();
        // The single node in this class's @BeforeAll becomes the master, but
        // CoordinatorService finishes its own init asynchronously afterwards.
        // getCoordinatorService() only retries for ~1.5s (SeaTunnelServer's own
        // 3 x 500ms budget) before giving up with a retryable exception; on a
        // loaded machine that window is not always enough. This test runs
        // first often enough to have hit that race locally, so it waits out
        // the same activation awaitCoordinatorService() already exists for.
        ResourceManager resourceManager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        original.init(System.currentTimeMillis(), false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        SlotProfile staleSlot = getFirstPersistedSlot(original);
        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        resourceManager.releaseResource(jobId, staleSlot).join();
        SlotProfile reassignedSlot =
                resourceManager.applyResource(jobId, new ResourceProfile(), null).get();
        Assertions.assertEquals(staleSlot.getWorker(), reassignedSlot.getWorker());
        Assertions.assertEquals(staleSlot.getSlotID(), reassignedSlot.getSlotID());
        Assertions.assertNotEquals(staleSlot.getSequence(), reassignedSlot.getSequence());

        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(System.currentTimeMillis(), true);

        try {
            Assertions.assertFalse(restored.preApplyResources());
            Assertions.assertFalse(resourceManager.slotActiveCheck(staleSlot));
            Assertions.assertTrue(resourceManager.slotActiveCheck(reassignedSlot));
            resourceManager.releaseResource(jobId, staleSlot).join();
            Assertions.assertTrue(resourceManager.slotActiveCheck(reassignedSlot));
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            resourceManager.releaseResource(jobId, reassignedSlot).join();
            releasePersistedSlotsExcept(resourceManager, original, jobId, staleSlot);
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        return createJobImmutableInformationData(jobId, "stream_fake_to_inmemory_with_sleep.conf");
    }

    private Data createJobImmutableInformationData(long jobId, String jobConfigFile) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(jobConfigFile, "master_failover_restore", jobId);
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

    private JobMaster newJobMaster(long jobId, Data jobImmutableInformationData) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");

        return newJobMaster(jobId, jobImmutableInformationData, ownedSlotProfilesIMap);
    }

    private JobMaster newJobMaster(
            long jobId,
            Data jobImmutableInformationData,
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap) {
        return newJobMaster(
                jobId,
                jobImmutableInformationData,
                ownedSlotProfilesIMap,
                server.getCoordinatorService().getResourceManager());
    }

    private JobMaster newJobMaster(
            long jobId,
            Data jobImmutableInformationData,
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap,
            ResourceManager resourceManager) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");

        return new JobMaster(
                jobId,
                jobImmutableInformationData,
                nodeEngine,
                ForkJoinPool.commonPool(),
                resourceManager,
                server.getCoordinatorService().getJobHistoryService(),
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                ownedSlotProfilesIMap,
                nodeEngine.getHazelcastInstance().getMap("runningJobInfo"),
                loadSeaTunnelConfig().getEngineConfig(),
                server);
    }

    private void persistPreAppliedSlots(JobMaster jobMaster) {
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles = new HashMap<>();
            for (PhysicalVertex coordinator : subPlan.getCoordinatorVertexList()) {
                addPreAppliedSlot(jobMaster, slotProfiles, coordinator);
            }
            for (PhysicalVertex task : subPlan.getPhysicalVertexList()) {
                addPreAppliedSlot(jobMaster, slotProfiles, task);
            }
            jobMaster.setOwnedSlotProfiles(subPlan.getPipelineLocation(), slotProfiles);
        }
    }

    private void addPreAppliedSlot(
            JobMaster jobMaster,
            Map<TaskGroupLocation, SlotProfile> slotProfiles,
            PhysicalVertex vertex) {
        TaskGroupLocation location = vertex.getTaskGroupLocation();
        slotProfiles.put(
                location,
                jobMaster.getPhysicalPlan().getPreApplyResourceFutures().get(location).join());
    }

    /** Returns the ownership currently persisted for every pipeline of the given plan. */
    private Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> readPersistedSlots(
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap,
            JobMaster jobMaster) {
        Map<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> persistedSlots = new HashMap<>();
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.get(subPlan.getPipelineLocation());
            if (slotProfiles != null) {
                persistedSlots.put(subPlan.getPipelineLocation(), slotProfiles);
            }
        }
        return persistedSlots;
    }

    /** Returns one persisted assignment that can be released and reassigned during the test. */
    private SlotProfile getFirstPersistedSlot(JobMaster jobMaster) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.get(subPlan.getPipelineLocation());
            if (slotProfiles != null && !slotProfiles.isEmpty()) {
                return slotProfiles.values().iterator().next();
            }
        }
        throw new IllegalStateException("No pre-applied slot was persisted for the test job");
    }

    /** Number of task groups of the job, which is the number of fixed slots it needs. */
    private int jobSlotCount(JobMaster jobMaster) {
        return jobMaster.getPhysicalPlan().getPipelineList().stream()
                .mapToInt(
                        subPlan ->
                                subPlan.getCoordinatorVertexList().size()
                                        + subPlan.getPhysicalVertexList().size())
                .sum();
    }

    /**
     * Waits until the terminal cleanup of the job dropped its ownership records. The cleanup runs
     * after {@link JobMaster#cancelJob()} returned, so asserting right away races the cleanup on a
     * slow runner instead of describing the finished state.
     */
    private void awaitNoOwnershipRecord(
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap,
            JobMaster jobMaster)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20000L;
        while (true) {
            boolean cleared = true;
            for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
                if (ownedSlotProfilesIMap.get(subPlan.getPipelineLocation()) != null) {
                    cleared = false;
                    break;
                }
            }
            if (cleared) {
                return;
            }
            if (System.currentTimeMillis() > deadline) {
                assertNoOwnershipRecord(ownedSlotProfilesIMap, jobMaster);
                return;
            }
            Thread.sleep(100L);
        }
    }

    /**
     * Waits until the Workers report every given slot as assigned.
     *
     * <p>The master learns the assigned slots of a Worker from its heartbeat, so a slot that was
     * just allocated is not necessarily visible in the Worker registry yet. Asserting the state
     * immediately describes the timing of the runner instead of the behavior under test.
     */
    private void awaitSlotsActive(
            ResourceManager resourceManager,
            Collection<Map<TaskGroupLocation, SlotProfile>> profilesByPipeline)
            throws InterruptedException {
        awaitSlotState(resourceManager, flatten(profilesByPipeline), true);
    }

    /** Waits until the Workers report every given slot as released. */
    private void awaitSlotsReleased(
            ResourceManager resourceManager,
            Collection<Map<TaskGroupLocation, SlotProfile>> profilesByPipeline)
            throws InterruptedException {
        awaitSlotState(resourceManager, flatten(profilesByPipeline), false);
    }

    private List<SlotProfile> flatten(
            Collection<Map<TaskGroupLocation, SlotProfile>> profilesByPipeline) {
        List<SlotProfile> profiles = new ArrayList<>();
        profilesByPipeline.forEach(
                pipelineProfiles -> {
                    if (pipelineProfiles != null) {
                        profiles.addAll(pipelineProfiles.values());
                    }
                });
        return profiles;
    }

    private void awaitSlotState(
            ResourceManager resourceManager, List<SlotProfile> profiles, boolean expectedActive)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 20000L;
        while (true) {
            boolean matched =
                    profiles.stream()
                            .allMatch(
                                    profile ->
                                            resourceManager.slotActiveCheck(profile)
                                                    == expectedActive);
            if (matched) {
                return;
            }
            if (System.currentTimeMillis() > deadline) {
                if (expectedActive) {
                    Assertions.fail("a Worker must report these slots as assigned: " + profiles);
                }
                Assertions.fail("a terminal job must release every slot it held: " + profiles);
            }
            Thread.sleep(100L);
        }
    }

    /**
     * Waits for the heartbeat that reports the whole fixed capacity. A monotonic deadline keeps the
     * wait stable if the wall clock is adjusted.
     */
    private void awaitFixedPoolReported(ResourceManager resourceManager)
            throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            int assigned =
                    resourceManager.getRegisterWorker().values().stream()
                            .mapToInt(worker -> worker.getAssignedSlots().length)
                            .sum();
            if (assigned >= SLOT_NUM) {
                return;
            }
            if (System.nanoTime() > deadlineNanos) {
                Assertions.fail(
                        "the Worker must report every retained fixed slot as assigned, but reported "
                                + assigned
                                + " of "
                                + SLOT_NUM);
            }
            Thread.sleep(100L);
        }
    }

    /** Asserts that the job left no ownership record behind for any of its pipelines. */
    private void assertNoOwnershipRecord(
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap,
            JobMaster jobMaster) {
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Assertions.assertNull(
                    ownedSlotProfilesIMap.get(subPlan.getPipelineLocation()),
                    "a job that ended without deploying a pipeline must not keep an ownership record");
        }
    }

    /**
     * Allocates the fixed slots the job does not hold to an unrelated job, which proves that the
     * job still owns exactly its own slot count and nothing else.
     */
    private void occupyFreeFixedSlots(ResourceManager resourceManager, long jobId, int jobSlotCount)
            throws Exception {
        List<SlotProfile> probeSlots = new ArrayList<>();
        try {
            for (int index = 0; index < SLOT_NUM - jobSlotCount; index++) {
                probeSlots.add(
                        resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            }
            assertNoFreeFixedSlot(resourceManager, jobId);
        } finally {
            resourceManager.releaseResources(jobId, probeSlots).join();
        }
    }

    /**
     * Allocates every fixed slot for an unrelated job, which proves that a terminal job returned
     * all the capacity its failed admission rounds had retained.
     */
    private void occupyAllFixedSlots(ResourceManager resourceManager, long jobId) throws Exception {
        List<SlotProfile> probeSlots = new ArrayList<>();
        try {
            for (int index = 0; index < SLOT_NUM; index++) {
                probeSlots.add(
                        resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            }
        } catch (ExecutionException exception) {
            throw new AssertionError(
                    "the terminal cleanup must return every fixed slot the job retained",
                    exception);
        } finally {
            resourceManager.releaseResources(jobId, probeSlots).join();
        }
    }

    /**
     * Occupies every actual remaining fixed slot and verifies exhaustion through the worker
     * allocation result. The resource manager cache can briefly retain stale free-slot entries
     * after asynchronous allocations, so it is not a reliable exhaustion assertion here.
     */
    private List<SlotProfile> occupyRemainingSlots(ResourceManager resourceManager, long jobId)
            throws Exception {
        List<SlotProfile> blockerSlots = new ArrayList<>();
        for (int index = 0; index < SLOT_NUM; index++) {
            try {
                blockerSlots.add(
                        resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            } catch (ExecutionException exception) {
                if (exception.getCause() instanceof NoEnoughResourceException) {
                    return blockerSlots;
                }
                throw exception;
            }
        }
        throw new AssertionError("Expected fixed-slot allocation to be exhausted");
    }

    /**
     * Waits until the background cleanup of a terminal job returned every fixed slot, which is how
     * a retried release becomes observable: the pool is only fully allocatable again once the
     * retained slots are back.
     */
    private void awaitAllFixedSlotsReturned(ResourceManager resourceManager, long jobId)
            throws Exception {
        long deadline = System.currentTimeMillis() + 20000L;
        while (true) {
            List<SlotProfile> probeSlots = new ArrayList<>();
            try {
                for (int index = 0; index < SLOT_NUM; index++) {
                    probeSlots.add(
                            resourceManager
                                    .applyResource(jobId, new ResourceProfile(), null)
                                    .get());
                }
                return;
            } catch (ExecutionException exception) {
                if (!(exception.getCause() instanceof NoEnoughResourceException)
                        || System.currentTimeMillis() > deadline) {
                    throw new AssertionError(
                            "the retried terminal cleanup must return every fixed slot", exception);
                }
            } finally {
                resourceManager.releaseResources(jobId, probeSlots).join();
            }
            Thread.sleep(200L);
        }
    }

    private void releasePersistedSlots(
            ResourceManager resourceManager, JobMaster jobMaster, long jobId) {
        releasePersistedSlotsExcept(resourceManager, jobMaster, jobId, null);
    }

    private void releaseActiveSlotsOwnedByJob(ResourceManager resourceManager, long jobId) {
        Set<SlotProfile> active = new HashSet<>();
        for (WorkerProfile worker : resourceManager.getRegisterWorker().values()) {
            SlotProfile[] assigned = worker == null ? null : worker.getAssignedSlots();
            if (assigned == null) {
                continue;
            }
            for (SlotProfile slot : assigned) {
                if (slot != null && slot.getOwnerJobID() == jobId) {
                    active.add(slot);
                }
            }
        }
        if (!active.isEmpty()) {
            resourceManager.releaseResources(jobId, new ArrayList<>(active)).join();
        }
    }

    /**
     * Asserts that no fixed slot is left for an unrelated job, which is how the test observes that
     * an admitted job holds exactly the capacity it requires and nothing was acquired twice.
     */
    private void assertNoFreeFixedSlot(ResourceManager resourceManager, long jobId)
            throws Exception {
        List<SlotProfile> probeSlots = new ArrayList<>();
        try {
            probeSlots.add(resourceManager.applyResource(jobId, new ResourceProfile(), null).get());
            throw new AssertionError("Expected the fixed slots of the workers to be exhausted");
        } catch (ExecutionException exception) {
            if (!(exception.getCause() instanceof NoEnoughResourceException)) {
                throw exception;
            }
        } finally {
            resourceManager.releaseResources(jobId, probeSlots).join();
        }
    }

    /** Releases persisted test slots except a profile whose stale release must remain rejected. */
    private void releasePersistedSlotsExcept(
            ResourceManager resourceManager,
            JobMaster jobMaster,
            long jobId,
            SlotProfile excludedSlot) {
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");
        List<SlotProfile> persistedSlots = new ArrayList<>();
        for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
            Map<TaskGroupLocation, SlotProfile> slotProfiles =
                    ownedSlotProfilesIMap.remove(subPlan.getPipelineLocation());
            if (slotProfiles != null) {
                slotProfiles.values().stream()
                        .filter(slotProfile -> !slotProfile.equals(excludedSlot))
                        .forEach(persistedSlots::add);
            }
        }
        if (!persistedSlots.isEmpty()) {
            resourceManager.releaseResources(jobId, persistedSlots).join();
        }
    }
}
