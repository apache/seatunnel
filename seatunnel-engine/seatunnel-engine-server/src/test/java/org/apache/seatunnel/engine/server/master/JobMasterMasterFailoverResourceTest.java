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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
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

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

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

    @Test
    void testLatePreAppliedGrantTransfersToRetryableCleanupWhenInlineReleaseFails()
            throws Exception {
        ResourceManager realManager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        long jobId = instance.getFlakeIdGenerator("late-preapplied-slot-cleanup").newId();
        Data jobData = createJobImmutableInformationData(jobId);
        ResourceManager unavailableManager = Mockito.mock(ResourceManager.class);
        Mockito.when(unavailableManager.releaseResources(Mockito.eq(jobId), Mockito.anyList()))
                .thenAnswer(
                        invocation -> {
                            CompletableFuture<Void> failure = new CompletableFuture<>();
                            failure.completeExceptionally(
                                    new IllegalStateException("worker unreachable"));
                            return failure;
                        });
        JobMaster jobMaster = newJobMaster(jobId, jobData, unavailableManager);
        jobMaster.init(System.currentTimeMillis(), false);
        SlotProfile lateGrant = realManager.applyResource(jobId, new ResourceProfile(), null).get();
        TaskGroupLocation location = new TaskGroupLocation(jobId, 1, 1L);
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyFutures = new HashMap<>();
        preApplyFutures.put(location, CompletableFuture.completedFuture(lateGrant));
        jobMaster.getPhysicalPlan().setPreApplyResourceFutures(preApplyFutures);

        try {
            ReflectionUtils.invoke(jobMaster, "releasePreAppliedResources");
            IMap<Long, List<SlotProfile>> pending =
                    nodeEngine.getHazelcastInstance().getMap(Constant.IMAP_PENDING_SLOT_RELEASE);
            Assertions.assertEquals(Collections.singletonList(lateGrant), pending.get(jobId));
        } finally {
            nodeEngine
                    .getHazelcastInstance()
                    .getMap(Constant.IMAP_PENDING_SLOT_RELEASE)
                    .remove(jobId);
            realManager.releaseResource(jobId, lateGrant).join();
        }
    }

    /**
     * Verifies that the dispatch releases a late pre-applied grant when the cancelled job's state
     * has already been removed by the delayed terminal cleanup.
     *
     * <p>The plan constructor is the only writer that creates the job state entry and only the
     * terminal cleanup removes it, so a missing entry at dispatch time means the job is terminal
     * and will never run. Dispatching it anyway used to throw out of {@code startJob()} (every
     * state transition is refused and the state process fails on the null status) and skip the
     * release, which strands the fixed slots of a job that no longer owns them.
     */
    @Test
    void testRunReleasesLatePreAppliedGrantWhenCancelledJobStateAlreadyCleaned() throws Exception {
        ResourceManager resourceManager =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        long jobId = instance.getFlakeIdGenerator("cleaned-state-late-grant").newId();
        Data jobData = createJobImmutableInformationData(jobId);
        JobMaster jobMaster = newJobMaster(jobId, jobData);
        jobMaster.init(System.currentTimeMillis(), false);
        IMap<Object, Object> states = nodeEngine.getHazelcastInstance().getMap("runningJobState");
        Assertions.assertEquals(JobStatus.CREATED, states.get(jobId));

        // A client cancel of a job that was never dispatched publishes CANCELED directly,
        // completes the job end future and runs the JobMaster cleanup, which schedules the
        // removal of the state maps of the terminal job.
        jobMaster.cancelJob();
        Assertions.assertEquals(JobStatus.CANCELED, states.get(jobId));
        CompletableFuture<?> jobMasterCompleteFuture =
                ReflectionUtils.getField(jobMaster, "jobMasterCompleteFuture")
                        .map(CompletableFuture.class::cast)
                        .orElseThrow(IllegalStateException::new);
        Assertions.assertTrue(
                jobMasterCompleteFuture.isDone(),
                "The cleanup of the cancelled job must have run before its state can be removed");

        // The delayed cleanup removes the state maps of the terminal job while its
        // pre-application is still in flight.
        states.delete(jobId);
        Assertions.assertNull(jobMaster.getPhysicalPlan().getJobStatus());

        // The in-flight pre-application then succeeds against capacity freed meanwhile.
        SlotProfile lateGrant =
                resourceManager.applyResource(jobId, new ResourceProfile(), null).get();
        Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyFutures = new HashMap<>();
        preApplyFutures.put(
                new TaskGroupLocation(jobId, 1, 1L), CompletableFuture.completedFuture(lateGrant));
        jobMaster.getPhysicalPlan().setPreApplyResourceFutures(preApplyFutures);
        Assertions.assertTrue(resourceManager.slotActiveCheck(lateGrant));

        try {
            jobMaster.run();

            Assertions.assertFalse(
                    resourceManager.slotActiveCheck(lateGrant),
                    "The late grant of a job whose state was already cleaned up must be released instead of stranded");
            Assertions.assertNull(
                    states.get(jobId), "A job whose state was cleaned up must never be dispatched");
        } finally {
            if (resourceManager.slotActiveCheck(lateGrant)) {
                resourceManager.releaseResource(jobId, lateGrant).join();
            }
            nodeEngine
                    .getHazelcastInstance()
                    .getMap(Constant.IMAP_PENDING_JOB_CLEANUP)
                    .remove(jobId);
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        "stream_fake_to_inmemory_with_sleep.conf",
                        "master_failover_restore",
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

    private JobMaster newJobMaster(long jobId, Data jobImmutableInformationData) {
        return newJobMaster(
                jobId,
                jobImmutableInformationData,
                server.getCoordinatorService().getResourceManager());
    }

    private JobMaster newJobMaster(
            long jobId, Data jobImmutableInformationData, ResourceManager resourceManager) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");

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

    private void releasePersistedSlots(
            ResourceManager resourceManager, JobMaster jobMaster, long jobId) {
        releasePersistedSlotsExcept(resourceManager, jobMaster, jobId, null);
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
