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
import org.apache.seatunnel.engine.common.exception.JobFailedException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorState;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipClaim;
import org.apache.seatunnel.engine.server.master.ownership.OwnershipStatus;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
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
    void renewalRequiresTheAssignedMemberDeploymentAndPhase() throws Exception {
        long id = instance.getFlakeIdGenerator("renewal").newId();
        JobMaster master = newJobMaster(id, createJobImmutableInformationData(id));
        master.init(new JobInfo(System.currentTimeMillis(), null), false);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        List<PhysicalVertex> tasks = pipeline.getPhysicalVertexList();
        PhysicalVertex vertex = Mockito.spy(tasks.get(0));
        tasks.set(0, vertex);
        TaskGroupLocation group = vertex.getTaskGroupLocation();
        var worker = instance.getCluster().getLocalMember();
        var address = worker.getAddress();
        UUID member = worker.getUuid();
        String sequence = SlotProfile.allocationSequence("assignment", member.toString());
        SlotProfile slot = new SlotProfile(address, 1, null, sequence);
        IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> assignments =
                instance.getMap("ownedSlotProfilesIMap");
        try {
            assignments.set(pipeline.getPipelineLocation(), new HashMap<>(Map.of(group, slot)));
            Mockito.doReturn(11L).when(vertex).currentDeploymentId();
            OwnershipClaim live = new OwnershipClaim(group, sequence, 11L, false);
            OwnershipClaim callback = live.forCallback();
            List<OwnershipClaim> claims =
                    List.of(
                            live,
                            callback,
                            new OwnershipClaim(group, sequence, 10L, false),
                            new OwnershipClaim(group, "expired", 11L, false));
            int pipelineId = pipeline.getPipelineId();
            for (ExecutionState phase : List.of(ExecutionState.DEPLOYING, ExecutionState.RUNNING)) {
                Mockito.doReturn(phase).when(vertex).getExecutionState();
                Assertions.assertEquals(
                        Map.of(live, OwnershipStatus.OWNED, callback, OwnershipStatus.RETRYABLE),
                        master.checkTaskGroupOwnership(pipelineId, claims, address, member));
                Assertions.assertTrue(
                        master.checkTaskGroupOwnership(
                                        pipelineId, claims, address, UUID.randomUUID())
                                .isEmpty());
            }
            for (ExecutionState phase : List.of(ExecutionState.CANCELING, ExecutionState.FAILING)) {
                Mockito.doReturn(phase).when(vertex).getExecutionState();
                Assertions.assertEquals(
                        Map.of(
                                live,
                                OwnershipStatus.RETRYABLE,
                                callback,
                                OwnershipStatus.RETRYABLE),
                        master.checkTaskGroupOwnership(pipelineId, claims, address, member));
            }
            for (ExecutionState phase : List.of(ExecutionState.CANCELED, ExecutionState.FAILED)) {
                Mockito.doReturn(phase).when(vertex).getExecutionState();
                Assertions.assertTrue(
                        master.checkTaskGroupOwnership(pipelineId, claims, address, member)
                                .isEmpty());
            }
            Mockito.doReturn(ExecutionState.FINISHED).when(vertex).getExecutionState();
            Assertions.assertEquals(
                    Map.of(callback, OwnershipStatus.OWNED),
                    master.checkTaskGroupOwnership(pipelineId, claims, address, member));
            Mockito.doReturn(12L).when(vertex).currentDeploymentId();
            Assertions.assertTrue(
                    master.checkTaskGroupOwnership(pipelineId, claims, address, member).isEmpty());
        } finally {
            assignments.delete(pipeline.getPipelineLocation());
            master.interrupt();
        }
    }

    @Test
    void testRestoreReusesActiveSlotsWhenNoFreeFixedSlotsRemain() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-resource").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        JobInfo registration =
                new JobInfo(System.currentTimeMillis(), jobImmutableInformationData, jobId);
        original.init(registration, false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);

        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(registration, true);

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
        JobInfo registration = new JobInfo(System.currentTimeMillis(), jobData, jobId);
        original.init(registration, false);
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
            restored.init(registration, true);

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
    void checkpointPreparationFailureReleasesOnlyNewGrants() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-checkpoint").newId();
        ResourceManager resources =
                server.awaitCoordinatorService(TimeUnit.SECONDS.toMillis(30)).getResourceManager();
        Data jobData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobData);
        JobInfo registration = new JobInfo(System.currentTimeMillis(), jobData, jobId);
        original.init(registration, false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        // Force the new master to replace one assignment while retaining the other live slots.
        SlotProfile expired = getFirstPersistedSlot(original);
        resources.releaseResource(jobId, expired).join();
        try {
            Set<SlotProfile> retained =
                    Set.copyOf(resources.getAssignedSlots(Collections.emptyMap()));
            Assertions.assertFalse(retained.isEmpty());
            JobMaster restored = newJobMaster(jobId, jobData);
            restored.init(registration, true);
            CheckpointManager checkpoints = Mockito.mock(CheckpointManager.class);
            IllegalStateException failure =
                    new IllegalStateException("Checkpoint store unavailable");
            Mockito.doThrow(failure)
                    .when(checkpoints)
                    .prepareForDeployment(Mockito.anyList(), Mockito.anyMap(), Mockito.anyLong());
            ReflectionUtils.setField(restored, "checkpointManager", checkpoints);

            JobFailedException error =
                    Assertions.assertThrows(JobFailedException.class, restored::preApplyResources);

            Assertions.assertSame(failure, error.getCause());
            Assertions.assertTrue(
                    restored.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
            Assertions.assertEquals(
                    retained, Set.copyOf(resources.getAssignedSlots(Collections.emptyMap())));
        } finally {
            releasePersistedSlotsExcept(resources, original, jobId, expired);
        }
    }

    @Test
    void testSubPlanRestoreClearsFailoverSlotReuseFlag() throws Exception {
        long jobId = instance.getFlakeIdGenerator("master-failover-sub-plan").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        Data jobImmutableInformationData = createJobImmutableInformationData(jobId);
        JobMaster original = newJobMaster(jobId, jobImmutableInformationData);
        JobInfo registration =
                new JobInfo(System.currentTimeMillis(), jobImmutableInformationData, jobId);
        original.init(registration, false);
        Assertions.assertTrue(original.preApplyResources());
        persistPreAppliedSlots(original);

        List<SlotProfile> blockerSlots = occupyRemainingSlots(resourceManager, jobId + 1);
        JobMaster restored = newJobMaster(jobId, jobImmutableInformationData);
        restored.init(registration, true);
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
        JobInfo registration =
                new JobInfo(System.currentTimeMillis(), jobImmutableInformationData, jobId);
        original.init(registration, false);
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
        restored.init(registration, true);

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
    void concurrentSavepointsShareOneDispatchAndRejectPartialSuspension() throws Exception {
        long id = instance.getFlakeIdGenerator("savepoint").newId();
        Data data = createJobImmutableInformationData(id);
        JobInfo registration = new JobInfo(System.currentTimeMillis(), data, id);
        IMap<Long, JobInfo> registrations =
                nodeEngine.getHazelcastInstance().getMap("runningJobInfo");
        registrations.set(id, registration);
        JobMaster master = newJobMaster(id, data);
        master.init(registration, false);
        IMap<Object, Object> states = master.getRunningJobStateIMap();
        PhysicalPlan plan =
                new PhysicalPlan(
                        List.of(Mockito.mock(SubPlan.class), Mockito.mock(SubPlan.class)),
                        master.getExecutorService(),
                        master.getJobImmutableInformation(),
                        System.currentTimeMillis(),
                        states,
                        nodeEngine.getHazelcastInstance().getMap("stateTimestamps"));
        plan.setJobMaster(master);
        ReflectionUtils.setField(master, "physicalPlan", plan);
        states.set(id, JobStatus.RUNNING);
        CheckpointManager checkpoints = Mockito.mock(CheckpointManager.class);
        ReflectionUtils.setField(master, "checkpointManager", checkpoints);
        Mockito.when(checkpoints.hasProcessPipeline()).thenReturn(true);
        Mockito.when(checkpoints.isCurrentMaster()).thenReturn(true);
        CountDownLatch sent = new CountDownLatch(1);
        CompletableFuture<CheckpointCoordinatorState> last = new CompletableFuture<>();
        Mockito.when(checkpoints.triggerSavePointsAndWaitComplete())
                .thenAnswer(
                        invocation -> {
                            Assertions.assertFalse(states.isLocked(id));
                            sent.countDown();
                            return new PassiveCompletableFuture[] {
                                new PassiveCompletableFuture<>(
                                        CompletableFuture.completedFuture(
                                                new CheckpointCoordinatorState(
                                                        CheckpointCoordinatorStatus.SUSPEND,
                                                        null))),
                                new PassiveCompletableFuture<>(last)
                            };
                        });
        try {
            CompletableFuture<Boolean> first = master.savePoint();
            Assertions.assertTrue(sent.await(10, TimeUnit.SECONDS));
            CompletableFuture<Boolean> follower = master.savePoint();
            Assertions.assertEquals(JobStatus.DOING_SAVEPOINT, master.getJobStatus());
            last.complete(
                    new CheckpointCoordinatorState(CheckpointCoordinatorStatus.FAILED, "failed"));
            Assertions.assertThrows(
                    ExecutionException.class, () -> first.get(10, TimeUnit.SECONDS));
            Assertions.assertThrows(
                    ExecutionException.class, () -> follower.get(10, TimeUnit.SECONDS));
            Assertions.assertEquals(JobStatus.FAILING, master.getJobStatus());
            Mockito.verify(checkpoints).triggerSavePointsAndWaitComplete();
        } finally {
            last.cancel(false);
            states.remove(plan.savepointStateKey());
            registrations.remove(id);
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
                server.getCoordinatorService().getResourceManager(),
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
