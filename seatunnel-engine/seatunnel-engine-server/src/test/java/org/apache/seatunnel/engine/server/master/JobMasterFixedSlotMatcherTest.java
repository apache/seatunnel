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

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.service.slot.SlotService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.map.IMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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
     * A job or pipeline that has left the allocatable state must not take a grant: publishing one
     * after cancellation would recreate ownership for a job that is already tearing down.
     */
    @Test
    void endingJobDoesNotAllocateSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-ending-job").newId();
        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        jobMaster.getPhysicalPlan().updateJobState(JobStatus.FAILING);
        try {
            Assertions.assertFalse(
                    jobMaster.tryAllocateWaitingPipeline(subPlan),
                    "a FAILING job must not take a grant");
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
            Assertions.assertEquals(
                    0,
                    ((DefaultSlotService) server.getSlotService())
                            .getWorkerProfile()
                            .getAssignedSlots()
                            .length,
                    "the worker must keep every slot free after the rejected grant");
        } finally {
            releasePreAppliedSlots(
                    server.getCoordinatorService().getResourceManager(), jobMaster, jobId);
        }
    }

    /**
     * The check-grant-publish allocation sequence is single-owner per execution attempt: the
     * whole-job pre-apply, per-pipeline restore and the matcher all reach the same routine, and two
     * concurrent callers must not each take the same missing-slot decision (which would over-assign
     * the pool and overwrite each other's futures).
     */
    @Test
    void concurrentAllocationIsSingleOwner() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-single-owner").newId();
        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            CyclicBarrier barrier = new CyclicBarrier(2);
            ExecutorService executor = Executors.newFixedThreadPool(2);
            Future<Boolean> first =
                    executor.submit(() -> allocateBehindBarrier(jobMaster, subPlan, barrier));
            Future<Boolean> second =
                    executor.submit(() -> allocateBehindBarrier(jobMaster, subPlan, barrier));
            Assertions.assertTrue(first.get(30, TimeUnit.SECONDS));
            Assertions.assertTrue(second.get(30, TimeUnit.SECONDS));
            executor.shutdownNow();

            int assigned =
                    ((DefaultSlotService) server.getSlotService())
                            .getWorkerProfile()
                            .getAssignedSlots()
                            .length;
            Assertions.assertEquals(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().size(),
                    assigned,
                    "one execution attempt must hold exactly its own demand, no double grant");
        } finally {
            releasePreAppliedSlots(
                    server.getCoordinatorService().getResourceManager(), jobMaster, jobId);
        }
    }

    private boolean allocateBehindBarrier(
            JobMaster jobMaster, SubPlan subPlan, CyclicBarrier barrier) throws Exception {
        barrier.await(10, TimeUnit.SECONDS);
        return jobMaster.tryAllocateWaitingPipeline(subPlan);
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

    /**
     * Releasing a pipeline's slots must invalidate its pre-applied futures: after the release the
     * task groups are no longer covered, so a following in-place restore re-allocates fresh slots
     * instead of redeploying onto profiles the worker no longer owns.
     */
    @Test
    void releasedPipelineFuturesAreInvalidated() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-release-invalidate").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            Assertions.assertTrue(jobMaster.preApplyResources());
            Assertions.assertTrue(jobMaster.isPipelinePreApplied(subPlan));

            // Simulate the pipeline ending: publish the owned slot profiles as the state process
            // does, then run the release path of the restore branch.
            Map<TaskGroupLocation, SlotProfile> owned = new HashMap<>();
            jobMaster
                    .getPhysicalPlan()
                    .getPreApplyResourceFutures()
                    .forEach((location, future) -> owned.put(location, future.join()));
            Assertions.assertFalse(owned.isEmpty(), "the pipeline must own slots here");
            jobMaster.setOwnedSlotProfiles(subPlan.getPipelineLocation(), owned);

            jobMaster.releasePipelineResource(subPlan);

            Assertions.assertFalse(
                    jobMaster.isPipelinePreApplied(subPlan),
                    "released slots must not count as pre-applied coverage");

            // The restore branch re-applies right after the release: the pool has the slots back
            // and the pipeline gets a fresh grant.
            Assertions.assertTrue(jobMaster.tryAllocateWaitingPipeline(subPlan));
        } finally {
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * The grant attempt must not be gated on the master's heartbeat view of free slots: release
     * acknowledgments can reorder, leaving the view transiently behind the worker's live slot
     * state. The real grant decision happens on the worker, so a stale view must not turn into a
     * rejection (fatal under the REJECT schedule strategy).
     */
    @Test
    void allocationSurvivesStaleFreeSlotView() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-stale-view").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        AbstractResourceManager abstractResourceManager = (AbstractResourceManager) resourceManager;

        // Leave one slot free and capture this mid-occupied worker profile.
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM - 1);
        Address workerAddress =
                abstractResourceManager.getRegisterWorker().keySet().iterator().next();
        WorkerProfile staleView = abstractResourceManager.getRegisterWorker().get(workerAddress);

        // Saturate the pool, then release everything: the worker's live state is fully free now,
        // but the master view is rewound to the captured mid-occupied snapshot.
        List<SlotProfile> lastSlot =
                occupySlots(resourceManager, jobId + 1, SLOT_NUM - blockerSlots.size());
        blockerSlots.addAll(lastSlot);
        resourceManager.releaseResources(jobId + 1, blockerSlots).join();
        abstractResourceManager.getRegisterWorker().put(workerAddress, staleView);

        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            // The stale view shows fewer free slots than the pipeline needs, yet the worker can
            // satisfy the whole demand from its live state.
            Assertions.assertTrue(
                    jobMaster.tryAllocateWaitingPipeline(subPlan),
                    "a stale master view must not veto an allocation the worker can grant");
        } finally {
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A coordinator step-down interrupts the matcher thread while the aggregate request is on the
     * wire. The workers may answer after the interrupt, so that late grant must be released just
     * like the timeout path releases it — otherwise the fixed slots stay assigned to the job with
     * no owner left to hand them back.
     */
    @Test
    void interruptedGrantAttemptReleasesLateGrant() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-interrupt-grant").newId();
        CompletableFuture<List<SlotProfile>> pendingGrant = new CompletableFuture<>();
        ResourceManager mockedResourceManager = mock(ResourceManager.class);
        when(mockedResourceManager.applyResources(eq(jobId), anyList(), any()))
                .thenReturn(pendingGrant);
        when(mockedResourceManager.releaseResources(eq(jobId), anyList()))
                .thenReturn(CompletableFuture.completedFuture(null));

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        mockedResourceManager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig());
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicReference<Thread> caller = new AtomicReference<>();
        try {
            Future<Boolean> attempt =
                    executor.submit(
                            () -> {
                                caller.set(Thread.currentThread());
                                return jobMaster.tryAllocateWaitingPipeline(subPlan);
                            });
            verify(mockedResourceManager, timeout(10_000))
                    .applyResources(eq(jobId), anyList(), any());
            long deadline = System.currentTimeMillis() + 10_000;
            while ((caller.get() == null || caller.get().getState() != Thread.State.TIMED_WAITING)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(20);
            }
            assertTrue(attempt.cancel(true), "the caller must still be parked in the grant wait");

            // Wait for the interrupted attempt to exit before simulating a late worker response.
            executor.submit(() -> {}).get(10, TimeUnit.SECONDS);
            // The worker answers only after the interruption: this is the grant that used to leak.
            SlotProfile lateGrant =
                    new SlotProfile(
                            new Address("127.0.0.1", 5701),
                            1,
                            new ResourceProfile(),
                            "late-grant-sequence");
            lateGrant.assign(jobId, "late-grant-sequence");
            pendingGrant.complete(Collections.singletonList(lateGrant));

            verify(mockedResourceManager, timeout(10_000))
                    .releaseResources(eq(jobId), eq(Collections.singletonList(lateGrant)));
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "a late grant must never be published");
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Matcher reset interrupts but does not join the old matcher thread, so a grant attempt can
     * pass the interrupt checks and still be publishing when {@code clearCoordinatorService()}
     * drops the epoch. The publication fence hands the grant to whoever wins the handshake: a reset
     * landing inside the publication window must leave the grant released and unpublished.
     */
    @Test
    void resetInsideThePublicationWindowReleasesTheGrant() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-epoch-fence").newId();
        // The grant is completed up front so the attempt reaches the publication window without
        // any real RPC wait.
        SlotProfile grantedSlot =
                new SlotProfile(
                        new Address("127.0.0.1", 5701), 1, new ResourceProfile(), "fence-sequence");
        grantedSlot.assign(jobId, "fence-sequence");
        ResourceManager mockedResourceManager = mock(ResourceManager.class);
        when(mockedResourceManager.applyResources(eq(jobId), anyList(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(Collections.singletonList(grantedSlot)));
        AtomicReference<List<SlotProfile>> released = new AtomicReference<>();
        when(mockedResourceManager.releaseResources(eq(jobId), anyList()))
                .thenAnswer(
                        invocation -> {
                            released.set(invocation.getArgument(1));
                            return CompletableFuture.completedFuture(null);
                        });

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        mockedResourceManager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig());
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        ResourceMatcher matcher = server.getCoordinatorService().getResourceMatcher();

        CountDownLatch inPublicationWindow = new CountDownLatch(1);
        CountDownLatch releasePublication = new CountDownLatch(1);
        // Park the attempt exactly between the final checks and the fenced publication.
        jobMaster.beforePublicationHook =
                () -> {
                    inPublicationWindow.countDown();
                    try {
                        releasePublication.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> attempt =
                    executor.submit(() -> jobMaster.tryAllocateWaitingPipeline(subPlan));
            Assertions.assertTrue(
                    inPublicationWindow.await(30, TimeUnit.SECONDS),
                    "the attempt must reach the publication window");

            // Drop the coordinator generation exactly inside the window: reset bumps the
            // generation and clears the registry while publication is parked on the gate.
            matcher.reset();
            releasePublication.countDown();

            Assertions.assertFalse(
                    attempt.get(30, TimeUnit.SECONDS),
                    "a grant fenced out by an epoch change must not be published");
            Assertions.assertEquals(
                    Collections.singletonList(grantedSlot),
                    released.get(),
                    "the fenced grant must be handed back to the workers");
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "a fenced grant must never be published into the dropped epoch");
        } finally {
            releasePublication.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * The cancel path does not hold the plan allocation lock, so a cancellation landing between the
     * pre-creation terminal check and the publication must be caught by the fence itself: the job
     * state is re-checked under the matcher monitor, and the grant is released instead of giving a
     * CANCELED job three owned worker slots.
     */
    @Test
    void cancelInsideThePublicationWindowReleasesTheGrant() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-cancel-fence").newId();
        SlotProfile grantedSlot =
                new SlotProfile(
                        new Address("127.0.0.1", 5701),
                        1,
                        new ResourceProfile(),
                        "cancel-fence-sequence");
        grantedSlot.assign(jobId, "cancel-fence-sequence");
        ResourceManager mockedResourceManager = mock(ResourceManager.class);
        when(mockedResourceManager.applyResources(eq(jobId), anyList(), any()))
                .thenReturn(
                        CompletableFuture.completedFuture(Collections.singletonList(grantedSlot)));
        AtomicReference<List<SlotProfile>> released = new AtomicReference<>();
        when(mockedResourceManager.releaseResources(eq(jobId), anyList()))
                .thenAnswer(
                        invocation -> {
                            released.set(invocation.getArgument(1));
                            return CompletableFuture.completedFuture(null);
                        });

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        mockedResourceManager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig());
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);

        CountDownLatch inPublicationWindow = new CountDownLatch(1);
        CountDownLatch releasePublication = new CountDownLatch(1);
        jobMaster.beforePublicationHook =
                () -> {
                    inPublicationWindow.countDown();
                    try {
                        releasePublication.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                };

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> attempt =
                    executor.submit(() -> jobMaster.tryAllocateWaitingPipeline(subPlan));
            Assertions.assertTrue(
                    inPublicationWindow.await(30, TimeUnit.SECONDS),
                    "the attempt must reach the publication window");

            // Cancel the pending job exactly inside the window, after the pre-creation terminal
            // check has already passed.
            jobMaster.getPhysicalPlan().updateJobState(JobStatus.CANCELED);
            releasePublication.countDown();

            Assertions.assertFalse(
                    attempt.get(30, TimeUnit.SECONDS),
                    "a grant fenced out by a cancellation must not be published");
            Assertions.assertEquals(
                    Collections.singletonList(grantedSlot),
                    released.get(),
                    "the fenced grant must be handed back to the workers");
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "a fenced grant must never be published for a canceled job");
        } finally {
            releasePublication.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * A grant completed but never deployed lives only in the pre-applied futures map, so the
     * terminal release must not rely on the owned-slot map: canceling a pending pipeline after
     * publication still hands the slots back.
     */
    @Test
    void releasePipelineResourceReleasesUndeployedGrants() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-cancel-release").newId();
        // Enough granted profiles for every task group of the fixture pipeline, in the same
        // order the publication loop consumes them.
        List<SlotProfile> grantedSlots = grantedSlots(jobId, 8);
        ResourceManager mockedResourceManager = mock(ResourceManager.class);
        when(mockedResourceManager.applyResources(eq(jobId), anyList(), any()))
                .thenReturn(CompletableFuture.completedFuture(grantedSlots));
        when(mockedResourceManager.releaseResources(eq(jobId), anyList()))
                .thenReturn(CompletableFuture.completedFuture(null));

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        mockedResourceManager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig());
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);

        try {
            Assertions.assertTrue(
                    jobMaster.tryAllocateWaitingPipeline(subPlan),
                    "the grant must be published in the absence of a cancellation");
            jobMaster.getPhysicalPlan().updateJobState(JobStatus.CANCELED);

            // The owned-slot map has no entry for this pipeline (nothing deployed), which used
            // to early-return and leave the granted slots assigned to the worker. The released
            // profiles are exactly the published prefix of the granted list.
            jobMaster.releasePipelineResource(subPlan);
            ArgumentCaptor<List<SlotProfile>> releasedCaptor =
                    ArgumentCaptor.forClass((Class) List.class);
            verify(mockedResourceManager, timeout(10_000))
                    .releaseResources(eq(jobId), releasedCaptor.capture());
            List<SlotProfile> released = releasedCaptor.getValue();
            Assertions.assertFalse(released.isEmpty(), "the undeployed grants must be released");
            Assertions.assertEquals(
                    grantedSlots.subList(0, released.size()),
                    released,
                    "the released profiles must be the published grant prefix");
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "the released grants must be invalidated");
        } finally {
            releasePreAppliedSlots(mockedResourceManager, jobMaster, jobId);
        }
    }

    @Test
    void interruptionReturnsAnAcceptedDeploymentBeforeItsExecutorStartsIt() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-undelivered").newId();
        ResourceManager manager = server.getCoordinatorService().getResourceManager();
        JobMaster master =
                Mockito.spy(
                        newJobMaster(
                                jobId,
                                manager,
                                "stream_fake_to_inmemory_with_sleep.conf",
                                loadSeaTunnelConfig().getEngineConfig()));
        master.init(System.currentTimeMillis(), false);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        ExecutorService stalled = mock(ExecutorService.class);
        Mockito.doReturn(stalled).when(master).getExecutorService();
        ArgumentCaptor<Runnable> queued = ArgumentCaptor.forClass(Runnable.class);
        try {
            assertTrue(master.tryAllocateWaitingPipeline(pipeline, true, true));
            verify(stalled).execute(queued.capture());
            Assertions.assertFalse(master.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
            master.interrupt();
            queued.getValue().run();
            Assertions.assertTrue(master.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
            Assertions.assertEquals(PipelineStatus.CREATED, pipeline.getCurrPipelineStatus());
            org.awaitility.Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    ((DefaultSlotService) server.getSlotService())
                                                    .getWorkerProfile()
                                                    .getUnassignedSlots()
                                                    .length
                                            == SLOT_NUM);
        } finally {
            releasePreAppliedSlots(manager, master, jobId);
        }
    }

    @Test
    void cancelAfterFirstPublicationReleasesTheEntireGrant() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-mid-publication").newId();
        ResourceManager manager = mock(ResourceManager.class);
        JobMaster master =
                newJobMaster(
                        jobId,
                        manager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig());
        master.init(System.currentTimeMillis(), false);
        SubPlan pipeline = master.getPhysicalPlan().getPipelineList().get(0);
        int count =
                pipeline.getCoordinatorVertexList().size()
                        + pipeline.getPhysicalVertexList().size();
        assertTrue(count > 1);
        List<SlotProfile> slots = grantedSlots(jobId, count);
        SlotProfile first = Mockito.spy(slots.get(0));
        slots.set(0, first);
        CountDownLatch firstPublished = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Mockito.doAnswer(
                        call -> {
                            firstPublished.countDown();
                            assertTrue(resume.await(15, TimeUnit.SECONDS));
                            return call.callRealMethod();
                        })
                .when(first)
                .getWorker();
        when(manager.applyResources(eq(jobId), anyList(), any()))
                .thenReturn(CompletableFuture.completedFuture(slots));
        when(manager.releaseResources(eq(jobId), anyList()))
                .thenReturn(CompletableFuture.completedFuture(null));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> allocation =
                    pool.submit(() -> master.tryAllocateWaitingPipeline(pipeline));
            assertTrue(firstPublished.await(15, TimeUnit.SECONDS));
            Future<?> cancellation = pool.submit(master::cancelJob);
            org.awaitility.Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .until(() -> master.getJobStatus() == JobStatus.CANCELED);
            resume.countDown();
            assertTrue(allocation.get(15, TimeUnit.SECONDS));
            cancellation.get(15, TimeUnit.SECONDS);
            verify(manager)
                    .releaseResources(
                            eq(jobId),
                            argThat(
                                    released ->
                                            released.size() == count
                                                    && released.containsAll(slots)));
            Assertions.assertTrue(master.getPhysicalPlan().getPreApplyResourceFutures().isEmpty());
        } finally {
            resume.countDown();
            pool.shutdownNow();
            releasePreAppliedSlots(manager, master, jobId);
        }
    }

    private static List<SlotProfile> grantedSlots(long jobId, int count) throws Exception {
        List<SlotProfile> grantedSlots = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            SlotProfile grantedSlot =
                    new SlotProfile(
                            new Address("127.0.0.1", 5701),
                            i,
                            new ResourceProfile(),
                            "cancel-release-sequence-" + i);
            grantedSlot.assign(jobId, "cancel-release-sequence-" + i);
            grantedSlots.add(grantedSlot);
        }
        return grantedSlots;
    }

    /**
     * A partially admitted pending job has already published grants for the pipelines it could
     * place, and its cancellation takes the shortcut straight to CANCELED without a pipeline state
     * process — so without a pending-job release the published grants stay assigned to the canceled
     * job and keep the next job waiting indefinitely.
     */
    @Test
    void cancelingAPartiallyAdmittedPendingJobReleasesItsGrants() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-pending-cancel").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        EngineConfig engineConfig = loadSeaTunnelConfig().getEngineConfig();
        ScheduleStrategy originalStrategy = engineConfig.getScheduleStrategy();
        engineConfig.setScheduleStrategy(ScheduleStrategy.WAIT);

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        resourceManager,
                        "stream_two_pipelines_over_capacity.conf",
                        engineConfig);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            // Partial admission: the pipelines that fit publish their grants, the rest wait.
            Assertions.assertTrue(jobMaster.preApplyResources());
            Assertions.assertFalse(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "the fixture must publish at least one pipeline grant");

            // Cancel the still-pending job: the shortcut goes straight to CANCELED without a
            // pipeline state process, which used to leave the published grants assigned.
            jobMaster.cancelJob();

            Assertions.assertEquals(JobStatus.CANCELED, jobMaster.getPhysicalPlan().getJobStatus());
            Assertions.assertTrue(
                    jobMaster.getPhysicalPlan().getPreApplyResourceFutures().isEmpty(),
                    "the pending-cancel shortcut must release the published grants");
            Assertions.assertEquals(
                    0,
                    ((DefaultSlotService) server.getSlotService())
                            .getWorkerProfile()
                            .getAssignedSlots()
                            .length,
                    "the worker must keep every slot free after the canceled pending job");
        } finally {
            engineConfig.setScheduleStrategy(originalStrategy);
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * A trigger that won the coalescing CAS just before {@code reset()} can have its queued round
     * dropped (shutdownNow) or rejected (executor swap), and then its finally block never runs. The
     * matcher instance survives the epoch change, so the flag must be cleared by reset itself.
     */
    @Test
    void matcherSchedulesAgainAfterReset() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-matcher-reset").newId();
        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);

        ResourceMatcher matcher = server.getCoordinatorService().getResourceMatcher();
        java.lang.reflect.Field scheduledField =
                ResourceMatcher.class.getDeclaredField("scheduled");
        scheduledField.setAccessible(true);
        AtomicBoolean scheduled = (AtomicBoolean) scheduledField.get(matcher);
        // Simulate the race: the flag is set and the round it guarded was dropped by reset().
        scheduled.set(true);

        matcher.reset();
        Assertions.assertFalse(scheduled.get(), "reset must clear the scheduling flag");

        try {
            // production flow: CREATED -> SCHEDULED registers the waiter and triggers the round
            subPlan.startSubPlanStateProcess();
            long deadline = System.currentTimeMillis() + 10_000;
            while (!jobMaster.isPipelinePreApplied(subPlan)
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }
            assertTrue(
                    jobMaster.isPipelinePreApplied(subPlan),
                    "a truth trigger after reset must be able to schedule a round again");
        } finally {
            matcher.unregisterAll(jobMaster);
            releasePreAppliedSlots(
                    server.getCoordinatorService().getResourceManager(), jobMaster, jobId);
        }
    }

    /**
     * Under REJECT a partial admission is undone, but only the grants this attempt made: slots
     * reused from the previous master are owned since before the failover and must survive the
     * undo, exactly as the legacy path's reused-slot filter guaranteed.
     */
    @Test
    void rejectUndoKeepsFailoverReusedSlots() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-reject-undo").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        EngineConfig engineConfig = loadSeaTunnelConfig().getEngineConfig();
        ScheduleStrategy originalStrategy = engineConfig.getScheduleStrategy();
        engineConfig.setScheduleStrategy(ScheduleStrategy.REJECT);

        // The restored job already owns one slot of pipeline A (failover takeover).
        SlotProfile reusedSlot =
                resourceManager.applyResource(jobId, new ResourceProfile(), null).get();
        // Leave two free slots: enough for A's missing task group, not for a whole sibling
        // pipeline.
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM - 3);

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        resourceManager,
                        "stream_two_pipelines_savepoint_partial_failure.conf",
                        engineConfig);
        jobMaster.init(System.currentTimeMillis(), true);
        List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
        try {
            Assertions.assertEquals(2, pipelines.size(), "fixture must produce two pipelines");
            SubPlan pipeline = pipelines.get(0);
            List<TaskGroupLocation> locations = new ArrayList<>();
            pipeline.getCoordinatorVertexList()
                    .forEach(vertex -> locations.add(vertex.getTaskGroupLocation()));
            pipeline.getPhysicalVertexList()
                    .forEach(vertex -> locations.add(vertex.getTaskGroupLocation()));
            Assertions.assertTrue(
                    locations.size() >= 2,
                    "pipeline A needs one reused and one freshly granted task group");
            TaskGroupLocation reusedLocation = locations.get(0);
            TaskGroupLocation freshLocation = locations.get(1);
            Map<TaskGroupLocation, SlotProfile> owned = new HashMap<>();
            owned.put(reusedLocation, reusedSlot);
            jobMaster.setOwnedSlotProfiles(pipeline.getPipelineLocation(), owned);

            Assertions.assertFalse(
                    jobMaster.preApplyResources(),
                    "REJECT must fail the job when a sibling pipeline cannot be placed");

            Assertions.assertTrue(
                    resourceManager.slotActiveCheck(reusedSlot),
                    "the REJECT undo must not release a slot reused from the previous master");
            Assertions.assertFalse(
                    jobMaster
                            .getPhysicalPlan()
                            .getPreApplyResourceFutures()
                            .containsKey(freshLocation),
                    "the fresh grant of the failed admission must be released and unpublished");
        } finally {
            engineConfig.setScheduleStrategy(originalStrategy);
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
        }
    }

    /**
     * Whole-job capacity has to be measured over the workers the job may actually use. A tagged job
     * whose eligible workers can never hold its demand would otherwise be classified as placeable
     * as a whole because the cluster-wide total is large enough, and would then wait forever
     * instead of being admitted pipeline by pipeline.
     *
     * <p>The mock answers by the filter it is handed: only the job's own tag map sees the eligible
     * pool, while any other filter — an empty one, a different one, or none at all — sees the
     * cluster-wide total. The first assertion therefore fails if the tag filter stops being
     * forwarded, which is the regression this case exists to catch.
     */
    @Test
    void wholeJobCapacityCountsOnlyEligibleWorkers() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-eligible-capacity").newId();
        ResourceManager resourceManager = mock(ResourceManager.class);
        Map<String, String> jobTags = Collections.singletonMap("group", "eligible");

        // The cluster as a whole reports five fixed slots, but only two are on workers this job may
        // use. The fixture pipeline needs three task groups.
        WorkerProfile unrelatedWorker = new WorkerProfile(new Address("localhost", 1));
        unrelatedWorker.setAssignedSlots(new SlotProfile[0]);
        unrelatedWorker.setUnassignedSlots(new SlotProfile[SLOT_NUM]);
        ConcurrentMap<Address, WorkerProfile> registry = new ConcurrentHashMap<>();
        registry.put(unrelatedWorker.getAddress(), unrelatedWorker);
        when(resourceManager.getRegisterWorker()).thenReturn(registry);
        when(resourceManager.getAssignedSlots(eq(jobTags))).thenReturn(Collections.emptyList());
        when(resourceManager.getUnassignedSlots(eq(jobTags)))
                .thenReturn(slotProfiles(2), slotProfiles(3));
        when(resourceManager.getAssignedSlots(notJobTags(jobTags)))
                .thenReturn(Collections.emptyList());
        when(resourceManager.getUnassignedSlots(notJobTags(jobTags)))
                .thenReturn(slotProfiles(SLOT_NUM));

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        resourceManager,
                        "stream_fake_to_inmemory_with_sleep.conf",
                        loadSeaTunnelConfig().getEngineConfig(),
                        jobTags);
        jobMaster.init(System.currentTimeMillis(), false);
        Assertions.assertEquals(
                jobTags,
                jobMaster.getPhysicalPlan().getPipelineList().get(0).getTags(),
                "the fixture must give the job the tag filter this case relies on");

        Assertions.assertFalse(
                jobMaster.canBeAdmittedAtomically(),
                "the job may not count slots on workers its tags exclude");
        verify(resourceManager, atLeastOnce()).getUnassignedSlots(eq(jobTags));
        Assertions.assertTrue(
                jobMaster.canBeAdmittedAtomically(),
                "an eligible pool that can hold the whole job keeps whole-job admission");
    }

    /**
     * Matches any tag filter other than the job's own, including an empty or absent one. Mocked as
     * a separate answer so the eligible-capacity case can only pass while the job's filter reaches
     * the resource manager unchanged.
     */
    private static Map<String, String> notJobTags(Map<String, String> jobTags) {
        return argThat(tags -> !jobTags.equals(tags));
    }

    private static List<SlotProfile> slotProfiles(int count) {
        List<SlotProfile> profiles = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            profiles.add(new SlotProfile(null, index, new ResourceProfile(), ""));
        }
        return profiles;
    }

    /**
     * A job whose demand exceeds the whole cluster capacity can never be admitted as a whole, so it
     * must be admitted pipeline by pipeline instead of waiting forever in the pending queue
     * (#13345). The two pipelines of the fixture need more task groups than the five-slot pool, so
     * the pre-apply starts the pipeline that fits and leaves its sibling waiting.
     */
    @Test
    void overCapacityJobIsAdmittedPipelineByPipeline() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-over-capacity").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();

        EngineConfig engineConfig = loadSeaTunnelConfig().getEngineConfig();
        ScheduleStrategy originalStrategy = engineConfig.getScheduleStrategy();
        engineConfig.setScheduleStrategy(ScheduleStrategy.WAIT);

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        resourceManager,
                        "stream_two_pipelines_over_capacity.conf",
                        engineConfig);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
            Assertions.assertEquals(2, pipelines.size(), "fixture must produce two pipelines");
            Assertions.assertFalse(
                    jobMaster.canBeAdmittedAtomically(),
                    "a demand above the whole pool can never be admitted at once");

            Assertions.assertTrue(
                    jobMaster.preApplyResources(),
                    "an over-capacity job must start with the pipelines the cluster can hold");
            long covered = pipelines.stream().filter(jobMaster::isPipelinePreApplied).count();
            Assertions.assertTrue(
                    covered >= 1 && covered < pipelines.size(),
                    "admission must be partial for an over-capacity job, but covered=" + covered);
        } finally {
            engineConfig.setScheduleStrategy(originalStrategy);
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * An over-capacity job admitted pipeline by pipeline must stay pipeline by pipeline as it
     * drains. Once the first pipeline is covered, the undeployed remainder fits the pool — but
     * re-entering all-or-nothing admission there would re-gate every remaining pipeline on the
     * whole undeployed remainder, so one slow running pipeline holding its slots would block all
     * remaining pipelines of the job from being granted (observed in production: 79 waiters
     * view-gated behind a single running tail pipeline). The classification judges the plan's total
     * demand, which does not shrink with progress.
     */
    @Test
    void overCapacityJobDoesNotFlipToAtomicAdmissionAsItDrains() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-no-flip").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();

        EngineConfig engineConfig = loadSeaTunnelConfig().getEngineConfig();
        ScheduleStrategy originalStrategy = engineConfig.getScheduleStrategy();
        engineConfig.setScheduleStrategy(ScheduleStrategy.WAIT);

        JobMaster jobMaster =
                newJobMaster(
                        jobId,
                        resourceManager,
                        "stream_two_pipelines_over_capacity.conf",
                        engineConfig);
        jobMaster.init(System.currentTimeMillis(), false);
        try {
            List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
            Assertions.assertEquals(2, pipelines.size(), "fixture must produce two pipelines");
            Assertions.assertFalse(
                    jobMaster.canBeAdmittedAtomically(),
                    "the fixture job must start as over-capacity: ten task groups on a"
                            + " five-slot pool");

            Assertions.assertTrue(
                    jobMaster.preApplyResources(),
                    "the pipeline that fits the pool must be admitted");
            long covered = pipelines.stream().filter(jobMaster::isPipelinePreApplied).count();
            Assertions.assertEquals(
                    1,
                    covered,
                    "exactly the fitting pipeline may be covered, but covered=" + covered);

            // The undeployed remainder (five task groups) now fits the pool exactly. The
            // classification must stay frozen at the plan's total demand (ten > five).
            Assertions.assertFalse(
                    jobMaster.canBeAdmittedAtomically(),
                    "a partially admitted over-capacity job must not flip to all-or-nothing"
                            + " admission as its earlier pipelines are covered");
        } finally {
            engineConfig.setScheduleStrategy(originalStrategy);
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    /**
     * The matcher round gates on the same view that triggered it: when that view cannot cover the
     * pipeline's missing slots, no request is sent at all (each ungated attempt walks the request
     * handler's retry levels and logs for nothing).
     */
    @Test
    void matcherViewGateSkipsWhenFreeSlotsCannotCoverDemand() throws Exception {
        long jobId = instance.getFlakeIdGenerator("fixed-slot-view-gate").newId();
        ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
        List<SlotProfile> blockerSlots = occupySlots(resourceManager, jobId + 1, SLOT_NUM);

        JobMaster jobMaster = newJobMaster(jobId);
        jobMaster.init(System.currentTimeMillis(), false);
        SubPlan subPlan = jobMaster.getPhysicalPlan().getPipelineList().get(0);
        try {
            Assertions.assertFalse(jobMaster.preApplyResources());
            Assertions.assertFalse(
                    jobMaster.canFitInMasterView(subPlan),
                    "a fully occupied view must skip the waiter without sending a request");
        } finally {
            resourceManager.releaseResources(jobId + 1, blockerSlots).join();
            releasePreAppliedSlots(resourceManager, jobMaster, jobId);
        }
    }

    private Data createJobImmutableInformationData(long jobId) {
        return createJobImmutableInformationData(jobId, "stream_fake_to_inmemory_with_sleep.conf");
    }

    private Data createJobImmutableInformationData(long jobId, String jobConfigFile) {
        return createJobImmutableInformationData(jobId, jobConfigFile, null);
    }

    private Data createJobImmutableInformationData(
            long jobId, String jobConfigFile, Map<String, String> tagFilter) {
        LogicalDag logicalDag =
                TestUtils.createTestLogicalPlan(
                        jobConfigFile, "fixed_slot_matcher_deployment", jobId);
        if (tagFilter != null) {
            logicalDag
                    .getJobConfig()
                    .getEnvOptions()
                    .put(EnvCommonOptions.NODE_TAG_FILTER.key(), tagFilter);
        }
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
        return newJobMaster(
                jobId,
                server.getCoordinatorService().getResourceManager(),
                "stream_fake_to_inmemory_with_sleep.conf",
                loadSeaTunnelConfig().getEngineConfig());
    }

    private JobMaster newJobMaster(
            long jobId,
            ResourceManager resourceManager,
            String jobConfigFile,
            EngineConfig engineConfig) {
        return newJobMaster(
                jobId,
                resourceManager,
                createJobImmutableInformationData(jobId, jobConfigFile),
                engineConfig);
    }

    private JobMaster newJobMaster(
            long jobId,
            ResourceManager resourceManager,
            String jobConfigFile,
            EngineConfig engineConfig,
            Map<String, String> tagFilter) {
        return newJobMaster(
                jobId,
                resourceManager,
                createJobImmutableInformationData(jobId, jobConfigFile, tagFilter),
                engineConfig);
    }

    private JobMaster newJobMaster(
            long jobId,
            ResourceManager resourceManager,
            Data jobImmutableInformation,
            EngineConfig engineConfig) {
        IMap<Object, Object> runningJobStateIMap =
                nodeEngine.getHazelcastInstance().getMap("runningJobState");
        IMap<Object, Long[]> runningJobStateTimestampsIMap =
                nodeEngine.getHazelcastInstance().getMap("stateTimestamps");
        IMap<PipelineLocation, java.util.Map<TaskGroupLocation, SlotProfile>>
                ownedSlotProfilesIMap =
                        nodeEngine.getHazelcastInstance().getMap("ownedSlotProfilesIMap");

        return new JobMaster(
                jobId,
                jobImmutableInformation,
                nodeEngine,
                ForkJoinPool.commonPool(),
                resourceManager,
                server.getCoordinatorService().getJobHistoryService(),
                runningJobStateIMap,
                runningJobStateTimestampsIMap,
                ownedSlotProfilesIMap,
                nodeEngine.getHazelcastInstance().getMap("runningJobInfo"),
                engineConfig,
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
