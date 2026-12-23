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

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Pins the cross-job fairness guarantee of the matcher: registration-order first-fit lets a steady
 * stream of smaller waiters from other jobs consume every freed slot, but the large waiter counts
 * those rounds and eventually <b>reserves</b> the queue, so released slots accumulate for it. The
 * reservation is bounded: an expired reservation hands the queue back to first-fit, so a waiter
 * that can never fit only delays the queue periodically instead of blocking it forever.
 */
class ResourceMatcherFairnessTest {

    private ResourceMatcher matcher;
    private final List<ExecutorService> executors = new ArrayList<>();

    @AfterEach
    void tearDown() {
        if (matcher != null) {
            matcher.shutdown();
        }
        executors.forEach(ExecutorService::shutdownNow);
    }

    /**
     * A sustained mixed-demand scenario, as named by the review: one large waiter of job A that
     * never fits the current free set, and one small waiter at a time from jobs B, C, ... each
     * granted in its own round. The granted rounds starve the large waiter until it reserves the
     * queue; within the reservation it wins as soon as capacity accumulates, and the paused waiter
     * resumes afterwards.
     */
    @Test
    void sustainedSmallWaitersCannotStarveALargeWaiterForever() throws Exception {
        matcher = new ResourceMatcher();

        SubPlan large = pipeline("job-a-pipeline-1");
        AtomicInteger largeGrants = new AtomicInteger();
        // Grant timestamps must stay thread-visible to the driving thread, hence AtomicLong.
        AtomicLong largeGrantedAt = new AtomicLong();
        JobMaster largeJob =
                waiterJob(
                        large,
                        false,
                        () -> {
                            Assertions.assertEquals(0, largeGrants.incrementAndGet() - 1);
                            largeGrantedAt.set(System.nanoTime());
                        });
        matcher.register(largeJob, large);

        // One granted round per small waiter bumps the large waiter's starvation count once.
        for (int index = 1;
                index <= ResourceMatcher.STARVATION_ROUNDS_BEFORE_RESERVATION;
                index++) {
            SubPlan small = pipeline("job-b-pipeline-" + index);
            AtomicInteger smallGrants = new AtomicInteger();
            matcher.register(waiterJob(small, true, grantsCounter(smallGrants)), small);
            driveUntil(
                    () -> smallGrants.get() >= 1,
                    "small waiter " + index + " must be granted in its own round");
        }

        // The threshold round reserved the queue for the large waiter: a further small waiter is
        // not granted while the reservation lasts.
        SubPlan paused = pipeline("job-c-pipeline-1");
        AtomicLong pausedGrantedAt = new AtomicLong();
        JobMaster pausedJob = waiterJob(paused, true, () -> pausedGrantedAt.set(System.nanoTime()));
        matcher.register(pausedJob, paused);
        driveRounds(ResourceMatcher.RESERVATION_ROUNDS / 2);
        Assertions.assertEquals(
                0,
                pausedGrantedAt.get(),
                "a waiter registered after a reserved waiter must pause while the reservation"
                        + " lasts");

        // Capacity finally accumulates for the large waiter: within its reservation window it is
        // granted ahead of the paused waiter. The paused waiter's grant round follows immediately
        // once the reservation leaves the queue, so the observable guarantee is the grant ORDER,
        // not a snapshot taken between two rounds.
        when(largeJob.canFitInMasterView(large)).thenReturn(true);
        matcher.onResourceTruthChanged();
        driveUntil(
                () -> largeGrantedAt.get() > 0,
                "the reserved waiter must be granted once capacity accumulates for it");
        driveUntil(
                () -> pausedGrantedAt.get() > 0,
                "after the reservation is satisfied, later waiters are granted again");
        Assertions.assertTrue(
                largeGrantedAt.get() < pausedGrantedAt.get(),
                "the reserved waiter must be granted before the later-registered paused one");
    }

    /** A reservation expires on its own: the queue is never blocked permanently. */
    @Test
    void expiredReservationHandsTheQueueBackToFirstFit() throws Exception {
        matcher = new ResourceMatcher();

        SubPlan large = pipeline("job-a-pipeline-1");
        AtomicInteger largeGrants = new AtomicInteger();
        JobMaster largeJob = waiterJob(large, false, grantsCounter(largeGrants));
        matcher.register(largeJob, large);

        for (int index = 1;
                index <= ResourceMatcher.STARVATION_ROUNDS_BEFORE_RESERVATION;
                index++) {
            SubPlan small = pipeline("job-b-pipeline-" + index);
            AtomicInteger smallGrants = new AtomicInteger();
            matcher.register(waiterJob(small, true, grantsCounter(smallGrants)), small);
            driveUntil(
                    () -> smallGrants.get() >= 1,
                    "small waiter " + index + " must be granted in its own round");
        }

        // The large waiter still never fits, and no further grants happen: the reservation runs
        // out after RESERVATION_ROUNDS rounds and the paused waiter is granted even though the
        // large waiter is still waiting ahead of it.
        SubPlan paused = pipeline("job-c-pipeline-1");
        AtomicInteger pausedGrants = new AtomicInteger();
        JobMaster pausedJob = waiterJob(paused, true, grantsCounter(pausedGrants));
        matcher.register(pausedJob, paused);
        driveUntil(
                () -> pausedGrants.get() >= 1,
                "an expired reservation must hand the queue back to first-fit");
        Assertions.assertEquals(0, largeGrants.get(), "a waiter that cannot fit is never granted");
    }

    /** A never-fitting waiter's clock restarts after its reservation, so pauses stay periodic. */
    @Test
    void reservationCooldownRestartsAfterExpiry() throws Exception {
        matcher = new ResourceMatcher();

        SubPlan large = pipeline("job-a-pipeline-1");
        JobMaster largeJob = waiterJob(large, false, () -> {});
        matcher.register(largeJob, large);

        for (int index = 1;
                index <= ResourceMatcher.STARVATION_ROUNDS_BEFORE_RESERVATION;
                index++) {
            SubPlan small = pipeline("job-b-pipeline-" + index);
            AtomicInteger smallGrants = new AtomicInteger();
            matcher.register(waiterJob(small, true, grantsCounter(smallGrants)), small);
            driveUntil(
                    () -> smallGrants.get() >= 1,
                    "small waiter " + index + " must be granted in its own round");
        }

        // Outlast the reservation; a fresh reservation needs another full starvation streak, so
        // the waiters registered now are granted long before the queue can be reserved again.
        for (int index = 1; index <= 3; index++) {
            SubPlan after = pipeline("job-c-pipeline-" + index);
            AtomicInteger afterGrants = new AtomicInteger();
            matcher.register(waiterJob(after, true, grantsCounter(afterGrants)), after);
            driveUntil(
                    () -> afterGrants.get() >= 1,
                    "waiter " + index + " must be granted after the reservation expired");
        }
    }

    // --------------------------------------------------------------------------------------------
    // Fixture helpers. The matcher only touches JobMaster through a handful of seams, so plain
    // Mockito stubs drive whole rounds deterministically without a Hazelcast cluster.
    // --------------------------------------------------------------------------------------------

    private SubPlan pipeline(String name) {
        SubPlan pipeline = mock(SubPlan.class);
        when(pipeline.getPipelineFullName()).thenReturn(name);
        when(pipeline.getCurrPipelineStatus()).thenReturn(PipelineStatus.SCHEDULED);
        return pipeline;
    }

    private JobMaster waiterJob(SubPlan pipeline, boolean fits, GrantedHook hook) {
        JobMaster jobMaster = mock(JobMaster.class);
        PhysicalPlan plan = mock(PhysicalPlan.class);
        when(jobMaster.getPhysicalPlan()).thenReturn(plan);
        when(plan.getJobStatus()).thenReturn(JobStatus.RUNNING);
        when(jobMaster.canFitInMasterView(pipeline)).thenReturn(fits);
        when(jobMaster.tryAllocateWaitingPipeline(same(pipeline), eq(true), eq(true)))
                .thenAnswer(
                        invocation -> {
                            hook.onGranted();
                            return true;
                        });
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executors.add(executor);
        when(jobMaster.getExecutorService()).thenReturn(executor);
        return jobMaster;
    }

    /** The large waiter must never be granted twice in a round; a plain counter would hide that. */
    private static GrantedHook grantsCounter(AtomicInteger counter) {
        return () -> Assertions.assertEquals(0, counter.incrementAndGet() - 1);
    }

    private interface GrantedHook {
        void onGranted();
    }

    /**
     * Fires matcher triggers until {@code condition} holds. A trigger arriving while a round runs
     * is coalesced away by design, so each iteration may or may not start a round; driving in a
     * loop keeps the test independent of that coalescing while the deadline still bounds it.
     */
    private void driveUntil(java.util.function.BooleanSupplier condition, String message)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + 10_000;
        while (!condition.getAsBoolean()) {
            matcher.onResourceTruthChanged();
            Thread.sleep(5);
            Assertions.assertTrue(
                    System.currentTimeMillis() < deadline,
                    "timed out waiting for the matcher: " + message);
        }
    }

    /**
     * Fires enough triggers to advance the reservation clock by at least the given rounds — each
     * iteration starts a round unless it is coalesced, so twice the target keeps the guarantee.
     */
    private void driveRounds(int rounds) throws InterruptedException {
        for (int index = 0; index < rounds * 2; index++) {
            matcher.onResourceTruthChanged();
            Thread.sleep(5);
        }
    }
}
