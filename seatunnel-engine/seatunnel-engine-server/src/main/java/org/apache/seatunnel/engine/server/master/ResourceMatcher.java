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
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;

import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Declarative slot matcher for fixed-slot mode (pull-model inversion).
 *
 * <p>Pipelines that cannot acquire their slots simply register here and stay silent. The matcher
 * watches the master-side worker truth — every heartbeat (periodic, slot request response, slot
 * release acknowledgment) and therefore every slot state change flows into {@link
 * #onResourceTruthChanged()} — and grants a waiting pipeline its whole slot set as soon as the
 * truth can satisfy it.
 *
 * <p>Ordering is registration-order first-fit, not strict first-registered first-served: a waiter
 * the worker cannot satisfy is skipped and a later waiter that fits is granted first, because
 * strict head-of-line ordering would deadlock admission forever behind any waiter larger than the
 * whole cluster. A skipped waiter is re-evaluated on the next truth update, and the round also
 * gates each waiter on a free-slot count from the same view that triggered it, so a waiter that
 * cannot fit yet does not even send a request. A waiter of a job that can be admitted as a whole is
 * gated on the remaining demand of its entire job, so one pipeline of such a job is never started
 * while a sibling could still not be granted.
 *
 * <p>First-fit alone can starve a large waiter across jobs: a steady stream of smaller waiters
 * consumes every freed slot, so the slots the large waiter needs never accumulate while it is
 * looking — it is only ever skipped in rounds where other waiters were granted. Those rounds are
 * counted, and once the count reaches a threshold the waiter <b>reserves</b> the queue: for a
 * bounded window later waiters are not granted, so released slots accumulate for the reserved
 * waiter instead of being consumed one release at a time. The window expires on its own and the
 * count restarts, so a waiter that can never fit degrades back to plain first-fit after a bounded
 * pause — the queue is never blocked permanently.
 *
 * <p>The registry is a derived cache, never the source of truth: the durable fact "pipeline is in
 * SCHEDULED without pre-applied slots" lives in the Hazelcast IMaps and is re-registered through
 * the regular pipeline state process after a master failover. Rounds run on a single thread, so at
 * most one pipeline is being allocated at any moment and concurrent pair-splitting cannot happen. A
 * snapshot-stale allocation simply fails and leaves the pipeline registered; the next heartbeat
 * re-evaluates, which is why no retry loop and no wakeup timer exist anywhere.
 */
public class ResourceMatcher {

    private static final ILogger LOGGER = Logger.getLogger(ResourceMatcher.class);

    /**
     * How many rounds a waiter may be skipped in — each while other waiters were granted — before
     * it reserves the queue. Rounds without any grant do not count: nothing was consumed that could
     * have accumulated for the waiter.
     */
    // Package-visible so the fairness test drives exactly these round counts.
    static final int STARVATION_ROUNDS_BEFORE_RESERVATION = 10;

    /**
     * How long a queue reservation lasts once entered: for this many rounds later waiters are not
     * granted, so released slots accumulate for the reserved waiter. Bounded, so a waiter that can
     * never fit only delays the queue periodically instead of blocking it forever.
     */
    // Package-visible so the fairness test drives exactly these round counts.
    static final int RESERVATION_ROUNDS = 20;

    /** Minimum interval between two INFO-level no-grant round summaries; see logNoGrantSummary. */
    private static final long NO_GRANT_INFO_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    /** One pipeline waiting in SCHEDULED for slots, with its owning job master. */
    private static final class WaitingPipeline {
        private final JobMaster jobMaster;
        private final SubPlan subPlan;
        private final AtomicBoolean allocating = new AtomicBoolean(false);
        // Matcher-thread state: rounds run on the single matcher executor, so plain fields are
        // safe. Kept on the entry (not a side map) so reset() drops it with the registry.
        private int starvingRounds;
        private long reservedThroughRound;

        private WaitingPipeline(JobMaster jobMaster, SubPlan subPlan) {
            this.jobMaster = jobMaster;
            this.subPlan = subPlan;
        }

        /** Whether this entry currently holds a queue reservation that reaches {@code round}. */
        private boolean isReservedThrough(long round) {
            return reservedThroughRound >= round;
        }
    }

    private final ConcurrentLinkedQueue<WaitingPipeline> waitingPipelines =
            new ConcurrentLinkedQueue<>();

    private final AtomicBoolean scheduled = new AtomicBoolean(false);

    // Matcher-thread only: the round number the reservation bookkeeping counts in.
    private long roundCounter;

    // Guarded by this instance's monitor (reset() is synchronized): incremented on every
    // coordinator epoch change, so a grant attempt can fence its publication against the epoch
    // that dropped it. See JobMaster.tryAllocateWaitingPipeline.
    private long generation;

    // Matcher-thread only: the last time the no-grant summary was logged at INFO.
    private long lastNoGrantInfoNanos;

    private volatile ExecutorService matcherExecutor;

    public ResourceMatcher() {
        this.matcherExecutor = newMatcherExecutor();
    }

    private static ExecutorService newMatcherExecutor() {
        return Executors.newSingleThreadExecutor(
                r -> {
                    Thread thread = new Thread(r, "seatunnel-resource-matcher");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Registers a pipeline waiting in SCHEDULED for slots. Idempotent per pipeline instance.
     * Registration triggers a match round immediately, so a waiter registered while slots are
     * already free does not wait for the next heartbeat.
     */
    public synchronized void register(JobMaster jobMaster, SubPlan subPlan) {
        // Identity check: SubPlan is a Lombok @Data value class whose deep equals is expensive
        // and unstable for queue membership. Holding the monitor makes the check-then-add atomic
        // against concurrent registrations of the same pipeline.
        if (waitingPipelines.stream().noneMatch(entry -> entry.subPlan == subPlan)) {
            waitingPipelines.add(new WaitingPipeline(jobMaster, subPlan));
            LOGGER.fine(
                    String.format(
                            "Resource matcher registered waiting pipeline %s",
                            subPlan.getPipelineFullName()));
        }
        onResourceTruthChanged();
    }

    /** Drops every waiting entry of a job; called from the job's cleanup path. */
    public void unregisterAll(JobMaster jobMaster) {
        waitingPipelines.removeIf(entry -> entry.jobMaster == jobMaster);
    }

    /**
     * Drops the whole registry and swaps the executor. Belongs to a coordinator generation change
     * ({@code clearCoordinatorService}): waiters of a lost master epoch must not publish grants
     * into a later epoch, and the durable pipeline state re-registers every legitimate waiter after
     * the new activation restores the jobs.
     */
    public synchronized void reset() {
        waitingPipelines.clear();
        matcherExecutor.shutdownNow();
        matcherExecutor = newMatcherExecutor();
        // A trigger that won the CAS just before reset() may have its queued runnable dropped by
        // shutdownNow() (or its execute rejected below), so its finally block never runs. This
        // instance survives the epoch change as a final field of CoordinatorService: leave the
        // flag set and the next activation — heartbeats included — would never schedule a round.
        scheduled.set(false);
        // Invalidate every grant attempt still in flight in the dropped epoch: a publication that
        // captured the previous generation is fenced out by JobMaster and releases its slots
        // instead of writing ownership into a generation that no longer exists.
        generation++;
    }

    /**
     * The current coordinator generation; see {@link #reset()} and JobMaster's publication fence.
     */
    public synchronized long generation() {
        return generation;
    }

    /**
     * Trigger fired after every worker-truth update. Coalesced onto the matcher thread: a trigger
     * arriving while a round runs is dropped on purpose, because the next heartbeat re-evaluates
     * the full truth within one heartbeat interval — no wakeup can be lost permanently.
     */
    public void onResourceTruthChanged() {
        if (scheduled.compareAndSet(false, true)) {
            ExecutorService executor = matcherExecutor;
            try {
                executor.execute(
                        () -> {
                            try {
                                runMatchRound();
                            } catch (Throwable e) {
                                // Keep the stack trace: an unexpected failure inside a round is
                                // exactly the bug a single message-only line cannot locate.
                                LOGGER.warning("resource match round failed", e);
                            } finally {
                                scheduled.set(false);
                            }
                        });
            } catch (RejectedExecutionException e) {
                // reset() swapped the executor between the CAS and this call: the trigger belongs
                // to the previous epoch. Clear the flag so the new epoch (or shutdown()) can
                // schedule again instead of silently disabling the matcher for good.
                scheduled.set(false);
            }
        }
    }

    private void runMatchRound() {
        long roundBudgetNanos =
                TimeUnit.SECONDS.toNanos(JobMaster.GRANT_COMPLETION_TIMEOUT_SECONDS);
        long round = ++roundCounter;
        // Diagnostics for the production starvation stall: rounds were completing silently and
        // invisibly, so every round with waiters summarizes its outcome at INFO.
        int waiters = 0;
        int skippedEnding = 0;
        int skippedNotScheduled = 0;
        int skippedViewGate = 0;
        int skippedReservation = 0;
        int skippedAllocating = 0;
        int allocFailed = 0;
        int grantedCount = 0;
        String firstFailReason = null;
        // Waiters skipped at the view gate this round; if the round granted anything, each of
        // them watched capacity it could not use alone get consumed by others — the starvation
        // signal counted below.
        List<WaitingPipeline> unfitted = new ArrayList<>();
        // Set as soon as the round passes a waiter that holds an active reservation: every later
        // waiter of this round pauses (except other reserved waiters), so releases accumulate for
        // the reserved waiter instead of being consumed one grant at a time.
        boolean reservationSeen = false;
        for (WaitingPipeline entry : waitingPipelines) {
            waiters++;
            SubPlan subPlan = entry.subPlan;
            JobStatus jobStatus = entry.jobMaster.getPhysicalPlan().getJobStatus();
            if (jobStatus.isEndState()
                    || jobStatus.equals(JobStatus.FAILING)
                    || jobStatus.equals(JobStatus.CANCELING)) {
                waitingPipelines.remove(entry);
                skippedEnding++;
                continue;
            }
            if (!PipelineStatus.SCHEDULED.equals(subPlan.getCurrPipelineStatus())) {
                // granted via reusable failover slots, deployed, or canceled elsewhere
                skippedNotScheduled++;
                if (firstFailReason == null) {
                    firstFailReason =
                            String.format(
                                    "%s status=%s stateProcessRunning=%s",
                                    subPlan.getPipelineFullName(),
                                    subPlan.getCurrPipelineStatus(),
                                    subPlan.isRunning);
                }
                waitingPipelines.remove(entry);
                continue;
            }
            boolean reserved = entry.isReservedThrough(round);
            if (reservationSeen && !reserved) {
                skippedReservation++;
                continue;
            }
            // Set before the grant attempt: if the reserved waiter is granted this round, later
            // waiters still pause for this one round — the reservation is gone from the queue by
            // the next round, so the over-pause is bounded to a single round.
            reservationSeen |= reserved;
            if (!entry.jobMaster.canFitInMasterView(subPlan)) {
                // The trigger that started this round just refreshed the same view, so a request
                // now could not fit either: it would only walk the request handler's retry levels
                // and log for nothing. The next truth update re-evaluates the waiter.
                skippedViewGate++;
                unfitted.add(entry);
                continue;
            }
            if (!entry.allocating.compareAndSet(false, true)) {
                skippedAllocating++;
                continue;
            }
            boolean granted;
            long attemptStart = System.nanoTime();
            try {
                granted = entry.jobMaster.tryAllocateWaitingPipeline(subPlan, true, true);
            } catch (Throwable e) {
                LOGGER.warning(
                        "tryAllocateWaitingPipeline threw for "
                                + subPlan.getPipelineFullName()
                                + ": "
                                + e);
                granted = false;
            } finally {
                entry.allocating.set(false);
            }
            if (granted) {
                grantedCount++;
                waitingPipelines.remove(entry);
                // Publication and the SCHEDULED -> DEPLOYING hand-off are fenced inside
                // JobMaster.tryAllocateWaitingPipeline (scheduleOnGrant=true): the state process
                // starts there under the same generation fence, so an epoch change that loses the
                // handshake releases the grant before it can own slots.
            } else {
                allocFailed++;
                if (firstFailReason == null) {
                    firstFailReason =
                            String.format(
                                    "%s needSlots=%d freeEntries=%d",
                                    subPlan.getPipelineFullName(),
                                    subPlan.getCoordinatorVertexList().size()
                                            + subPlan.getPhysicalVertexList().size(),
                                    entry.jobMaster.freeSlotEntryCount(subPlan.getTags()));
                }
                if (System.nanoTime() - attemptStart >= roundBudgetNanos) {
                    // One stalled worker consumed the whole attempt budget. Stop the round instead
                    // of paying the timeout once per waiter; the next heartbeat starts a fresh
                    // round.
                    LOGGER.warning(
                            "resource match round stopped after a slot grant attempt timed out;"
                                    + " the remaining waiters are re-evaluated on the next truth"
                                    + " update");
                    break;
                }
            }
        }
        if (grantedCount > 0) {
            for (WaitingPipeline entry : unfitted) {
                if (entry.isReservedThrough(round)) {
                    // The reserved waiter is the beneficiary of this round's pause, not a
                    // victim: its clock stays reset so an expired reservation is followed by a
                    // full cool-down before the queue can be reserved for it again.
                    continue;
                }
                entry.starvingRounds++;
                if (entry.starvingRounds >= STARVATION_ROUNDS_BEFORE_RESERVATION) {
                    entry.reservedThroughRound = round + RESERVATION_ROUNDS;
                    entry.starvingRounds = 0;
                    LOGGER.info(
                            String.format(
                                    "resource matcher reserved the queue for %s: skipped in %d"
                                            + " rounds while other waiters were granted; later"
                                            + " waiters pause for up to %d rounds so released"
                                            + " slots can accumulate for it",
                                    entry.subPlan.getPipelineFullName(),
                                    STARVATION_ROUNDS_BEFORE_RESERVATION,
                                    RESERVATION_ROUNDS));
                }
            }
        }
        if (waiters > 0 && grantedCount == 0) {
            String summary =
                    String.format(
                            "resource match round granted nothing: waiters=%d ending=%d"
                                    + " notScheduled=%d viewGate=%d reservation=%d allocating=%d"
                                    + " allocFailed=%d firstFail=[%s]",
                            waiters,
                            skippedEnding,
                            skippedNotScheduled,
                            skippedViewGate,
                            skippedReservation,
                            skippedAllocating,
                            allocFailed,
                            String.valueOf(firstFailReason));
            logNoGrantSummary(summary);
        }
    }

    /**
     * Emits the no-grant round summary at INFO at most once per minute, and at FINE otherwise.
     * Rounds are triggered by every worker heartbeat (and every slot response or release ack), so
     * on a saturated cluster with waiting pipelines — exactly the stall this diagnostic exists for
     * — an unconditional INFO would log at heartbeat rate. The stall state barely changes between
     * consecutive heartbeats, and a minute-long stall is still reported long before anyone reads
     * the log, so the throttle keeps the production visibility without the volume.
     */
    private void logNoGrantSummary(String summary) {
        long now = System.nanoTime();
        if (now - lastNoGrantInfoNanos >= NO_GRANT_INFO_INTERVAL_NANOS) {
            lastNoGrantInfoNanos = now;
            LOGGER.info(summary);
        } else {
            LOGGER.fine(summary);
        }
    }

    public void shutdown() {
        matcherExecutor.shutdownNow();
    }
}
