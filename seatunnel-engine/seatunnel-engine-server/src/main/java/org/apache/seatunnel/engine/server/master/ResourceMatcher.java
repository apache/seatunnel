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

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Declarative slot matcher for fixed-slot mode (pull-model inversion).
 *
 * <p>Pipelines that cannot acquire their slots simply register here and stay silent. The matcher
 * watches the master-side worker truth — every heartbeat (periodic, slot request response, slot
 * release acknowledgment) and therefore every slot state change flows into {@link
 * #onResourceTruthChanged()} — and grants a waiting pipeline its whole slot set as soon as the
 * truth can satisfy it, first-registered first-served.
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

    /** One pipeline waiting in SCHEDULED for slots, with its owning job master. */
    private static final class WaitingPipeline {
        private final JobMaster jobMaster;
        private final SubPlan subPlan;
        private final AtomicBoolean allocating = new AtomicBoolean(false);

        private WaitingPipeline(JobMaster jobMaster, SubPlan subPlan) {
            this.jobMaster = jobMaster;
            this.subPlan = subPlan;
        }
    }

    private final ConcurrentLinkedQueue<WaitingPipeline> waitingPipelines =
            new ConcurrentLinkedQueue<>();

    private final AtomicBoolean scheduled = new AtomicBoolean(false);

    private ExecutorService matcherExecutor;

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
    }

    /**
     * Trigger fired after every worker-truth update. Coalesced onto the matcher thread: a trigger
     * arriving while a round runs is dropped on purpose, because the next heartbeat re-evaluates
     * the full truth within one heartbeat interval — no wakeup can be lost permanently.
     */
    public void onResourceTruthChanged() {
        if (scheduled.compareAndSet(false, true)) {
            matcherExecutor.execute(
                    () -> {
                        try {
                            runMatchRound();
                        } catch (Throwable e) {
                            LOGGER.warning("resource match round failed: " + e.getMessage());
                        } finally {
                            scheduled.set(false);
                        }
                    });
        }
    }

    private void runMatchRound() {
        for (WaitingPipeline entry : waitingPipelines) {
            SubPlan subPlan = entry.subPlan;
            JobStatus jobStatus = entry.jobMaster.getPhysicalPlan().getJobStatus();
            if (jobStatus.isEndState()
                    || jobStatus.equals(JobStatus.FAILING)
                    || jobStatus.equals(JobStatus.CANCELING)) {
                waitingPipelines.remove(entry);
                continue;
            }
            if (!PipelineStatus.SCHEDULED.equals(subPlan.getCurrPipelineStatus())) {
                // granted via reusable failover slots, deployed, or canceled elsewhere
                waitingPipelines.remove(entry);
                continue;
            }
            if (!entry.allocating.compareAndSet(false, true)) {
                continue;
            }
            boolean granted;
            try {
                granted = entry.jobMaster.tryAllocateWaitingPipeline(subPlan);
            } finally {
                entry.allocating.set(false);
            }
            if (granted) {
                waitingPipelines.remove(entry);
                // the pipeline is fully pre-applied now; restart its state process so it deploys
                subPlan.startSubPlanStateProcess();
            }
        }
    }

    public void shutdown() {
        matcherExecutor.shutdownNow();
    }
}
