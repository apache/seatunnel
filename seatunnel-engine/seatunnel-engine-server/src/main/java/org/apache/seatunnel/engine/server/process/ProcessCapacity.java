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

package org.apache.seatunnel.engine.server.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.process.resource.WorkerLoadProtection;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Calculates Worker admission and advertised capacity under the execution registry lock. */
final class ProcessCapacity {
    private final EngineConfig config;
    private final JobProcessCgroup limits;
    private final ProcessAdmission admission;
    private final WorkerLoadProtection protection;
    private final int processLimit;
    private volatile long slowLeaseAt;
    private long rejectedSlots;
    private long snapshotSequence;

    ProcessCapacity(
            EngineConfig config,
            JobProcessCgroup limits,
            ProcessAdmission admission,
            WorkerLoadProtection protection,
            int processLimit) {
        this.config = config;
        this.limits = limits;
        this.admission = admission;
        this.protection = protection;
        this.processLimit = processLimit;
    }

    void recordSlowLease(long time) {
        slowLeaseAt = time;
    }

    void rejectSlot() {
        rejectedSlots++;
    }

    boolean hasMemoryForLaunch(int committed) {
        return new Headroom(committed).memory > 0;
    }

    /** Advertise global pressure separately from lack of capacity for a new job JVM. */
    void describe(WorkerProfile profile, String workerId, boolean stopped) {
        Set<Long> jobs = admission.chargedJobs();
        String busy = pressure(stopped);
        Headroom room = new Headroom(jobs.size());
        String reason = busy == null ? room.refusal() : busy;
        Set<Long> reusable = new HashSet<>();
        if (busy == null) {
            for (Long id : jobs) {
                if (refusal(id) == null) {
                    reusable.add(id);
                }
            }
        }
        profile.setProcessCapacity(reason == null ? room.available() : 0, jobs, reusable, reason);
        profile.recordProcessUsage(
                jobs.size(),
                rejectedSlots,
                workerId,
                ++snapshotSequence,
                protection.sampleAgeMillis());
    }

    /**
     * Check latency locally as well as in the periodic host sample. Nothing in the control path
     * waits on this gate. A slow ownership lookup only pauses new work.
     */
    String pressure(boolean stopped) {
        if (stopped) {
            return "stopped";
        }
        if (admission.hasCleanup()) {
            return "job process cleanup failed";
        }
        if (limits != null && limits.hasPriorGenerations()) {
            return "prior job cgroups still populated";
        }
        if (config.isWorkerLoadEnabled()) {
            long slow = slowLeaseAt;
            if (slow != 0 && System.nanoTime() - slow < TimeUnit.SECONDS.toNanos(15)) {
                return "slow ownership renewal";
            }
            for (ProcessGeneration generation : admission.generations()) {
                JobProcess child = generation.child;
                if (child == null) {
                    continue;
                }
                if (child.channel.underPressure()) {
                    return "IPC backlog";
                }
            }
        }
        return protection.busy();
    }

    String refusal(long jobId) {
        int maximum = config.getJobProcessMaxSlots();
        int slots = admission.slotCount(jobId);
        if (maximum > 0 && slots >= maximum) {
            return "job-process-max-slots";
        }
        ProcessGeneration generation = admission.generation(jobId);
        if (generation != null) {
            JobProcess child = generation.child;
            if (child == null) {
                return generation.aborted ? "cleanup pending" : null;
            }
            return child.draining || !child.process.isAlive() || protection.full(child.leaf)
                    ? "process unavailable"
                    : null;
        }
        return slots != 0 ? null : new Headroom(admission.chargedJobs().size()).refusal();
    }

    /**
     * Compute the same capacity for the heartbeat, first slot grant and final pre-launch check. The
     * caller holds the registry lock. The OS sample is published under that lock.
     */
    private final class Headroom {
        private final int processes;
        private final int launches;
        private final long memory;

        Headroom(int charged) {
            int pending = charged;
            int unsampled = charged;
            long credit = 0;
            for (ProcessGeneration generation : admission.generations()) {
                JobProcess child = generation.child;
                if (child == null) {
                    continue;
                }
                if (child.readyAt != 0) {
                    pending--;
                    if (protection.observed(child.readyAt)) {
                        unsampled--;
                    }
                }
                credit += protection.usage(child.leaf);
            }
            int starts = config.getJobProcessMaxConcurrentStarts();
            processes = Math.min(processLimit - charged, admission.availableChannels());
            launches = starts == 0 ? Integer.MAX_VALUE : starts - pending;
            memory = protection.remaining(charged, unsampled, credit);
        }

        int available() {
            return (int) Math.max(0, Math.min(memory, Math.min(processes, launches)));
        }

        String refusal() {
            if (processes <= 0) {
                return "job-process-limit";
            }
            if (launches <= 0) {
                return "job-process-max-concurrent-starts";
            }
            return memory > 0 ? null : "insufficient memory";
        }
    }
}
