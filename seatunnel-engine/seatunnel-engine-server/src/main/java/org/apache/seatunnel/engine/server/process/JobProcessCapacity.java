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
import org.apache.seatunnel.engine.server.process.launcher.JobProcessDirectory;
import org.apache.seatunnel.engine.server.process.resource.JobProcessCgroup;
import org.apache.seatunnel.engine.server.process.resource.WorkerLoadProtection;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Calculates Worker admission and advertised capacity under the execution registry lock. */
final class JobProcessCapacity {
    private final EngineConfig config;
    private final JobProcessCgroup limits;
    private final JobProcessRegistry registry;
    private final WorkerLoadProtection protection;
    private final int processLimit;
    private final JobProcessDirectory directory;
    private volatile long slowLeaseAt;
    private long rejectedSlots;
    private long snapshotSequence;

    JobProcessCapacity(
            EngineConfig config,
            JobProcessCgroup limits,
            JobProcessRegistry registry,
            WorkerLoadProtection protection,
            int processLimit,
            JobProcessDirectory directory) {
        this.directory = directory;
        this.config = config;
        this.limits = limits;
        this.registry = registry;
        this.protection = protection;
        this.processLimit = processLimit;
    }

    void recordSlowLease(long time) {
        slowLeaseAt = time;
    }

    void rejectSlot() {
        rejectedSlots++;
    }

    boolean hasMemoryForLaunch(int heapMb) {
        return new Headroom(heapMb, true).memory > 0;
    }

    /** Advertise global pressure separately from lack of capacity for a new job JVM. */
    void describe(WorkerProfile profile, String workerId, boolean stopped) {
        Set<Long> jobs = registry.chargedJobs();
        String busy = pressure(stopped);
        Headroom room = new Headroom(config.getJobProcessHeapMb(), false);
        String reason = busy == null ? room.refusal() : busy;
        Set<Long> reusable = new HashSet<>();
        if (busy == null) {
            for (Long id : jobs) {
                if (refusal(id, config.getJobProcessHeapMb()) == null) {
                    reusable.add(id);
                }
            }
        }
        profile.setProcessCapacity(reason == null ? room.available() : 0, jobs, reusable, reason);
        profile.setProcessHeapLimitMb(config.jobProcessHeapLimitMb());
        profile.setNewJobHeapLimitMb(busy == null ? room.newJobHeapLimitMb() : 0);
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
        if (registry.hasCleanup()) {
            return "job process cleanup failed";
        }
        if (directory.blocked()) {
            return "previous job process exit unconfirmed";
        }
        if (limits != null && limits.hasPriorGenerations()) {
            return "prior job cgroups still populated";
        }
        if (config.isWorkerLoadEnabled()) {
            long slow = slowLeaseAt;
            if (slow != 0 && System.nanoTime() - slow < TimeUnit.SECONDS.toNanos(15)) {
                return "slow ownership renewal";
            }
            for (JobProcessGeneration generation : registry.generations()) {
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

    String refusal(long jobId, int heapMb) {
        int maximum = config.getJobProcessMaxSlots();
        int slots = registry.slotCount(jobId);
        if (maximum > 0 && slots >= maximum) {
            return "job-process-max-slots";
        }
        JobProcessGeneration generation = registry.generation(jobId);
        if (generation != null) {
            JobProcess child = generation.child;
            if (child == null) {
                return generation.stopping() ? "cleanup pending" : null;
            }
            return generation.stopping() || !child.process.isAlive() || protection.full(child.leaf)
                    ? "process unavailable"
                    : null;
        }
        return slots != 0 ? null : new Headroom(heapMb, false).refusal();
    }

    /**
     * Compute the same capacity for the heartbeat, first slot grant and final pre-launch check. The
     * caller holds the registry lock. The OS sample is published under that lock.
     */
    private final class Headroom {
        private final int processes;
        private final int launches;
        private final long memory;
        private final int heapLimitMb;

        Headroom(int heapMb, boolean launching) {
            // Admission includes every reserved slot. Before fork count only actual commitments,
            // otherwise a drop in available memory could block every outstanding launch.
            int charged = launching ? 0 : registry.chargedJobs().size();
            int pending = charged;
            long unsampled = launching ? 0 : registry.reservedHeapBytes();
            long credit = 0;
            for (JobProcessGeneration generation : registry.generations()) {
                JobProcess child = generation.child;
                if (launching && (child != null || generation.launchApproved)) {
                    charged++;
                    unsampled += (long) generation.heapMb << 20;
                }
                if (child == null) {
                    continue;
                }
                if (child.readyAt != 0) {
                    pending--;
                    if (protection.observed(child.readyAt)) {
                        unsampled -= (long) generation.heapMb << 20;
                    }
                }
                credit += protection.usage(child.leaf);
            }
            int starts = config.getJobProcessMaxConcurrentStarts();
            processes = Math.min(processLimit - charged, registry.availableChannels(heapMb));
            launches = starts == 0 ? Integer.MAX_VALUE : starts - pending;
            // Hard limits always reserve a complete cgroup. In soft mode an explicit smaller
            // heap may fit even when there is no room for the default-sized JVM.
            if (config.getJobProcessMemoryMb() > 0 || !config.isWorkerLoadEnabled()) {
                memory = protection.remaining(charged, unsampled, credit, heapMb);
                heapLimitMb = memory > 0 ? config.jobProcessHeapLimitMb() : 0;
            } else {
                long freeMb = protection.remaining(charged, unsampled, credit, 1);
                memory = Math.floorDiv(freeMb, heapMb);
                heapLimitMb = (int) Math.max(0, Math.min(freeMb, config.jobProcessHeapLimitMb()));
            }
        }

        int newJobHeapLimitMb() {
            return processes > 0 && launches > 0 ? heapLimitMb : 0;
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
