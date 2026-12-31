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

package org.apache.seatunnel.resource.process;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.resource.process.admission.ProcessCapacity;
import org.apache.seatunnel.resource.process.admission.SamplingTrigger;
import org.apache.seatunnel.resource.process.admission.WorkerLoadProtection;
import org.apache.seatunnel.resource.process.client.JobProcessCgroup;
import org.apache.seatunnel.resource.process.client.TaskExecutorProcess;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Shares one decision between heartbeat publication, slot admission and the pre-fork check. The
 * worker manager serializes decisions with reservation changes. Sampling reads the OS outside that
 * monitor and publishes one immutable sample under it.
 */
final class ProcessAdmission {
    private final EngineConfig config;
    private final WorkerLoadProtection load;
    private final int limit;
    private final long workerHeap = Runtime.getRuntime().maxMemory();
    private final long ipcPool;
    private final IpcSettings defaultIpc;
    private final Optional<JobProcessCgroup> groups;
    private final String member;
    private long sequence;
    private long rejected;
    private volatile long slowRenewal;

    ProcessAdmission(EngineConfig config, String member, Object publicationLock) {
        this.config = config;
        this.member = member;
        this.limit = WorkerLoadProtection.capacity(config);
        this.ipcPool = (long) (workerHeap * config.getJobProcessIpcConfig().getHeapRatio());
        this.defaultIpc = resolveIpc(config.getJobProcessHeapMb());
        this.load = new WorkerLoadProtection(config, publicationLock);
        this.groups = JobProcessCgroup.from(config);
    }

    Optional<JobProcessCgroup> groups() {
        return groups;
    }

    /** Performs potentially blocking cgroup and system reads on a worker I/O thread. */
    void sample(SamplingTrigger trigger) {
        if (trigger == SamplingTrigger.HEARTBEAT) {
            groups.ifPresent(JobProcessCgroup::retryCleanup);
        }
        load.sample(leaves(), trigger);
    }

    /** Every allocation owns at most one fixed share of the worker pool until removal. */
    IpcSettings settings(int heapMb) {
        return heapMb == config.getJobProcessHeapMb() ? defaultIpc : resolveIpc(heapMb);
    }

    private IpcSettings resolveIpc(int heapMb) {
        return IpcSettings.resolve(config, workerHeap, limit, (long) heapMb << 20);
    }

    private Map<Long, Path> leaves() {
        return groups.map(JobProcessCgroup::snapshot).orElseGet(Map::of);
    }

    void slowRenewal() {
        slowRenewal = System.nanoTime();
    }

    /** Existing jobs may reuse their JVM when only the cold-start budget is exhausted. */
    boolean accept(Map<Long, JobAllocation> jobs, long jobId, int heapMb) {
        Map<Long, Path> leaves = leaves();
        JobAllocation current = jobs.get(jobId);
        if (pressure() == null) {
            if (current != null) {
                if (current.heapMb == heapMb
                        && !congested(current)
                        && canReserve(current, leaves)) {
                    return true;
                }
            } else if (!backlog(jobs) && capacity(jobs, leaves, heapMb).available() > 0) {
                return true;
            }
        }
        rejected++;
        return false;
    }

    /** Fresh starts pause on any backed-up channel. Healthy siblings can keep using their JVM. */
    private boolean backlog(Map<Long, JobAllocation> jobs) {
        for (JobAllocation job : jobs.values()) {
            if (congested(job)) {
                return true;
            }
        }
        return false;
    }

    private boolean congested(JobAllocation job) {
        TaskExecutorProcess process = job.process;
        return process != null && process.getChannel().underPressure();
    }

    /** Refresh the advertised decision and diagnostics together under the allocation lock. */
    void describe(Map<Long, JobAllocation> jobs, WorkerProfile profile) {
        Map<Long, Path> leaves = leaves();
        String reason = pressure();
        Set<Long> reusable = new HashSet<>();
        long reserved = 0, inbound = 0, outbound = 0;
        int pending = 0;
        boolean backlog = false;
        for (JobAllocation job : jobs.values()) {
            reserved += job.ipc.chargeBytes();
            TaskExecutorProcess process = job.process;
            if (process != null) {
                JobProcessChannel channel = process.getChannel();
                inbound += channel.inboundBytes();
                outbound += channel.outboundBytes();
                pending += channel.pendingRequests();
            }
            if (congested(job)) {
                backlog = true;
            } else if (reason == null && canReserve(job, leaves)) {
                reusable.add(job.id);
            }
        }
        if (reason == null && backlog) {
            reason = "IPC backlog";
        }
        ProcessCapacity capacity = capacity(jobs, leaves, config.getJobProcessHeapMb());
        boolean paused = reason != null;
        profile.setProcessCapacity(
                paused ? 0 : capacity.available(),
                jobs.keySet(),
                reusable,
                paused ? reason : capacity.reason());
        profile.recordProcessMemory(
                config.getJobProcessHeapMb(),
                config.jobProcessHeapLimitMb(),
                config.getJobProcessMemoryMb(),
                capacity.remainingBytes(),
                paused ? 0 : capacity.availableStarts());
        for (JobAllocation job : jobs.values()) {
            profile.recordProcessHeap(job.id, job.heapMb);
        }
        profile.recordProcessIpc(ipcPool, reserved, inbound, outbound, pending);
        profile.recordProcessUsage(
                jobs.size(), rejected, member, ++sequence, load.sampleAgeMillis());
        profile.setSystemLoadInfo(load.systemLoad());
    }

    private boolean canReserve(JobAllocation job, Map<Long, Path> leaves) {
        return job.canReserve() && !load.full(leaves.get(job.id));
    }

    private String pressure() {
        if (groups.isPresent()) {
            if (groups.get().cleanupPending()) {
                return "job process cleanup failed";
            }
            if (groups.get().hasPriorGenerations()) {
                return "prior job cgroups still populated";
            }
        }
        long slow = slowRenewal;
        if (slow != 0 && System.nanoTime() - slow < TimeUnit.SECONDS.toNanos(15)) {
            return "slow ownership renewal";
        }
        return load.busy();
    }

    private ProcessCapacity capacity(
            Map<Long, JobAllocation> jobs, Map<Long, Path> leaves, int heapMb) {
        int pending = 0;
        for (JobAllocation job : jobs.values()) {
            if (job.readyAt == 0) {
                pending++;
            }
        }
        int starts = config.getJobProcessMaxConcurrentStarts();
        int concurrent = starts == 0 ? Integer.MAX_VALUE : starts - pending;
        return new ProcessCapacity(
                limit - jobs.size(),
                concurrent,
                remaining(jobs, leaves, false),
                load.reservationBytes(heapMb));
    }

    /** Count only approved starts at fork time so a drop in memory can still admit one job. */
    void approveLaunch(Map<Long, JobAllocation> jobs, JobAllocation job) {
        if (!job.isCurrent()
                || jobs.get(job.id) != job
                || pressure() != null
                || remaining(jobs, leaves(), true) < load.reservationBytes(job.heapMb)) {
            throw new IllegalStateException("Worker unable to start executor for job " + job.id);
        }
        job.launchApproved = true;
    }

    private long remaining(
            Map<Long, JobAllocation> jobs, Map<Long, Path> leaves, boolean committedOnly) {
        long remaining = load.availableBytes();
        for (JobAllocation job : jobs.values()) {
            if (!committedOnly || job.launchApproved) {
                remaining -= load.pendingBytes(job.heapMb, job.readyAt, leaves.get(job.id));
            }
        }
        return remaining;
    }
}
