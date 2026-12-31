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
import org.apache.seatunnel.resource.process.admission.WorkerLoadProtection;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.client.TaskExecutorProcess;
import org.apache.seatunnel.resource.process.config.AdmissionSettings;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot;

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
    private final AdmissionSettings limits;
    private final long workerHeap = Runtime.getRuntime().maxMemory();
    private final long ipcPool;
    private final IpcSettings defaultIpc;
    private final Optional<CgroupManager> groups;
    private final String member;
    private long sequence;
    private long rejected;
    private volatile long slowRenewal;

    ProcessAdmission(EngineConfig config, String member, Optional<CgroupManager> groups) {
        this.config = config;
        this.member = member;
        this.limits = AdmissionSettings.resolve(config);
        this.ipcPool = (long) (workerHeap * config.getJobProcessIpcConfig().getHeapRatio());
        this.defaultIpc = resolveIpc(limits.defaultHeapMb());
        this.load = new WorkerLoadProtection(limits);
        this.groups = groups;
    }

    void update(WorkerLoadSnapshot snapshot) {
        load.update(snapshot);
    }

    void refreshMemory(WorkerLoadSnapshot.Memory memory) {
        load.refreshMemory(memory);
    }

    void invalidate() {
        load.invalidate();
    }

    /** Every allocation owns at most one fixed share of the worker pool until removal. */
    IpcSettings settings(int heapMb) {
        return heapMb == limits.defaultHeapMb() ? defaultIpc : resolveIpc(heapMb);
    }

    private IpcSettings resolveIpc(int heapMb) {
        return IpcSettings.resolve(config, workerHeap, limits.processLimit(), (long) heapMb << 20);
    }

    void slowRenewal() {
        slowRenewal = System.nanoTime();
    }

    /** Existing jobs may reuse their JVM when only the cold-start budget is exhausted. */
    boolean accept(Map<Long, JobAllocation> jobs, long jobId, int heapMb) {
        JobAllocation current = jobs.get(jobId);
        if (pressure() == null
                && (current == null
                        ? canStart(jobs, heapMb)
                        : current.heapMb == heapMb && !congested(current) && canReserve(current))) {
            return true;
        }
        rejected++;
        return false;
    }

    /** Any backed-up channel pauses cold starts. A healthy sibling can still reuse its JVM. */
    private boolean canStart(Map<Long, JobAllocation> jobs, int heapMb) {
        ProcessCapacity capacity = capacity(jobs.size(), heapMb);
        for (JobAllocation job : jobs.values()) {
            if (congested(job)) {
                return false;
            }
            reserve(capacity, job);
        }
        return capacity.available() > 0;
    }

    private boolean congested(JobAllocation job) {
        TaskExecutorProcess process = job.process;
        return process != null && process.getChannel().underPressure();
    }

    /** Refresh the advertised decision and diagnostics together under the allocation lock. */
    void describe(Map<Long, JobAllocation> jobs, WorkerProfile profile) {
        ProcessCapacity capacity = capacity(jobs.size(), limits.defaultHeapMb());
        String reason = pressure();
        Set<Long> reusable = new HashSet<>();
        long reserved = 0, inbound = 0, outbound = 0;
        int pending = 0;
        boolean backlog = false;
        for (JobAllocation job : jobs.values()) {
            reserve(capacity, job);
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
            } else if (reason == null && canReserve(job)) {
                reusable.add(job.id);
            }
        }
        if (reason == null && backlog) {
            reason = "IPC backlog";
        }
        boolean paused = reason != null;
        profile.setProcessCapacity(
                paused ? 0 : capacity.available(),
                jobs.keySet(),
                reusable,
                paused ? reason : capacity.reason());
        profile.recordProcessMemory(
                limits.defaultHeapMb(),
                limits.maxHeapMb(),
                limits.processMemoryMb(),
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

    private boolean canReserve(JobAllocation job) {
        return job.canReserve() && (groups.isEmpty() || !load.full(groups.get().current(job.id)));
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

    private void reserve(ProcessCapacity capacity, JobAllocation job) {
        long used = groups.isPresent() ? load.usageBytes(groups.get().current(job.id)) : 0;
        capacity.reserve(job.heapMb, job.readyAt, used);
    }

    private ProcessCapacity capacity(int allocated, int heapMb) {
        return new ProcessCapacity(
                limits, allocated, heapMb, load.sampledAt(), load.availableBytes());
    }

    /**
     * At fork time only approved starts compete for memory. Otherwise pending grants can block each
     * other when headroom drops after the slots were granted.
     */
    void approveLaunch(Map<Long, JobAllocation> jobs, JobAllocation job) {
        if (!job.isCurrent()
                || jobs.get(job.id) != job
                || pressure() != null
                || !canLaunch(jobs, job.heapMb)) {
            throw new IllegalStateException("Worker unable to start executor for job " + job.id);
        }
        job.launchApproved = true;
    }

    private boolean canLaunch(Map<Long, JobAllocation> jobs, int heapMb) {
        ProcessCapacity capacity = capacity(jobs.size(), heapMb);
        for (JobAllocation job : jobs.values()) {
            if (job.launchApproved) {
                reserve(capacity, job);
            }
        }
        return capacity.hasMemory();
    }
}
