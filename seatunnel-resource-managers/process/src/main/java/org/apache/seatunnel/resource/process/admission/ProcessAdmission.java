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

package org.apache.seatunnel.resource.process.admission;

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.resource.process.allocation.JobAllocation;
import org.apache.seatunnel.resource.process.cgroup.CgroupManager;
import org.apache.seatunnel.resource.process.config.AdmissionSettings;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.monitor.WorkerLoadSnapshot;
import org.apache.seatunnel.resource.process.worker.lifecycle.TaskExecutorProcess;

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
public final class ProcessAdmission {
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

    public ProcessAdmission(EngineConfig config, String member, Optional<CgroupManager> groups) {
        this.config = config;
        this.member = member;
        this.limits = AdmissionSettings.resolve(config);
        this.ipcPool = (long) (workerHeap * config.getJobProcessIpcConfig().getHeapRatio());
        this.defaultIpc = resolveIpc(limits.defaultHeapMb());
        this.load = new WorkerLoadProtection(limits);
        this.groups = groups;
    }

    public void update(WorkerLoadSnapshot snapshot) {
        load.update(snapshot);
    }

    public void refreshMemory(WorkerLoadSnapshot.Memory memory) {
        load.refreshMemory(memory);
    }

    public void invalidate() {
        load.invalidate();
    }

    /** Every allocation owns at most one fixed share of the worker pool until removal. */
    public IpcSettings settings(int heapMb) {
        return heapMb == limits.defaultHeapMb() ? defaultIpc : resolveIpc(heapMb);
    }

    private IpcSettings resolveIpc(int heapMb) {
        return IpcSettings.resolve(config, workerHeap, limits.processLimit(), (long) heapMb << 20);
    }

    public void slowRenewal() {
        slowRenewal = System.nanoTime();
    }

    /** Existing jobs may reuse their JVM when only the cold-start budget is exhausted. */
    public boolean accept(Map<Long, JobAllocation> jobs, long jobId, int heapMb) {
        JobAllocation current = jobs.get(jobId);
        if (pressure() == null
                && (current == null
                        ? canStart(jobs, heapMb)
                        : current.getHeapMb() == heapMb
                                && !congested(current)
                                && canReserve(current))) {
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
        TaskExecutorProcess process = job.getProcess();
        return process != null && process.getChannel().underPressure();
    }

    /** Refresh the advertised decision and diagnostics together under the allocation lock. */
    public void describe(Map<Long, JobAllocation> jobs, WorkerProfile profile) {
        ProcessCapacity capacity = capacity(jobs.size(), limits.defaultHeapMb());
        String reason = pressure();
        Set<Long> reusable = new HashSet<>();
        long reserved = 0, inbound = 0, outbound = 0;
        int pending = 0;
        boolean backlog = false;
        for (JobAllocation job : jobs.values()) {
            reserve(capacity, job);
            reserved += job.getIpc().chargeBytes();
            TaskExecutorProcess process = job.getProcess();
            if (process != null) {
                JobProcessChannel channel = process.getChannel();
                inbound += channel.inboundBytes();
                outbound += channel.outboundBytes();
                pending += channel.pendingRequests();
            }
            if (congested(job)) {
                backlog = true;
            } else if (reason == null && canReserve(job)) {
                reusable.add(job.getId());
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
            profile.recordProcessHeap(job.getId(), job.getHeapMb());
        }
        profile.recordProcessIpc(ipcPool, reserved, inbound, outbound, pending);
        profile.recordProcessUsage(
                jobs.size(), rejected, member, ++sequence, load.sampleAgeMillis());
        profile.setSystemLoadInfo(load.systemLoad());
    }

    private boolean canReserve(JobAllocation job) {
        return job.canReserve()
                && (groups.isEmpty() || !load.full(groups.get().current(job.getId())));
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
        long used = groups.isPresent() ? load.usageBytes(groups.get().current(job.getId())) : 0;
        capacity.reserve(job.getHeapMb(), job.getReadyAt(), used);
    }

    private ProcessCapacity capacity(int allocated, int heapMb) {
        return new ProcessCapacity(
                limits, allocated, heapMb, load.sampledAt(), load.availableBytes());
    }

    /**
     * At fork time only approved starts compete for memory. Otherwise pending grants can block each
     * other when headroom drops after the slots were granted.
     */
    public boolean canLaunch(Map<Long, JobAllocation> jobs, int heapMb) {
        if (pressure() != null) {
            return false;
        }
        ProcessCapacity capacity = capacity(jobs.size(), heapMb);
        for (JobAllocation job : jobs.values()) {
            if (job.isLaunchApproved()) {
                reserve(capacity, job);
            }
        }
        return capacity.hasMemory();
    }
}
