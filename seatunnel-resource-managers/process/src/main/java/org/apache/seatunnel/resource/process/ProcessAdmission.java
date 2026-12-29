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
    private final Optional<JobProcessCgroup> groups;
    private final String member;
    private long sequence;
    private long rejected;
    private volatile long slowRenewal;

    ProcessAdmission(EngineConfig config, String member, Object publicationLock) {
        this.config = config;
        this.member = member;
        this.limit = WorkerLoadProtection.capacity(config);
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
        if (config.isWorkerLoadEnabled()) {
            load.sample(leaves(), trigger);
        }
    }

    boolean needsSampling() {
        return groups.isPresent() || config.isWorkerLoadEnabled();
    }

    private Map<Long, Path> leaves() {
        return groups.map(JobProcessCgroup::snapshot).orElseGet(Map::of);
    }

    void slowRenewal() {
        slowRenewal = System.nanoTime();
    }

    /** Existing jobs may reuse their JVM when only the cold-start budget is exhausted. */
    boolean accept(Map<Long, JobAllocation> jobs, long jobId) {
        Map<Long, Path> leaves = leaves();
        JobAllocation current = jobs.get(jobId);
        boolean allowed = pressure(jobs) == null;
        if (current == null) {
            allowed &= capacity(jobs, leaves).available() > 0;
        } else {
            allowed &= reusable(current, leaves);
        }
        if (!allowed) {
            rejected++;
        }
        return allowed;
    }

    /** Refresh the advertised decision and diagnostics together under the allocation lock. */
    void describe(Map<Long, JobAllocation> jobs, WorkerProfile profile) {
        Map<Long, Path> leaves = leaves();
        String reason = pressure(jobs);
        Set<Long> reusable = new HashSet<>();
        int free = 0;
        if (reason == null) {
            for (JobAllocation job : jobs.values()) {
                if (reusable(job, leaves)) {
                    reusable.add(job.id);
                }
            }
            ProcessCapacity capacity = capacity(jobs, leaves);
            free = capacity.available();
            reason = capacity.reason();
        }
        profile.setProcessCapacity(free, jobs.keySet(), reusable, reason);
        profile.recordProcessUsage(
                jobs.size(), rejected, member, ++sequence, load.sampleAgeMillis());
        if (config.isWorkerLoadEnabled()) {
            profile.setSystemLoadInfo(load.systemLoad());
        }
    }

    private boolean reusable(JobAllocation job, Map<Long, Path> leaves) {
        return job.canReserve() && !load.full(leaves.get(job.id));
    }

    private String pressure(Map<Long, JobAllocation> jobs) {
        if (groups.isPresent()) {
            if (groups.get().cleanupPending()) {
                return "job process cleanup failed";
            }
            if (groups.get().hasPriorGenerations()) {
                return "prior job cgroups still populated";
            }
        }
        if (config.isWorkerLoadEnabled()) {
            long slow = slowRenewal;
            if (slow != 0 && System.nanoTime() - slow < TimeUnit.SECONDS.toNanos(15)) {
                return "slow ownership renewal";
            }
            for (JobAllocation job : jobs.values()) {
                TaskExecutorProcess process = job.process;
                if (process != null && process.getChannel().underPressure()) {
                    return "IPC backlog";
                }
            }
        }
        return load.busy();
    }

    private ProcessCapacity capacity(Map<Long, JobAllocation> jobs, Map<Long, Path> leaves) {
        int pending = 0;
        for (JobAllocation job : jobs.values()) {
            if (job.readyAt == 0) {
                pending++;
            }
        }
        int starts = config.getJobProcessMaxConcurrentStarts();
        int concurrent = starts == 0 ? Integer.MAX_VALUE : starts - pending;
        return new ProcessCapacity(limit - jobs.size(), concurrent, remaining(jobs, leaves, false));
    }

    /** Count only approved starts at fork time so a drop in memory can still admit one job. */
    void approveLaunch(Map<Long, JobAllocation> jobs, JobAllocation job) {
        if (!job.isCurrent()
                || jobs.get(job.id) != job
                || pressure(jobs) != null
                || remaining(jobs, leaves(), true) <= 0) {
            throw new IllegalStateException("Worker unable to start executor for job " + job.id);
        }
        job.launchApproved = true;
    }

    private long remaining(
            Map<Long, JobAllocation> jobs, Map<Long, Path> leaves, boolean committedOnly) {
        int charged = 0;
        int unsampled = 0;
        long credit = 0;
        for (JobAllocation job : jobs.values()) {
            if (committedOnly && !job.launchApproved) {
                continue;
            }
            charged++;
            long ready = job.readyAt;
            if (ready == 0 || !load.observed(ready)) {
                unsampled++;
            }
            credit += load.usage(leaves.get(job.id));
        }
        return load.remaining(charged, unsampled, credit);
    }
}
