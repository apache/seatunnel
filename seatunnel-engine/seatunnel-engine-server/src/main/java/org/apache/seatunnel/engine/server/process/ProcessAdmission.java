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

import org.apache.seatunnel.engine.core.job.JobRunIdentity;
import org.apache.seatunnel.engine.server.process.ProcessBackend.Generation;
import org.apache.seatunnel.engine.server.process.ipc.IpcBudget;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Worker-local charges, guarded by the backend registry lock. A slot, a live generation and an
 * outstanding cgroup cleanup for the same run consume one process budget together. No blocking I/O.
 */
final class ProcessAdmission {
    private final Map<Long, JobAllocation> jobs = new HashMap<>();

    private final long pool;
    private final IpcBudget initial;

    ProcessAdmission(long workerHeap, int processes, long maxChildHeap) {
        pool = workerHeap / 2;
        initial = IpcBudget.worker(pool, processes, maxChildHeap);
    }

    // The allocation owns the charge, so duplicate releases and late exits cannot refund twice.
    int availableChannels() {
        long charged = 0;
        for (JobAllocation job : jobs.values()) {
            charged += job.budget.charge;
        }
        return (int) Math.min(Integer.MAX_VALUE, (pool - charged) / initial.charge);
    }

    private JobAllocation allocate(JobRunIdentity run) {
        if (availableChannels() <= 0) {
            throw new IllegalStateException("Insufficient Worker heap for another job IPC channel");
        }
        return new JobAllocation(run, initial);
    }

    /** Publish only the negotiated reduction of the current generation's existing charge. */
    void confirm(Generation generation, int accepted) {
        JobAllocation job = jobs.get(generation.jobId);
        if (job == null || job.generation != generation || accepted > job.budget.frame) {
            throw new IllegalStateException("Unexpected IPC budget for job " + generation.jobId);
        }
        job.budget = job.budget.narrow(accepted);
    }

    static final class JobAllocation {
        private final JobRunIdentity owner;
        private final Set<String> sequences = new HashSet<>();
        private Generation generation;
        private Path cleanup;

        private IpcBudget budget;

        JobAllocation(JobRunIdentity owner, IpcBudget budget) {
            this.budget = budget;
            this.owner = owner;
        }

        boolean idle() {
            return sequences.isEmpty() && generation == null && cleanup == null;
        }
    }

    Set<Long> chargedJobs() {
        return Set.copyOf(jobs.keySet());
    }

    boolean canJoin(long id, JobRunIdentity run) {
        JobAllocation job = jobs.get(id);
        return job == null || Objects.equals(job.owner, run);
    }

    boolean owns(long id, JobRunIdentity run, String sequence) {
        return canJoin(id, run) && allocated(id, sequence);
    }

    boolean allocated(long id, String sequence) {
        JobAllocation job = jobs.get(id);
        return job != null && job.sequences.contains(sequence);
    }

    int slotCount(long id) {
        JobAllocation job = jobs.get(id);
        return job == null ? 0 : job.sequences.size();
    }

    void reserve(long id, JobRunIdentity run, String sequence) {
        if (!canJoin(id, run)) {
            throw new IllegalStateException("Different run owns the process for job " + id);
        }
        jobs.computeIfAbsent(id, ignored -> allocate(run)).sequences.add(sequence);
    }

    void release(long id, JobRunIdentity run, String sequence) {
        JobAllocation job = jobs.get(id);
        if (job != null
                && Objects.equals(job.owner, run)
                && job.sequences.remove(sequence)
                && job.idle()) {
            jobs.remove(id);
        }
    }

    Generation generation(long id) {
        JobAllocation job = jobs.get(id);
        return job == null ? null : job.generation;
    }

    Iterable<Generation> generations() {
        return () ->
                jobs.values().stream()
                        .map(job -> job.generation)
                        .filter(Objects::nonNull)
                        .iterator();
    }

    Generation beginLaunch(long id) {
        // Direct execution has no slot or run envelope.
        JobAllocation job = jobs.computeIfAbsent(id, ignored -> allocate(null));
        if (job.generation != null || job.cleanup != null) {
            throw new IllegalStateException("Previous generation still owns job " + id);
        }
        job.generation = new Generation(id, job.owner, job.budget.frame);
        return job.generation;
    }

    boolean retired(Generation expected) {
        JobAllocation job = jobs.get(expected.jobId);
        if (job == null || job.generation != expected) {
            return false;
        }
        job.generation = null;
        if (job.idle()) {
            jobs.remove(expected.jobId);
        }
        return true;
    }

    void retainCleanup(Generation expected, Path leaf) {
        JobAllocation job = jobs.get(expected.jobId);
        if (job != null && job.generation == expected) {
            job.cleanup = leaf;
        }
    }

    boolean hasCleanup() {
        return jobs.values().stream().anyMatch(job -> job.cleanup != null);
    }

    boolean hasCleanup(long id) {
        JobAllocation job = jobs.get(id);
        return job != null && job.cleanup != null;
    }

    Map<Long, Path> pendingCleanup() {
        Map<Long, Path> pending = new HashMap<>();
        jobs.forEach(
                (id, job) -> {
                    if (job.cleanup != null) {
                        pending.put(id, job.cleanup);
                    }
                });
        return pending;
    }

    void cleaned(long id, Path leaf) {
        JobAllocation job = jobs.get(id);
        if (job != null && leaf.equals(job.cleanup)) {
            job.cleanup = null;
            if (job.idle()) {
                jobs.remove(id);
            }
        }
    }
}
