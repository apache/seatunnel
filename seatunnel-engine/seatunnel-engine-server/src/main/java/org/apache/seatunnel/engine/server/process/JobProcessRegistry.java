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
import org.apache.seatunnel.engine.server.process.ipc.IpcBudget;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Worker-local charges, guarded by the backend registry lock. A slot, a live generation and an
 * outstanding cgroup cleanup for the same run consume one process budget together. No blocking I/O.
 */
final class JobProcessRegistry {
    private final Map<Long, JobProcessAllocation> jobs = new HashMap<>();

    private final long pool;
    private final int processes;
    private final int defaultHeapMb;

    JobProcessRegistry(long workerHeap, int processes, int defaultHeapMb) {
        pool = workerHeap / 2;
        this.processes = processes;
        this.defaultHeapMb = defaultHeapMb;
        budget(defaultHeapMb);
    }

    private IpcBudget budget(int heapMb) {
        return IpcBudget.worker(pool, processes, (long) heapMb << 20);
    }

    // Only live allocations carry a charge. Repeated releases cannot add credit.
    int availableChannels(int heapMb) {
        long remaining = pool;
        for (JobProcessAllocation job : jobs.values()) {
            remaining -= job.budget.charge;
        }
        return (int) Math.min(Integer.MAX_VALUE, remaining / budget(heapMb).charge);
    }

    private JobProcessAllocation allocate(JobRunIdentity run, int heapMb) {
        if (availableChannels(heapMb) <= 0) {
            throw new IllegalStateException("Insufficient Worker heap for another job IPC channel");
        }
        return new JobProcessAllocation(run, heapMb, budget(heapMb));
    }

    /** Publish only the negotiated reduction of the current generation's existing charge. */
    void confirm(JobProcessGeneration generation, int accepted) {
        JobProcessAllocation job = jobs.get(generation.jobId);
        if (job == null || job.generation != generation || accepted > job.budget.frame) {
            throw new IllegalStateException("Unexpected IPC budget for job " + generation.jobId);
        }
        job.budget = job.budget.narrow(accepted);
    }

    static final class JobProcessAllocation {
        private final JobRunIdentity owner;
        private final int heapMb;
        // false until the first deploy consumes this reservation.
        private final Map<String, Boolean> sequences = new HashMap<>();
        private JobProcessGeneration generation;
        private Path cleanup;

        private IpcBudget budget;

        JobProcessAllocation(JobRunIdentity owner, int heapMb, IpcBudget budget) {
            this.heapMb = heapMb;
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
        JobProcessAllocation job = jobs.get(id);
        return job == null || Objects.equals(job.owner, run);
    }

    boolean owns(long id, JobRunIdentity run, String sequence) {
        return canJoin(id, run) && allocated(id, sequence);
    }

    boolean allocated(long id, String sequence) {
        JobProcessAllocation job = jobs.get(id);
        return job != null && job.sequences.containsKey(sequence);
    }

    int slotCount(long id) {
        JobProcessAllocation job = jobs.get(id);
        return job == null ? 0 : job.sequences.size();
    }

    boolean matches(long id, JobRunIdentity run, int heapMb) {
        JobProcessAllocation job = jobs.get(id);
        return job == null || (Objects.equals(job.owner, run) && job.heapMb == heapMb);
    }

    void reserve(long id, JobRunIdentity run, String sequence, int heapMb) {
        if (!matches(id, run, heapMb)) {
            throw new IllegalStateException("Run or heap changed for reserved job " + id);
        }
        jobs.computeIfAbsent(id, ignored -> allocate(run, heapMb))
                .sequences
                .putIfAbsent(sequence, false);
    }

    boolean consumed(long id, String sequence) {
        JobProcessAllocation job = jobs.get(id);
        return sequence != null && job != null && Boolean.TRUE.equals(job.sequences.get(sequence));
    }

    void consume(long id, String sequence) {
        if (sequence != null) {
            jobs.get(id).sequences.replace(sequence, true);
        }
    }

    boolean awaitingDeployment(long id) {
        JobProcessAllocation job = jobs.get(id);
        return job != null && job.sequences.containsValue(false);
    }

    long reservedHeapBytes() {
        long bytes = 0;
        for (JobProcessAllocation job : jobs.values()) {
            bytes += (long) job.heapMb << 20;
        }
        return bytes;
    }

    void release(long id, JobRunIdentity run, String sequence) {
        JobProcessAllocation job = jobs.get(id);
        if (job != null
                && Objects.equals(job.owner, run)
                && job.sequences.remove(sequence) != null
                && job.idle()) {
            jobs.remove(id);
        }
    }

    JobProcessGeneration generation(long id) {
        JobProcessAllocation job = jobs.get(id);
        return job == null ? null : job.generation;
    }

    Iterable<JobProcessGeneration> generations() {
        return () ->
                jobs.values().stream()
                        .map(job -> job.generation)
                        .filter(Objects::nonNull)
                        .iterator();
    }

    JobProcessGeneration beginLaunch(long id) {
        // Direct execution has no slot or run envelope.
        JobProcessAllocation job =
                jobs.computeIfAbsent(id, ignored -> allocate(null, defaultHeapMb));
        if (job.generation != null || job.cleanup != null) {
            throw new IllegalStateException("Previous generation still owns job " + id);
        }
        job.generation = new JobProcessGeneration(id, job.owner, job.heapMb, job.budget.frame);
        return job.generation;
    }

    boolean retired(JobProcessGeneration expected) {
        JobProcessAllocation job = jobs.get(expected.jobId);
        if (job == null || job.generation != expected) {
            return false;
        }
        expected.terminated();
        job.generation = null;
        if (job.idle()) {
            jobs.remove(expected.jobId);
        }
        return true;
    }

    void retainCleanup(JobProcessGeneration expected, Path leaf) {
        JobProcessAllocation job = jobs.get(expected.jobId);
        if (job != null && job.generation == expected) {
            job.cleanup = leaf;
        }
    }

    boolean hasCleanup() {
        return jobs.values().stream().anyMatch(job -> job.cleanup != null);
    }

    boolean hasCleanup(long id) {
        JobProcessAllocation job = jobs.get(id);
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
        JobProcessAllocation job = jobs.get(id);
        if (job != null && leaf.equals(job.cleanup)) {
            job.cleanup = null;
            if (job.idle()) {
                jobs.remove(id);
            }
        }
    }
}
