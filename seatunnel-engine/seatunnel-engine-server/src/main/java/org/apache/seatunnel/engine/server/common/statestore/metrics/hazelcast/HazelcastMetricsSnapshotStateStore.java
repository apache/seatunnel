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

package org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast;

import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/**
 * Implementation backed by a partitioned Hazelcast metrics {@link IMap}.
 *
 * <p>The local counters ({@link #size()}, {@link #activePartitionKeyCount()}) are owned by the
 * member that performs each mutation: they are derived from the authoritative entry size returned
 * by the server-side entry processors. They are observability-only. After a master switch a report
 * already in flight to the previous master can update the IMap without updating the successor's
 * counters, so the gauges may under-report until the next per-pipeline mutation or {@link
 * #refreshStats()} corrects them. No cleanup, recovery or scheduling decision depends on them.
 */
@Slf4j
public class HazelcastMetricsSnapshotStateStore
        implements MetricsSnapshotStateStore, AutoCloseable {

    private final IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap;
    private final AtomicLong taskSnapshotCount = new AtomicLong();
    /** Bumped by every local mutation, so a scan that overlapped one is not published. */
    private final AtomicLong mutationVersion = new AtomicLong();

    /**
     * Version at which each pipeline was last mutated on this member. A refresh only drops the
     * pipelines that mutated while its scan ran instead of discarding the whole scan, and keeps the
     * local counters of those pipelines, which the mutation itself maintained. Entries are pruned
     * by {@link #refreshStats()} once no scan that started before them can still be published.
     */
    private final ConcurrentMap<PipelineLocation, Long> lastMutationVersionByPipeline =
            new ConcurrentHashMap<>();

    /**
     * One monitor per pipeline. It keeps the mutations of a single pipeline, and the counts they
     * return, in order without holding {@link #statsLock} or a counter-map bin lock across the
     * remote invocation.
     */
    private final ConcurrentMap<PipelineLocation, Object> pipelineMutationLocks =
            new ConcurrentHashMap<>();

    private final ReadWriteLock statsLock = new ReentrantReadWriteLock();
    private final ConcurrentMap<PipelineLocation, Integer> taskCountsByPartitionKey =
            new ConcurrentHashMap<>();

    public HazelcastMetricsSnapshotStateStore(
            IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap) {
        this.metricsImap = metricsImap;
        // No scan here. The store families are built under the state-store initialization monitor,
        // so a distributed scan in this constructor would delay the first authoritative access of
        // the checkpoint counter on a fresh member. Seeding belongs to the activation-time refresh,
        // which the server submits on its dedicated observability executor.
    }

    @Override
    public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return;
        }
        checkMutationInterrupted();

        Map<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> byPipeline =
                new HashMap<>();
        snapshot.forEach(
                (taskLocation, metrics) ->
                        byPipeline
                                .computeIfAbsent(pipelineOf(taskLocation), key -> new HashMap<>())
                                .put(taskLocation, metrics));

        byPipeline
                .entrySet()
                .parallelStream()
                .forEach(
                        entry -> {
                            PipelineLocation pipeline = entry.getKey();
                            MergeTaskMetricsEntryProcessor processor =
                                    new MergeTaskMetricsEntryProcessor(entry.getValue());
                            mutatePipeline(
                                    pipeline, () -> metricsImap.executeOnKey(pipeline, processor));
                        });
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation taskLocation) {
        return metricsImap.executeOnKey(
                pipelineOf(taskLocation), new GetTaskMetricsEntryProcessor(taskLocation));
    }

    @Override
    public void remove(TaskLocation taskLocation) {
        checkMutationInterrupted();
        PipelineLocation pipeline = pipelineOf(taskLocation);
        mutatePipeline(
                pipeline,
                () ->
                        metricsImap.executeOnKey(
                                pipeline, new RemoveTaskMetricsEntryProcessor(taskLocation)));
    }

    @Override
    public void removePipeline(PipelineLocation pipelineLocation) {
        checkMutationInterrupted();
        mutatePipeline(
                pipelineLocation,
                () -> {
                    metricsImap.delete(pipelineLocation);
                    return 0;
                });
    }

    @Override
    public boolean containsPipeline(PipelineLocation pipelineLocation) {
        return metricsImap.containsKey(pipelineLocation);
    }

    @Override
    public int size() {
        return Math.toIntExact(taskSnapshotCount.get());
    }

    @Override
    public boolean isEmpty() {
        return taskSnapshotCount.get() == 0L;
    }

    @Override
    public int activePartitionKeyCount() {
        return taskCountsByPartitionKey.size();
    }

    private static PipelineLocation pipelineOf(TaskLocation taskLocation) {
        Objects.requireNonNull(taskLocation, "Task location must not be null");
        TaskGroupLocation taskGroupLocation =
                Objects.requireNonNull(
                        taskLocation.getTaskGroupLocation(),
                        "Task location must have a task group location");
        return Objects.requireNonNull(
                taskGroupLocation.getPipelineLocation(),
                "Task group location must have a pipeline location");
    }

    private static void checkMutationInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new SeaTunnelEngineException("Interrupted while updating metrics snapshots");
        }
    }

    @Override
    public void close() {
        statsLock.writeLock().lock();
        try {
            taskCountsByPartitionKey.clear();
            taskSnapshotCount.set(0L);
            lastMutationVersionByPipeline.clear();
            pipelineMutationLocks.clear();
        } finally {
            statsLock.writeLock().unlock();
        }
    }

    @Override
    public void refreshStats() {
        // Scan outside the write lock so concurrent merge/remove on this member are not blocked for
        // the duration of a distributed value-carrying scan; only the counter swap below is
        // serialized against mutations. A mutation that landed while the scan ran is ordered after
        // the value the scan read, so publishing that pipeline would resurrect a removal that
        // cleared a finished pipeline. Only such pipelines are dropped from the published scan:
        // every other scanned pipeline is still authoritative, and the dropped ones keep the
        // counters their own mutation applied.
        long scannedAtVersion = mutationVersion.get();
        Map<PipelineLocation, Integer> snapshotCounts = scanPipelineCounts();
        statsLock.writeLock().lock();
        try {
            Map<PipelineLocation, Integer> published = new HashMap<>();
            for (Map.Entry<PipelineLocation, Integer> scanned : snapshotCounts.entrySet()) {
                Long mutatedAt = lastMutationVersionByPipeline.get(scanned.getKey());
                if (mutatedAt == null || mutatedAt <= scannedAtVersion) {
                    published.put(scanned.getKey(), scanned.getValue());
                }
            }
            // A pipeline mutated during the scan that the scan did not see keeps its local counter,
            // which its own mutation maintained.
            for (Map.Entry<PipelineLocation, Long> mutated :
                    lastMutationVersionByPipeline.entrySet()) {
                if (mutated.getValue() > scannedAtVersion) {
                    Integer local = taskCountsByPartitionKey.get(mutated.getKey());
                    if (local != null) {
                        published.put(mutated.getKey(), local);
                    }
                }
            }
            taskCountsByPartitionKey.clear();
            taskCountsByPartitionKey.putAll(published);
            taskSnapshotCount.set(published.values().stream().mapToLong(Integer::longValue).sum());
            // No scan that started before these versions can still be published, so the markers are
            // no longer needed.
            long publishedAtVersion = mutationVersion.get();
            lastMutationVersionByPipeline
                    .entrySet()
                    .removeIf(e -> e.getValue() <= publishedAtVersion);
        } finally {
            statsLock.writeLock().unlock();
        }
    }

    private Map<PipelineLocation, Integer> scanPipelineCounts() {
        Map<PipelineLocation, Integer> snapshotCounts = new HashMap<>();
        // Legacy numeric keys may still share this map after an upgrade. They are intentionally
        // ignored here (not deleted) and disappear on the next full-cluster restart, because the
        // metrics map is not persisted.
        BiConsumer<Object, Map<TaskLocation, SeaTunnelMetricsContext>> recordCount =
                (key, metrics) -> {
                    if (key instanceof PipelineLocation && metrics != null && !metrics.isEmpty()) {
                        snapshotCounts.put((PipelineLocation) key, metrics.size());
                    }
                };
        metricsImap.forEach(recordCount);
        return snapshotCounts;
    }

    /** Keeps a pipeline mutation and its returned count in the same order on the coordinator. */
    private void mutatePipeline(PipelineLocation pipeline, Supplier<Integer> mutation) {
        // The remote invocation runs outside statsLock and outside the counter map's bin lock, so
        // one slow partition owner cannot stall the report path of unrelated pipelines or a
        // refresh that is queued for the write lock. A per-pipeline monitor keeps the mutations of
        // one pipeline, and the counts they return, in order.
        synchronized (pipelineMutationLock(pipeline)) {
            Integer count;
            try {
                count = mutation.get();
            } catch (RuntimeException | Error e) {
                // The invocation may still have been applied on the partition owner, so a scan that
                // overlapped it must not publish the value it read before the mutation.
                applyMutationResult(pipeline, null);
                throw e;
            }
            applyMutationResult(pipeline, count);
        }
    }

    private Object pipelineMutationLock(PipelineLocation pipeline) {
        return pipelineMutationLocks.computeIfAbsent(pipeline, key -> new Object());
    }

    /**
     * Applies the count a mutation returned and marks the pipeline as mutated. A {@code null} count
     * only invalidates overlapping scans; the counters themselves stay as they are.
     */
    private void applyMutationResult(PipelineLocation pipeline, Integer count) {
        statsLock.readLock().lock();
        try {
            if (count != null) {
                taskCountsByPartitionKey.compute(
                        pipeline,
                        (key, previous) -> {
                            taskSnapshotCount.addAndGet(count - (previous == null ? 0 : previous));
                            return count == 0 ? null : count;
                        });
            }
            // Bumped after the mutation completed, while the read lock is still held, and also when
            // the invocation failed: a failed invocation may still have been applied on the
            // partition owner. A refresh that read the version before this mutation finished can
            // therefore not publish the pipeline it read: it either waited for the write lock and
            // observes the new version, or acquired the write lock only after this read lock was
            // released.
            long version = mutationVersion.incrementAndGet();
            lastMutationVersionByPipeline.put(pipeline, version);
        } finally {
            statsLock.readLock().unlock();
        }
    }
}
