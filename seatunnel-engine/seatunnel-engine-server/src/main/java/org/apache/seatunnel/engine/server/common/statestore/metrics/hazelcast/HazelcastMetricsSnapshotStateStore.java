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
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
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
 *
 * <p>The coordination state this store keeps for a pipeline is strictly bounded: mutation ordering
 * uses a fixed stripe array, and the scan-overlap markers exist only for the duration of one {@link
 * #refreshStats()} scan, so a long-lived member retains nothing per historical pipeline.
 */
@Slf4j
public class HazelcastMetricsSnapshotStateStore
        implements MetricsSnapshotStateStore, AutoCloseable {

    /** Number of striped mutation monitors; fixed, so the array never grows with pipelines. */
    private static final int MUTATION_LOCK_STRIPES = 1024;

    private final IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap;
    private final AtomicLong taskSnapshotCount = new AtomicLong();

    /**
     * Pipelines mutated while the scan of the currently running {@link #refreshStats()} reads the
     * map, or {@code null} when no scan runs. A mutation records its pipeline here so a scan that
     * read the pre-mutation value cannot publish that stale value after the mutation applied its
     * own authoritative count. The set is installed before the scan starts and cleared once the
     * scan published (or failed), so steady-state operation retains no per-pipeline state. All
     * accesses happen under {@link #statsLock}, whose read and write sides provide the
     * happens-before ordering between a mutation and a scan.
     */
    private Set<PipelineLocation> activeScanMutatedPipelines;

    /**
     * Single-flight guard for {@link #refreshStats()}. The scan-scoped marker set can track only
     * one scan at a time: two overlapping refreshes would let the newer one clear markers the older
     * scan still needs and republish a pipeline that a concurrent mutation removed. The guard is
     * also what makes the marker set safe even though {@link #refreshStats()} is public, and it
     * serializes {@link #close()} against the publication of a refresh that is still in flight.
     */
    private final Lock refreshLock = new ReentrantLock();

    /**
     * Fixed striped monitors, one per {@code hash(pipeline) % MUTATION_LOCK_STRIPES}. They keep the
     * mutations of a single pipeline, and the counts they return, in order without holding {@link
     * #statsLock} or a counter-map bin lock across the remote invocation, and they use constant
     * memory. A per-pipeline lock map would grow without bound on a long-lived member and would
     * also race an eviction against a waiter that still holds the evicted monitor; distinct
     * pipelines that share a stripe only over-serialize each other.
     */
    private final Object[] pipelineMutationLocks = createMutationLockStripes();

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

    private static Object[] createMutationLockStripes() {
        Object[] stripes = new Object[MUTATION_LOCK_STRIPES];
        for (int i = 0; i < stripes.length; i++) {
            stripes[i] = new Object();
        }
        return stripes;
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

        // A single-pipeline report is the common case for one pipeline per job; run it inline so
        // it does not borrow a JVM-global common-pool thread for one blocking remote invocation.
        if (byPipeline.size() == 1) {
            Map.Entry<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> entry =
                    byPipeline.entrySet().iterator().next();
            MergeTaskMetricsEntryProcessor processor =
                    new MergeTaskMetricsEntryProcessor(entry.getValue());
            mutatePipeline(
                    entry.getKey(), () -> metricsImap.executeOnKey(entry.getKey(), processor));
            return;
        }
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
        // Serialize against an in-flight refreshStats(): shutdown interrupts the refresh
        // executor before the stores close, but neither refreshLock nor the write lock below
        // responds to interruption, so a refresh that already finished its scan could otherwise
        // run publishScan() after this method cleared the counters and repopulate them on a
        // closed store. Taking refreshLock first keeps the refreshLock -> statsLock order of
        // refreshStats(), so this cannot deadlock; the wait covers the remainder of an
        // in-flight refresh (at most one distributed scan, bounded by the Hazelcast
        // invocation timeouts), not only its final publication.
        refreshLock.lock();
        try {
            statsLock.writeLock().lock();
            try {
                taskCountsByPartitionKey.clear();
                taskSnapshotCount.set(0L);
                activeScanMutatedPipelines = null;
            } finally {
                statsLock.writeLock().unlock();
            }
        } finally {
            refreshLock.unlock();
        }
    }

    @Override
    public void refreshStats() {
        // Single flight: the scan-scoped marker set below tracks exactly one scan, so a second
        // refresh that overlapped the first could clear markers the first scan still needs and
        // republish a pipeline that a concurrent mutation removed.
        refreshLock.lock();
        try {
            // Install the scan-scoped marker set before the scan reads any value: a mutation that
            // acquires the read lock after this point records itself, while a mutation that
            // completed before this point is already visible to the scan.
            Set<PipelineLocation> scanMarkers = ConcurrentHashMap.newKeySet();
            statsLock.writeLock().lock();
            try {
                activeScanMutatedPipelines = scanMarkers;
            } finally {
                statsLock.writeLock().unlock();
            }
            try {
                // Scan outside the write lock so concurrent merge/remove on this member are not
                // blocked for the duration of a distributed value-carrying scan; only the counter
                // swap below is serialized against mutations. A mutation that landed while the
                // scan ran is ordered after the value the scan read, so publishing that pipeline
                // would resurrect a removal that cleared a finished pipeline. Only such pipelines
                // are dropped from the published scan: every other scanned pipeline is still
                // authoritative, and the dropped ones keep the counters their own mutation
                // applied.
                Map<PipelineLocation, Integer> snapshotCounts = scanPipelineCounts();
                statsLock.writeLock().lock();
                try {
                    publishScan(snapshotCounts, scanMarkers);
                } finally {
                    statsLock.writeLock().unlock();
                }
            } finally {
                // Clear the scan-scoped markers even when the scan itself throws: no publication
                // happened, and a leaked set would keep recording every later mutation while no
                // scan ever consumes it.
                statsLock.writeLock().lock();
                try {
                    if (activeScanMutatedPipelines == scanMarkers) {
                        activeScanMutatedPipelines = null;
                    }
                } finally {
                    statsLock.writeLock().unlock();
                }
            }
        } finally {
            refreshLock.unlock();
        }
    }

    private void publishScan(
            Map<PipelineLocation, Integer> snapshotCounts, Set<PipelineLocation> scanMarkers) {
        Map<PipelineLocation, Integer> published = new HashMap<>();
        for (Map.Entry<PipelineLocation, Integer> scanned : snapshotCounts.entrySet()) {
            if (!scanMarkers.contains(scanned.getKey())) {
                published.put(scanned.getKey(), scanned.getValue());
            }
        }
        // A pipeline mutated during the scan that the scan did not see keeps its local counter,
        // which its own mutation maintained.
        for (PipelineLocation mutated : scanMarkers) {
            Integer local = taskCountsByPartitionKey.get(mutated);
            if (local != null) {
                published.put(mutated, local);
            }
        }
        taskCountsByPartitionKey.clear();
        taskCountsByPartitionKey.putAll(published);
        taskSnapshotCount.set(published.values().stream().mapToLong(Integer::longValue).sum());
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
        // Spread the hash bits so the sequential pipeline ids of one job do not crowd the same
        // stripes; the stripe of a pipeline is stable, so its mutations stay ordered.
        int hash = pipeline.hashCode();
        hash ^= hash >>> 16;
        return pipelineMutationLocks[Math.floorMod(hash, MUTATION_LOCK_STRIPES)];
    }

    /**
     * Applies the count a mutation returned and marks the pipeline as mutated for a scan that is
     * currently reading the map. A {@code null} count only invalidates overlapping scans; the
     * counters themselves stay as they are.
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
            // Recorded while the read lock is held, and also when the invocation failed: a failed
            // invocation may still have been applied on the partition owner. A scan that installed
            // its marker set before this point either waited for the write lock in its publish
            // step (and observes this record), or acquires the write lock only after this read
            // lock was released, so the pipeline it read before this mutation finished cannot be
            // published.
            Set<PipelineLocation> scanMarkers = activeScanMutatedPipelines;
            if (scanMarkers != null) {
                scanMarkers.add(pipeline);
            }
        } finally {
            statsLock.readLock().unlock();
        }
    }
}
