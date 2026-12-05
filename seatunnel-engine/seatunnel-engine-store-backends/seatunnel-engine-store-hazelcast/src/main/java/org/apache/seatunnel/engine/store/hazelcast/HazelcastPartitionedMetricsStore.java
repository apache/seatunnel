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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.common.utils.HashUtils;
import org.apache.seatunnel.engine.common.exception.EngineOperationException;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryRemovedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Stores the latest per-task metrics in the engine's 3.1.0 hash buckets. Writers from different
 * workers merge into the same bucket using a bounded optimistic update. Closing the store releases
 * its local size-tracking listener. It leaves shared snapshots available to the next coordinator.
 *
 * @param <T> task location used by workers as the snapshot key
 * @param <P> pipeline identifier selected from a task location
 * @param <V> snapshot published by the worker
 */
public class HazelcastPartitionedMetricsStore<T, P, V> implements AutoCloseable {

    // Metrics contention must not keep task completion or pipeline cleanup retrying indefinitely.
    private static final int MAX_UPDATE_ATTEMPTS = 10;

    private final IMap<Long, Map<T, V>> metricsImap;
    private final int partitionCount;
    private final Function<T, P> pipelineOf;
    private final AtomicLong activePartitionKeyCount = new AtomicLong();
    private final AtomicLong taskSnapshotCount = new AtomicLong();
    private final Object metricsStatsLock = new Object();
    private final Set<Long> dirtyPartitionKeys = ConcurrentHashMap.newKeySet();
    private final Map<Long, RunningJobMetricsStats> statsByPartitionKey = new HashMap<>();
    private final AtomicBoolean statsInitializing = new AtomicBoolean(false);
    private volatile UUID metricsListenerId;

    /** Binds the engine's 3.1.0 snapshot partition map to the worker task key. */
    protected HazelcastPartitionedMetricsStore(
            HazelcastInstance member, int partitionCount, Function<T, P> pipelineOf) {
        this(member.getMap(EngineStateStoreNames.RUNNING_JOB_METRICS), partitionCount, pipelineOf);
    }

    public HazelcastPartitionedMetricsStore(
            IMap<Long, Map<T, V>> metricsImap, int partitionCount, Function<T, P> pipelineOf) {
        this.pipelineOf = pipelineOf;
        this.metricsImap = metricsImap;
        this.partitionCount = partitionCount;
        initStats();
    }

    public void merge(Map<T, V> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return;
        }

        Map<Long, Map<T, V>> partitioned = new HashMap<>();
        snapshot.forEach(
                (key, value) -> {
                    long partition = partition(key);
                    partitioned.computeIfAbsent(partition, k -> new HashMap<>()).put(key, value);
                });

        partitioned
                .entrySet()
                .parallelStream()
                .forEach(
                        entry -> {
                            updatePartition(
                                    entry.getKey(),
                                    current -> {
                                        if (current == null) current = new HashMap<>();
                                        current.putAll(entry.getValue());
                                        return current;
                                    });
                        });
    }

    public V get(T taskLocation) {
        Map<T, V> partitionMap = metricsImap.get(partition(taskLocation));
        if (partitionMap == null) {
            return null;
        }
        return partitionMap.get(taskLocation);
    }

    public void remove(final T taskLocation) {
        updatePartition(
                partition(taskLocation),
                current -> {
                    if (current == null) {
                        return null;
                    }
                    Map<T, V> updated = new HashMap<>(current);
                    updated.remove(taskLocation);
                    return updated.isEmpty() ? null : updated;
                });
    }

    public void removePipeline(final P pipelineLocation) {
        for (long partition = 0; partition < partitionCount; partition++) {
            updatePartition(
                    partition,
                    current -> {
                        if (current == null || current.isEmpty()) {
                            return current;
                        }
                        Map<T, V> updated = new HashMap<>(current);
                        updated.entrySet()
                                .removeIf(
                                        entry ->
                                                pipelineLocation.equals(
                                                        pipelineOf.apply(entry.getKey())));
                        return updated.isEmpty() ? null : updated;
                    });
        }
    }

    public boolean containsPipeline(P pipelineLocation) {
        for (Map<T, V> partitionMap : metricsImap.values()) {
            boolean found =
                    partitionMap.keySet().stream()
                            .anyMatch(
                                    taskLocation ->
                                            pipelineLocation.equals(
                                                    pipelineOf.apply(taskLocation)));
            if (found) {
                return true;
            }
        }
        return false;
    }

    public int size() {
        return Math.toIntExact(taskSnapshotCount.get());
    }

    public boolean isEmpty() {
        return taskSnapshotCount.get() == 0L;
    }

    public int activePartitionKeyCount() {
        return Math.toIntExact(activePartitionKeyCount.get());
    }

    /**
     * Bounds Hazelcast 5.1's local compute retry loop so contention cannot indefinitely hold up a
     * final worker metrics report or pending pipeline cleanup. Each retry invokes this lambda again
     * with the latest bucket; exhaustion propagates to the existing report or cleanup failure path.
     *
     * <p>Keep the non-serializable lambda local: no new execution class needs to exist on an older
     * partition owner. Delegating the compare-and-set to Hazelcast also preserves its original
     * serialized expected value instead of reserializing a deserialized metrics map. Individual
     * Hazelcast invocations still use their configured timeouts.
     */
    private void updatePartition(long partition, UnaryOperator<Map<T, V>> mutation) {
        AtomicInteger attempts = new AtomicInteger();
        metricsImap.compute(
                partition,
                (ignored, current) -> {
                    if (Thread.currentThread().isInterrupted()) {
                        throw updateFailure(
                                "Interrupted while updating metrics partition " + partition);
                    }
                    if (attempts.getAndIncrement() >= MAX_UPDATE_ATTEMPTS) {
                        throw updateFailure(
                                "Failed to update metrics partition "
                                        + partition
                                        + " after "
                                        + MAX_UPDATE_ATTEMPTS
                                        + " concurrent modifications");
                    }
                    return mutation.apply(current);
                });
    }

    /** Allows the released adapter to preserve the exception type observed by older callers. */
    protected RuntimeException updateFailure(String message) {
        return new EngineOperationException(message);
    }

    private long partition(T taskLocation) {
        return HashUtils.bucketIndex(taskLocation.hashCode(), partitionCount);
    }

    @Override
    public void close() {
        removeMetricsListener();
    }

    private void initStats() {
        removeMetricsListener();
        metricsListenerId = metricsImap.addEntryListener(new MetricsEntryListener(), true);
        statsInitializing.set(true);
        dirtyPartitionKeys.clear();

        Map<Long, RunningJobMetricsStats> snapshotStats = new HashMap<>();
        metricsImap.forEach(
                (partitionKey, metrics) ->
                        snapshotStats.put(partitionKey, toRunningJobMetricsStats(metrics)));

        Set<Long> dirtyKeysDuringSnapshot = new HashSet<>(dirtyPartitionKeys);
        for (Long partitionKey : dirtyKeysDuringSnapshot) {
            snapshotStats.put(
                    partitionKey, toRunningJobMetricsStats(metricsImap.get(partitionKey)));
        }

        synchronized (metricsStatsLock) {
            statsByPartitionKey.clear();
            activePartitionKeyCount.set(0L);
            taskSnapshotCount.set(0L);
            snapshotStats.forEach(this::replaceRunningJobMetricsStatsLocked);
            statsInitializing.set(false);

            Set<Long> postSnapshotDirtyKeys = new HashSet<>(dirtyPartitionKeys);
            dirtyPartitionKeys.clear();
            for (Long partitionKey : postSnapshotDirtyKeys) {
                replaceRunningJobMetricsStatsLocked(
                        partitionKey, toRunningJobMetricsStats(metricsImap.get(partitionKey)));
            }
        }
    }

    private RunningJobMetricsStats toRunningJobMetricsStats(Map<T, V> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return RunningJobMetricsStats.EMPTY;
        }
        return new RunningJobMetricsStats(1L, metrics.size());
    }

    private void replaceRunningJobMetricsStatsLocked(
            Long partitionKey, RunningJobMetricsStats stats) {
        RunningJobMetricsStats currentStats = statsByPartitionKey.get(partitionKey);
        if (currentStats != null) {
            activePartitionKeyCount.addAndGet(-currentStats.partitionKeyCount);
            taskSnapshotCount.addAndGet(-currentStats.taskSnapshotCount);
        }

        if (stats.isEmpty()) {
            statsByPartitionKey.remove(partitionKey);
            return;
        }

        statsByPartitionKey.put(partitionKey, stats);
        activePartitionKeyCount.addAndGet(stats.partitionKeyCount);
        taskSnapshotCount.addAndGet(stats.taskSnapshotCount);
    }

    private void replaceRunningJobMetricsStats(Long partitionKey, Map<T, V> metrics) {
        if (statsInitializing.get()) {
            dirtyPartitionKeys.add(partitionKey);
            return;
        }
        synchronized (metricsStatsLock) {
            if (statsInitializing.get()) {
                dirtyPartitionKeys.add(partitionKey);
                return;
            }
            replaceRunningJobMetricsStatsLocked(partitionKey, toRunningJobMetricsStats(metrics));
        }
    }

    private void removeMetricsListener() {
        if (metricsListenerId != null) {
            metricsImap.removeEntryListener(metricsListenerId);
            metricsListenerId = null;
        }
        statsInitializing.set(false);
        dirtyPartitionKeys.clear();
        synchronized (metricsStatsLock) {
            statsByPartitionKey.clear();
        }
        activePartitionKeyCount.set(0L);
        taskSnapshotCount.set(0L);
    }

    private final class MetricsEntryListener
            implements EntryAddedListener<Long, Map<T, V>>,
                    EntryUpdatedListener<Long, Map<T, V>>,
                    EntryRemovedListener<Long, Map<T, V>> {

        @Override
        public void entryAdded(EntryEvent<Long, Map<T, V>> event) {
            replaceRunningJobMetricsStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryUpdated(EntryEvent<Long, Map<T, V>> event) {
            replaceRunningJobMetricsStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryRemoved(EntryEvent<Long, Map<T, V>> event) {
            replaceRunningJobMetricsStats(event.getKey(), null);
        }
    }

    private static final class RunningJobMetricsStats {
        private static final RunningJobMetricsStats EMPTY = new RunningJobMetricsStats(0L, 0L);

        private final long partitionKeyCount;
        private final long taskSnapshotCount;

        private RunningJobMetricsStats(long partitionKeyCount, long taskSnapshotCount) {
            this.partitionKeyCount = partitionKeyCount;
            this.taskSnapshotCount = taskSnapshotCount;
        }

        private boolean isEmpty() {
            return partitionKeyCount == 0L && taskSnapshotCount == 0L;
        }
    }
}
