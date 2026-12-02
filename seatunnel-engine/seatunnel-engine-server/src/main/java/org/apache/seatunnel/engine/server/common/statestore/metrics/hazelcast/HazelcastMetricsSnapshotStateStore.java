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

/** Implementation backed by a partitioned Hazelcast metrics {@link IMap}. */
public class HazelcastMetricsSnapshotStateStore
        implements MetricsSnapshotStateStore, AutoCloseable {

    private final IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap;
    private final AtomicLong taskSnapshotCount = new AtomicLong();
    private final ReadWriteLock statsLock = new ReentrantReadWriteLock();
    private final ConcurrentMap<PipelineLocation, Integer> taskCountsByPartitionKey =
            new ConcurrentHashMap<>();

    public HazelcastMetricsSnapshotStateStore(
            IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap) {
        this.metricsImap = metricsImap;
        refreshStats();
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
        } finally {
            statsLock.writeLock().unlock();
        }
    }

    @Override
    public void refreshStats() {
        statsLock.writeLock().lock();
        try {
            Map<PipelineLocation, Integer> snapshotCounts = new HashMap<>();
            // The map may still contain entries with legacy numeric keys.
            BiConsumer<Object, Map<TaskLocation, SeaTunnelMetricsContext>> recordCount =
                    (key, metrics) -> {
                        if (key instanceof PipelineLocation
                                && metrics != null
                                && !metrics.isEmpty()) {
                            snapshotCounts.put((PipelineLocation) key, metrics.size());
                        }
                    };
            metricsImap.forEach(recordCount);
            taskCountsByPartitionKey.clear();
            taskCountsByPartitionKey.putAll(snapshotCounts);
            taskSnapshotCount.set(
                    snapshotCounts.values().stream().mapToLong(Integer::longValue).sum());
        } finally {
            statsLock.writeLock().unlock();
        }
    }

    /** Keeps a pipeline mutation and its returned count in the same order on the coordinator. */
    private void mutatePipeline(PipelineLocation pipeline, Supplier<Integer> mutation) {
        statsLock.readLock().lock();
        try {
            taskCountsByPartitionKey.compute(
                    pipeline,
                    (key, previous) -> {
                        Integer count = mutation.get();
                        if (count == null) {
                            return previous;
                        }
                        taskSnapshotCount.addAndGet(count - (previous == null ? 0 : previous));
                        return count == 0 ? null : count;
                    });
        } finally {
            statsLock.readLock().unlock();
        }
    }
}
