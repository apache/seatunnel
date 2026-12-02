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

import com.hazelcast.core.EntryEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryRemovedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;

/** Implementation backed by a partitioned Hazelcast metrics {@link IMap}. */
public class HazelcastMetricsSnapshotStateStore
        implements MetricsSnapshotStateStore, AutoCloseable {

    private final IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap;
    private final AtomicLong activePartitionKeyCount = new AtomicLong();
    private final AtomicLong taskSnapshotCount = new AtomicLong();
    private final Object metricsStatsLock = new Object();
    // Count existing runtime entries even if they still have the legacy numeric key.
    private final Map<Object, Integer> updatesDuringInitialization = new HashMap<>();
    private final Map<Object, Integer> taskCountsByPartitionKey = new HashMap<>();
    private boolean statsInitializing = true;
    private volatile UUID metricsListenerId;

    public HazelcastMetricsSnapshotStateStore(
            IMap<PipelineLocation, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap) {
        this.metricsImap = metricsImap;
        initStats();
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
                        entry ->
                                metricsImap.executeOnKey(
                                        entry.getKey(),
                                        new MergeTaskMetricsEntryProcessor(entry.getValue())));
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation taskLocation) {
        return metricsImap.executeOnKey(
                pipelineOf(taskLocation), new GetTaskMetricsEntryProcessor(taskLocation));
    }

    @Override
    public void remove(TaskLocation taskLocation) {
        checkMutationInterrupted();
        metricsImap.executeOnKey(
                pipelineOf(taskLocation), new RemoveTaskMetricsEntryProcessor(taskLocation));
    }

    @Override
    public void removePipeline(PipelineLocation pipelineLocation) {
        checkMutationInterrupted();
        metricsImap.delete(pipelineLocation);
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
        return Math.toIntExact(activePartitionKeyCount.get());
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
        UUID listenerId = metricsListenerId;
        if (listenerId != null) {
            metricsListenerId = null;
            metricsImap.removeEntryListener(listenerId);
        }
        synchronized (metricsStatsLock) {
            taskCountsByPartitionKey.clear();
            activePartitionKeyCount.set(0L);
            taskSnapshotCount.set(0L);
        }
    }

    private void initStats() {
        metricsListenerId = metricsImap.addEntryListener(new MetricsEntryListener(), true);

        Map<Object, Integer> snapshotCounts = new HashMap<>();
        BiConsumer<Object, Map<TaskLocation, SeaTunnelMetricsContext>> recordCount =
                (key, metrics) -> {
                    if (metrics != null && !metrics.isEmpty()) {
                        snapshotCounts.put(key, metrics.size());
                    }
                };
        metricsImap.forEach(recordCount);

        synchronized (metricsStatsLock) {
            snapshotCounts.forEach(this::replaceTaskCountLocked);
            // Hazelcast delivers events for each key in order.
            updatesDuringInitialization.forEach(this::replaceTaskCountLocked);
            updatesDuringInitialization.clear();
            statsInitializing = false;
        }
    }

    private void replaceTaskCountLocked(Object key, Integer count) {
        Integer previous =
                count == null
                        ? taskCountsByPartitionKey.remove(key)
                        : taskCountsByPartitionKey.put(key, count);
        taskSnapshotCount.addAndGet(
                (count == null ? 0L : count) - (previous == null ? 0L : previous));
        activePartitionKeyCount.set(taskCountsByPartitionKey.size());
    }

    private void updateStats(Object key, Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        synchronized (metricsStatsLock) {
            Integer count = metrics == null || metrics.isEmpty() ? null : metrics.size();
            if (statsInitializing) {
                updatesDuringInitialization.put(key, count);
            } else if (metricsListenerId != null) {
                replaceTaskCountLocked(key, count);
            }
        }
    }

    private final class MetricsEntryListener
            implements EntryAddedListener<Object, Map<TaskLocation, SeaTunnelMetricsContext>>,
                    EntryUpdatedListener<Object, Map<TaskLocation, SeaTunnelMetricsContext>>,
                    EntryRemovedListener<Object, Map<TaskLocation, SeaTunnelMetricsContext>> {

        @Override
        public void entryAdded(
                EntryEvent<Object, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            updateStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryUpdated(
                EntryEvent<Object, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            updateStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryRemoved(
                EntryEvent<Object, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            updateStats(event.getKey(), null);
        }
    }
}
