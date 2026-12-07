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

package org.apache.seatunnel.engine.server.common.statestore.metrics;

import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.store.TaskMetricsStore;

import java.util.Map;

/**
 * Latest worker metrics keyed by their engine task locations. Each report replaces the snapshots
 * for its tasks. Implementations may partition a report across storage buckets, so readers can see
 * updates for different tasks at different times.
 *
 * <p>The task-specific methods preserve the signatures used by 3.1.0 runtime clients.
 */
public interface MetricsSnapshotStateStore
        extends TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> {

    /**
     * Applies the latest reported metrics for each task in the batch.
     *
     * @param snapshot snapshot batch to apply
     */
    void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshot);

    /**
     * Stores a single task snapshot by delegating to {@link #merge(Map)}.
     *
     * @param taskLocation task location to store
     * @param metricsContext metrics snapshot to store
     */
    @Override
    default void put(TaskLocation taskLocation, SeaTunnelMetricsContext metricsContext) {
        TaskMetricsStore.super.put(taskLocation, metricsContext);
    }

    /**
     * Checks whether a task snapshot exists.
     *
     * @param taskLocation task location to check
     * @return {@code true} if a snapshot exists for the task
     */
    @Override
    default boolean containsKey(TaskLocation taskLocation) {
        return TaskMetricsStore.super.containsKey(taskLocation);
    }

    /**
     * Conditional insertion is intentionally not exposed for metrics snapshots because the current
     * engine model treats them as latest-snapshot overwrites.
     *
     * @param taskLocation task location to store
     * @param metricsContext metrics snapshot to store
     * @return never returns normally
     */
    @Override
    default SeaTunnelMetricsContext putIfAbsent(
            TaskLocation taskLocation, SeaTunnelMetricsContext metricsContext) {
        return TaskMetricsStore.super.putIfAbsent(taskLocation, metricsContext);
    }

    /**
     * Removes all task metrics belonging to a specific pipeline.
     *
     * @param pipelineLocation pipeline location to remove
     */
    void removePipeline(PipelineLocation pipelineLocation);

    /**
     * Checks whether any task snapshot exists for a specific pipeline.
     *
     * @param pipelineLocation pipeline location to check
     * @return {@code true} if any snapshot exists for the pipeline
     */
    boolean containsPipeline(PipelineLocation pipelineLocation);

    /**
     * Returns the number of active backend partition buckets currently holding task snapshots.
     *
     * <p>This value is observability-oriented and may differ from {@link #size()}, which reports
     * logical task snapshot count.
     *
     * @return active backend partition bucket count
     */
    int activePartitionKeyCount();
}
