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

package org.apache.seatunnel.engine.server.common.statestore.metrics.inmemory;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Metrics snapshots held in the coordinator's own memory.
 *
 * <p>The quorum control plane has no Hazelcast map to write to. Task metrics are an observability
 * sample whose last value is not needed after a restart, so keeping the latest snapshot per task in
 * a concurrent map preserves the contract without replicating it: a worker re-reports on the next
 * interval. Backend partition buckets do not exist here, so an empty store reports zero buckets and
 * a non-empty one reports a single bucket.
 */
@Experimental
public class InMemoryMetricsSnapshotStateStore implements MetricsSnapshotStateStore {

    private final ConcurrentHashMap<TaskLocation, SeaTunnelMetricsContext> snapshots =
            new ConcurrentHashMap<>();

    @Override
    public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return;
        }
        snapshots.putAll(snapshot);
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation taskLocation) {
        return snapshots.get(taskLocation);
    }

    @Override
    public void remove(TaskLocation taskLocation) {
        snapshots.remove(taskLocation);
    }

    @Override
    public void removePipeline(PipelineLocation pipelineLocation) {
        snapshots.keySet().removeIf(location -> belongsTo(location, pipelineLocation));
    }

    @Override
    public boolean containsPipeline(PipelineLocation pipelineLocation) {
        return snapshots.keySet().stream()
                .anyMatch(location -> belongsTo(location, pipelineLocation));
    }

    @Override
    public boolean isEmpty() {
        return snapshots.isEmpty();
    }

    @Override
    public int size() {
        return snapshots.size();
    }

    @Override
    public int activePartitionKeyCount() {
        return snapshots.isEmpty() ? 0 : 1;
    }

    private static boolean belongsTo(TaskLocation location, PipelineLocation pipelineLocation) {
        return pipelineLocation != null
                && pipelineLocation.equals(location.getTaskGroupLocation().getPipelineLocation());
    }
}
