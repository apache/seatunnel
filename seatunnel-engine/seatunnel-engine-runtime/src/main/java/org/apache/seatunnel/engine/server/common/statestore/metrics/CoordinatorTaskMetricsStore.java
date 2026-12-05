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
import org.apache.seatunnel.engine.store.LocalStoreStatistics;
import org.apache.seatunnel.engine.store.TaskMetricsStore;

import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Routes worker reads to the active coordinator. Writes and pipeline cleanup run on its owner. */
public final class CoordinatorTaskMetricsStore implements MetricsSnapshotStateStore {
    private final Supplier<TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext>> current;
    private final Function<TaskLocation, SeaTunnelMetricsContext> remoteRead;

    public CoordinatorTaskMetricsStore(
            Supplier<TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext>> current,
            Function<TaskLocation, SeaTunnelMetricsContext> remoteRead) {
        this.current = current;
        this.remoteRead = remoteRead;
    }

    private TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> owner() {
        TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> store = current.get();
        if (store == null) {
            throw new IllegalStateException(
                    "This member does not own the coordinator's task metrics");
        }
        return store;
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation task) {
        TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> store = current.get();
        return store == null ? remoteRead.apply(task) : store.get(task);
    }

    @Override
    public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshots) {
        owner().merge(snapshots);
    }

    @Override
    public void remove(TaskLocation task) {
        owner().remove(task);
    }

    @Override
    public boolean containsPipeline(PipelineLocation pipeline) {
        return owner().containsPipeline(pipeline);
    }

    @Override
    public void removePipeline(PipelineLocation pipeline) {
        owner().removePipeline(pipeline);
    }

    @Override
    public int size() {
        return owner().size();
    }

    @Override
    public int activePartitionKeyCount() {
        return owner().activePartitionKeyCount();
    }

    @Override
    public Optional<LocalStoreStatistics> localStatistics() {
        TaskMetricsStore<TaskLocation, SeaTunnelMetricsContext> store = current.get();
        return store == null ? Optional.empty() : store.localStatistics();
    }
}
