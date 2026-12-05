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

package org.apache.seatunnel.engine.store.rocksdb;

import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import java.util.Map;
import java.util.function.Consumer;
import java.util.function.ToIntFunction;

/** Independent, durable observations in a complete member store. */
final class RocksDbObservations {
    private RocksDbObservations() {}

    static final class Overviews extends RocksDbRows<Long, CheckpointOverview>
            implements CheckpointOverviewStateStore {
        Overviews(RocksDbControlDatabase db) {
            super(db, RocksDbFamily.CHECKPOINT_OVERVIEWS, Long.class, CheckpointOverview.class);
        }

        @Override
        public void updateOverview(
                long jobId, int pipelineId, Consumer<PipelineCheckpointOverview> updater) {
            compute(
                    jobId,
                    (ignored, previous) -> {
                        CheckpointOverview overview =
                                previous == null ? new CheckpointOverview(jobId) : previous;
                        updater.accept(overview.getOrCreatePipeline(pipelineId));
                        overview.setUpdatedAt(System.currentTimeMillis());
                        return overview;
                    });
        }

        @Override
        public long getOverviewJobCount() {
            return size();
        }

        @Override
        public long getInProgressCheckpointCount() {
            return count(pipeline -> pipeline.getInProgress().size());
        }

        @Override
        public long getRetainedHistoryCount() {
            return count(pipeline -> pipeline.getHistory().size());
        }

        private long count(ToIntFunction<PipelineCheckpointOverview> counter) {
            long[] total = {0};
            database.scan(
                    new byte[] {family},
                    (key, bytes) ->
                            readValue(bytes)
                                    .getPipelines()
                                    .values()
                                    .forEach(pipeline -> total[0] += counter.applyAsInt(pipeline)));
            return total[0];
        }
    }

    /**
     * One key per task. Ordered job/pipeline prefixes bound bulk deletion to the requested
     * pipeline.
     */
    static final class Metrics implements MetricsSnapshotStateStore {
        private static final byte FAMILY = RocksDbFamily.TASK_METRICS.prefix;
        private final RocksDbControlDatabase database;

        Metrics(RocksDbControlDatabase database) {
            this.database = database;
        }

        private byte[] row(TaskLocation task) {
            return RocksDbTaskMetricsStore.key(
                    FAMILY, task.getTaskGroupLocation(), task.getTaskID());
        }

        private byte[] prefix(PipelineLocation location) {
            return RocksDbTaskMetricsStore.prefix(FAMILY, location);
        }

        @Override
        public boolean containsKey(TaskLocation task) {
            return database.contains(row(task));
        }

        @Override
        public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshots) {
            if (snapshots != null) {
                snapshots.forEach(
                        (task, context) ->
                                database.put(row(task), SerializationUtils.serialize(context)));
            }
        }

        @Override
        public SeaTunnelMetricsContext get(TaskLocation task) {
            byte[] data = database.get(row(task));
            return data == null ? null : SerializationUtils.deserialize(data);
        }

        @Override
        public void remove(TaskLocation task) {
            database.delete(row(task));
        }

        @Override
        public void removePipeline(PipelineLocation location) {
            database.scanKeys(
                    prefix(location),
                    key -> {
                        database.delete(key);
                        return true;
                    });
        }

        @Override
        public boolean containsPipeline(PipelineLocation location) {
            return hasRows(prefix(location));
        }

        private boolean hasRows(byte[] prefix) {
            boolean[] found = {false};
            database.scanKeys(
                    prefix,
                    key -> {
                        found[0] = true;
                        return false;
                    });
            return found[0];
        }

        @Override
        public int activePartitionKeyCount() {
            return hasRows(new byte[] {FAMILY}) ? 1 : 0;
        }

        @Override
        public int size() {
            int[] count = {0};
            database.scanKeys(
                    new byte[] {FAMILY},
                    key -> {
                        count[0]++;
                        return true;
                    });
            return count[0];
        }
    }
}
