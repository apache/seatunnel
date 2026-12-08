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

package org.apache.seatunnel.engine.server.common.statestore;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;

import java.util.Objects;
import java.util.function.Supplier;

/** Default immutable implementation of {@link AuxiliaryStateStores}. */
public class DefaultAuxiliaryStateStores implements AuxiliaryStateStores {
    private final MetricsSnapshotStateStore metricsSnapshotStore;
    private final Supplier<CheckpointOverviewStateStore> checkpointOverviewStateStore;
    private final CheckpointOverviewStateStore ownedOverview;

    private final FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore;
    private final FinishedJobStore<JobMetrics> finishedJobMetricsStore;
    private final FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore;

    /** Retains the original 3.1.0 composition of the two auxiliary stores. */
    public DefaultAuxiliaryStateStores(
            MetricsSnapshotStateStore metrics, CheckpointOverviewStateStore overview) {
        this(
                metrics,
                () -> overview,
                Objects.requireNonNull(overview, "overview"),
                null,
                null,
                null);
    }

    public DefaultAuxiliaryStateStores(
            MetricsSnapshotStateStore metricsSnapshotStore,
            Supplier<CheckpointOverviewStateStore> checkpointOverviewStateStore,
            CheckpointOverviewStateStore ownedOverview,
            FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore,
            FinishedJobStore<JobMetrics> finishedJobMetricsStore,
            FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore) {
        this.metricsSnapshotStore =
                Objects.requireNonNull(metricsSnapshotStore, "metricsSnapshotStore");
        this.checkpointOverviewStateStore =
                Objects.requireNonNull(
                        checkpointOverviewStateStore, "checkpointOverviewStateStore");
        this.ownedOverview = ownedOverview;
        this.finishedJobStateStore = finishedJobStateStore;
        this.finishedJobMetricsStore = finishedJobMetricsStore;
        this.finishedJobDAGInfoStore = finishedJobDAGInfoStore;
    }

    @Override
    public FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore() {
        if (finishedJobStateStore == null) {
            throw new UnsupportedOperationException(
                    "finishedJobStateStore is unavailable in this auxiliary store");
        }
        return finishedJobStateStore;
    }

    @Override
    public FinishedJobStore<JobMetrics> finishedJobMetricsStore() {
        if (finishedJobMetricsStore == null) {
            throw new UnsupportedOperationException(
                    "finishedJobMetricsStore is unavailable in this auxiliary store");
        }
        return finishedJobMetricsStore;
    }

    @Override
    public FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore() {
        if (finishedJobDAGInfoStore == null) {
            throw new UnsupportedOperationException(
                    "finishedJobDAGInfoStore is unavailable in this auxiliary store");
        }
        return finishedJobDAGInfoStore;
    }

    @Override
    public MetricsSnapshotStateStore metricsSnapshotStore() {
        return metricsSnapshotStore;
    }

    @Override
    public CheckpointOverviewStateStore checkpointOverviewStateStore() {
        CheckpointOverviewStateStore current = checkpointOverviewStateStore.get();
        if (current == null) {
            throw new IllegalStateException(
                    "Checkpoint monitoring belongs to the active coordinator");
        }
        return current;
    }

    @Override
    public void close() {
        closeIfPossible(ownedOverview);
        closeIfPossible(metricsSnapshotStore);
    }

    private void closeIfPossible(Object store) {
        if (!(store instanceof AutoCloseable)) {
            return;
        }
        try {
            ((AutoCloseable) store).close();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to close auxiliary state store", e);
        }
    }
}
