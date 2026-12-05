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

import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.core.job.RefCount;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;

import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.LocalStoreStatistics;

import java.util.List;
import java.util.Optional;

/**
 * Top-level bundle of state stores used directly by the engine.
 *
 * <p>The member owns these stores. Callers use the typed accessors for engine state and the
 * diagnostics methods to sample local resource usage.
 */
public interface EngineStateStores extends AutoCloseable {
    /** Name of the backend providing distributed runtime state, used as the metric label. */
    default String backendIdentifier() {
        return "unknown";
    }

    /**
     * Returns the store names this member exposes to the physical state-store metrics collector.
     *
     * <p>Each name is a stable metric label that can be passed to {@link #localStatistics}.
     * Implementations without local measurements return an empty list.
     */
    default List<String> localStatisticsNames() {
        return List.of();
    }

    /** Returns measurements for the named local store, or an empty result if unavailable. */
    default Optional<LocalStoreStatistics> localStatistics(String storeName) {
        return Optional.empty();
    }

    /**
     * Returns the bundle of control state that must be treated as authoritative during leader
     * handoff.
     *
     * @return authoritative state stores
     */
    AuthoritativeStateStores authoritative();

    /** Opens the authoritative recovery state for a single pipeline's checkpoint coordinator. */
    CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId);

    /**
     * Returns the bundle of auxiliary state used mainly for observability, recent history, or
     * cleanup.
     *
     * @return auxiliary state stores
     */
    AuxiliaryStateStores auxiliary();

    /**
     * Returns the store for runtime task metrics snapshots.
     *
     * @return metrics snapshot store
     */
    default MetricsSnapshotStateStore metricsSnapshotStore() {
        return auxiliary().metricsSnapshotStore();
    }

    /**
     * Returns the checkpoint ID counter store.
     *
     * <p>The current key format is a string composed from {@code jobId + pipelineId}.
     *
     * @return checkpoint counter store
     */
    default CounterStateStore<String> checkpointCounterStore() {
        return authoritative().checkpointCounterStore();
    }

    /**
     * Returns the store for row-level error handler counters.
     *
     * @return error handler counter store
     */
    default CounterStateStore<String> errorHandlerCounterStore() {
        return authoritative().errorHandlerCounterStore();
    }

    /**
     * Returns the store for checkpoint overviews.
     *
     * @return checkpoint overview state store
     */
    default CheckpointOverviewStateStore checkpointOverviewStateStore() {
        return auxiliary().checkpointOverviewStateStore();
    }

    /** Terminal job states that remain available until the configured history retention expires. */
    default FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore() {
        return auxiliary().finishedJobStateStore();
    }

    /** Final metrics retained for querying jobs after their coordinators have stopped. */
    default FinishedJobStore<JobMetrics> finishedJobMetricsStore() {
        return auxiliary().finishedJobMetricsStore();
    }

    /** Finished execution graphs whose expiration initiates worker-side cleanup. */
    default FinishedJobStore<JobDAGInfo> finishedJobDAGInfoStore() {
        return auxiliary().finishedJobDAGInfoStore();
    }

    /** Job cleanup records carried across coordinator failover until their state has been removed. */
    default CleanupStateStore<Long, JobCleanupRecord> jobCleanupStateStore() {
        return authoritative().jobCleanupStateStore();
    }

    /** Pipeline cleanup records that serialize delayed cleanup against a new pipeline execution. */
    default CleanupStateStore<PipelineLocation, PipelineCleanupRecord> pipelineCleanupStateStore() {
        return authoritative().pipelineCleanupStateStore();
    }

    /** Runtime statuses restored by a new coordinator for jobs, pipelines, and task groups. */
    default JobStateStore jobStateStore() {
        throw new UnsupportedOperationException("This backend does not provide jobStateStore");
    }

    /** State transition times indexed by status ordinal for the corresponding runtime entity. */
    default StateTimestampStateStore stateTimestampStateStore() {
        throw new UnsupportedOperationException("This backend does not provide stateTimestampStateStore");
    }

    /** Submitted definitions and initialization times used to reconstruct active jobs. */
    default JobInfoStateStore<JobRegistration> jobInfoStateStore() {
        throw new UnsupportedOperationException("This backend does not provide jobInfoStateStore");
    }

    /** Slot assignments persisted per pipeline so a subsequent coordinator can release or reuse them. */
    default SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation> slotProfileStateStore() {
        throw new UnsupportedOperationException("This backend does not provide slotProfileStateStore");
    }

    /** Cluster-wide reference counts that protect connector artifacts while jobs still use them. */
    default ConnectorJarRefCountStore<ConnectorJarIdentifier, RefCount> connectorJarRefCountStore() {
        throw new UnsupportedOperationException("This backend does not provide connectorJarRefCountStore");
    }


    /**
     * Releases resources owned by the stores.
     *
     * <p>Hazelcast implementations are usually no-op, while RocksDB implementations use this to
     * close the underlying database resources.
     */
    @Override
    void close();
}
