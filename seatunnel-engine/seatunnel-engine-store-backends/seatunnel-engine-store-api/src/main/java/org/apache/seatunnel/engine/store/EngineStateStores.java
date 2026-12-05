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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import java.util.List;
import java.util.Optional;

/**
 * Stores owned by one engine member. The active coordinator and its successor share recovery
 * records. Monitoring stores may have a different provider and lifetime.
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

    /** Returns state that a successor coordinator needs to continue processing and recovery. */
    AuthoritativeStateStores<?, ?> authoritative();

    /** Returns job history and monitoring views provided by this backend. */
    Auxiliary auxiliary();

    /** Opens the shared checkpoint recovery state for this pipeline. */
    CheckpointControlStore<?, TaskGroupLocation> checkpointControlStore(long jobId, int pipelineId);

    /**
     * Monitoring and history stores accessed independently of the state used to recover active
     * jobs.
     */
    interface Auxiliary {
        /** Returns the latest task metrics received from workers. */
        TaskMetricsStore<?, ?> metricsSnapshotStore();

        /** Returns recorded checkpoint counts, history and in-progress observations. */
        CheckpointOverviewStateStore checkpointOverviewStateStore();

        /** Returns the store for terminal job status and execution details. */
        FinishedJobStateStore<?, ?> finishedJobStateStore();

        /** Returns metric snapshots retained after a job finishes. */
        FinishedJobStore<?> finishedJobMetricsStore();

        /** Returns graph descriptions retained for finished jobs. */
        FinishedJobStore<?> finishedJobDAGInfoStore();
    }

    /** Returns the auxiliary store of the latest reported metrics per task. */
    default TaskMetricsStore<?, ?> metricsSnapshotStore() {
        return auxiliary().metricsSnapshotStore();
    }

    /** Returns the monitoring summaries and history for checkpoints. */
    default CheckpointOverviewStateStore checkpointOverviewStateStore() {
        return auxiliary().checkpointOverviewStateStore();
    }

    /** Returns the authoritative counter store used to allocate checkpoint IDs. */
    default CounterStateStore<String> checkpointCounterStore() {
        return authoritative().checkpointCounterStore();
    }

    /** Returns the authoritative counters shared by job error handlers. */
    default CounterStateStore<String> errorHandlerCounterStore() {
        return authoritative().errorHandlerCounterStore();
    }

    /** Terminal job states that remain available until the configured history retention expires. */
    default FinishedJobStateStore<?, ?> finishedJobStateStore() {
        return auxiliary().finishedJobStateStore();
    }

    /** Final metrics retained for querying jobs after their coordinators have stopped. */
    default FinishedJobStore<?> finishedJobMetricsStore() {
        return auxiliary().finishedJobMetricsStore();
    }

    /** Finished execution graphs whose expiration initiates worker-side cleanup. */
    default FinishedJobStore<?> finishedJobDAGInfoStore() {
        return auxiliary().finishedJobDAGInfoStore();
    }

    /**
     * Job cleanup records carried across coordinator failover until their state has been removed.
     */
    default CleanupStateStore<Long, ?> jobCleanupStateStore() {
        return authoritative().jobCleanupStateStore();
    }

    /** Pipeline cleanup records that serialize delayed cleanup against a new pipeline execution. */
    default CleanupStateStore<PipelineLocation, ?> pipelineCleanupStateStore() {
        return authoritative().pipelineCleanupStateStore();
    }

    /** Runtime statuses restored by a new coordinator for jobs, pipelines, and task groups. */
    default JobStateStore jobStateStore() {
        throw new UnsupportedOperationException("This backend does not provide jobStateStore");
    }

    /** State transition times indexed by status ordinal for the corresponding runtime entity. */
    default StateTimestampStateStore stateTimestampStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide stateTimestampStateStore");
    }

    /** Submitted definitions and initialization times used to reconstruct active jobs. */
    default JobInfoStateStore<JobRegistration> jobInfoStateStore() {
        throw new UnsupportedOperationException("This backend does not provide jobInfoStateStore");
    }

    /**
     * Slot assignments persisted per pipeline so a subsequent coordinator can release or reuse
     * them.
     */
    default SlotProfileStateStore<PipelineLocation, TaskGroupLocation, ?> slotProfileStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide slotProfileStateStore");
    }

    /** Cluster-wide reference counts that protect connector artifacts while jobs still use them. */
    default ConnectorJarRefCountStore<?> connectorJarRefCountStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide connectorJarRefCountStore");
    }

    /**
     * Releases resources acquired by this store bundle. Shared member services retain their own
     * lifecycle.
     */
    @Override
    void close();
}
