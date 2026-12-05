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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobRegistration;
import org.apache.seatunnel.engine.server.common.statestore.AuthoritativeStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;

import java.util.List;
import java.util.Optional;

/**
 * Stores owned by one engine member. The active coordinator and its successor share recovery
 * records. The backend owns all control-state families. The engine supplies the record types for
 * job cleanup, pipeline cleanup, finished jobs and retained execution graphs at bootstrap.
 *
 * @param <J> deferred job cleanup record
 * @param <P> deferred pipeline cleanup record
 * @param <S> retained terminal job state
 * @param <D> retained execution graph
 */
public interface EngineStateStores<J, P, S, D> extends AutoCloseable {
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
    AuthoritativeStateStores<J, P> authoritative();

    /** Returns job history and monitoring views provided by this backend. */
    Auxiliary<S, D> auxiliary();

    /** Opens the shared checkpoint recovery state for this pipeline. */
    CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId);

    /**
     * Monitoring and history stores accessed independently of the state used to recover active
     * jobs.
     */
    interface Auxiliary<S, D> {
        /** Returns the latest task metrics received from workers. */
        MetricsSnapshotStateStore metricsSnapshotStore();

        /** Returns recorded checkpoint counts, history and in-progress observations. */
        CheckpointOverviewStateStore checkpointOverviewStateStore();

        /** Returns the store for terminal job status and execution details. */
        FinishedJobStateStore<S, JobStatus> finishedJobStateStore();

        /** Returns metric snapshots retained after a job finishes. */
        FinishedJobStore<JobMetrics> finishedJobMetricsStore();

        /** Returns graph descriptions retained for finished jobs. */
        FinishedJobStore<D> finishedJobDAGInfoStore();
    }

    /** Returns the auxiliary store of the latest reported metrics per task. */
    default MetricsSnapshotStateStore metricsSnapshotStore() {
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
    default FinishedJobStateStore<S, JobStatus> finishedJobStateStore() {
        return auxiliary().finishedJobStateStore();
    }

    /** Final metrics retained for querying jobs after their coordinators have stopped. */
    default FinishedJobStore<JobMetrics> finishedJobMetricsStore() {
        return auxiliary().finishedJobMetricsStore();
    }

    /** Finished execution graphs whose expiration initiates worker-side cleanup. */
    default FinishedJobStore<D> finishedJobDAGInfoStore() {
        return auxiliary().finishedJobDAGInfoStore();
    }

    /**
     * Job cleanup records carried across coordinator failover until their state has been removed.
     */
    default CleanupStateStore<Long, J> jobCleanupStateStore() {
        return authoritative().jobCleanupStateStore();
    }

    /** Pipeline cleanup records that serialize delayed cleanup against a new pipeline execution. */
    default CleanupStateStore<PipelineLocation, P> pipelineCleanupStateStore() {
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
    default SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            slotProfileStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide slotProfileStateStore");
    }

    /** Cluster-wide reference counts that protect connector artifacts while jobs still use them. */
    default ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCountStore() {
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
