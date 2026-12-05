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
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobGraphInfo;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistory.JobState;
import org.apache.seatunnel.engine.server.master.cleanup.PendingJobCleanup;
import org.apache.seatunnel.engine.server.master.cleanup.PendingPipelineCleanup;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotAllocation;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;

/**
 * Member specialization of the storage API. These types preserve the descriptors and task snapshot
 * accessors used by 3.1.0 callers.
 */
public interface EngineStateStores
        extends org.apache.seatunnel.engine.store.EngineStateStores<
                PendingJobCleanup, PendingPipelineCleanup, JobState, JobGraphInfo> {
    /**
     * Returns the cluster state needed to schedule jobs and resume interrupted coordinator work.
     */
    @Override
    AuthoritativeStateStores<PendingJobCleanup, PendingPipelineCleanup> authoritative();

    /** Returns the monitoring and history stores available to this member. */
    @Override
    AuxiliaryStateStores auxiliary();

    /**
     * Returns the control records scoped to the specified job and pipeline. Checkpoint data itself
     * is written to the configured checkpoint storage.
     */
    @Override
    CheckpointControlStore<TaskLocation, TaskGroupLocation> checkpointControlStore(
            long jobId, int pipelineId);

    /** Returns the task metric store selected for this member's reporting path. */
    @Override
    default MetricsSnapshotStateStore metricsSnapshotStore() {
        return auxiliary().metricsSnapshotStore();
    }

    /** Terminal job states that remain available until the configured history retention expires. */
    @Override
    default FinishedJobStateStore<JobState, JobStatus> finishedJobStateStore() {
        return auxiliary().finishedJobStateStore();
    }

    /** Final metrics retained for querying jobs after their coordinators have stopped. */
    @Override
    default FinishedJobStore<JobMetrics> finishedJobMetricsStore() {
        return auxiliary().finishedJobMetricsStore();
    }

    /** Finished execution graphs whose expiration initiates worker-side cleanup. */
    @Override
    default FinishedJobStore<JobGraphInfo> finishedJobDAGInfoStore() {
        return auxiliary().finishedJobDAGInfoStore();
    }

    /**
     * Job cleanup records carried across coordinator failover until their state has been removed.
     */
    @Override
    default CleanupStateStore<Long, PendingJobCleanup> jobCleanupStateStore() {
        return authoritative().jobCleanupStateStore();
    }

    /** Pipeline cleanup records that serialize delayed cleanup against a new pipeline execution. */
    @Override
    default CleanupStateStore<PipelineLocation, PendingPipelineCleanup>
            pipelineCleanupStateStore() {
        return authoritative().pipelineCleanupStateStore();
    }

    /**
     * Slot assignments persisted per pipeline so a subsequent coordinator can release or reuse
     * them.
     */
    @Override
    default SlotProfileStateStore<PipelineLocation, TaskGroupLocation, SlotAllocation>
            slotProfileStateStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide slotProfileStateStore");
    }

    /** Cluster-wide reference counts that protect connector artifacts while jobs still use them. */
    @Override
    default ConnectorJarRefCountStore<ConnectorJarIdentifier> connectorJarRefCountStore() {
        throw new UnsupportedOperationException(
                "This backend does not provide connectorJarRefCountStore");
    }
}
