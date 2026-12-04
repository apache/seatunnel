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

package org.apache.seatunnel.engine.cluster.metadata;

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * The typed records carried by the metadata log.
 *
 * <p>These replace the loose {@code engine_*} IMap keys of the Hazelcast control plane: each
 * logical state change is one record, a batch of records is one atomic Raft entry, and every
 * replica applies the same records in the same order. Fields are only ever added; removal or a
 * semantic change requires a new record type and a feature level.
 */
@Experimental
public final class MetadataRecords {

    private static final int MAX_ID_BLOCK_SIZE = 1_000_000;

    private MetadataRecords() {}

    // ------------------------------------------------------------------------------------------
    // Job and pipeline records
    // ------------------------------------------------------------------------------------------

    /** A client submission accepted after the job's immutable information was persisted. */
    public static final class JobSubmitted implements MetadataRecord {

        private final long jobId;
        private final String jobName;
        private final long submitTime;
        private final JobLifecycleState initialState;
        private final String jobInformationDigest;

        public JobSubmitted(
                long jobId,
                String jobName,
                long submitTime,
                JobLifecycleState initialState,
                String jobInformationDigest) {
            this.jobId = requirePositive("jobId", jobId);
            this.jobName = requireText("jobName", jobName);
            this.submitTime = submitTime;
            this.initialState = Objects.requireNonNull(initialState, "initialState");
            this.jobInformationDigest = requireText("jobInformationDigest", jobInformationDigest);
        }

        public long getJobId() {
            return jobId;
        }

        public String getJobName() {
            return jobName;
        }

        public long getSubmitTime() {
            return submitTime;
        }

        public JobLifecycleState getInitialState() {
            return initialState;
        }

        /**
         * @return digest or relative path of the immutable job information blob; the record never
         *     embeds a multi-megabyte DAG
         */
        public String getJobInformationDigest() {
            return jobInformationDigest;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.JOB_SUBMITTED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof JobSubmitted)) {
                return false;
            }
            JobSubmitted that = (JobSubmitted) o;
            return jobId == that.jobId
                    && submitTime == that.submitTime
                    && jobName.equals(that.jobName)
                    && initialState == that.initialState
                    && jobInformationDigest.equals(that.jobInformationDigest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, jobName, submitTime, initialState, jobInformationDigest);
        }

        @Override
        public String toString() {
            return "JobSubmitted{jobId=" + jobId + ", jobName=" + jobName + "}";
        }
    }

    /** A job lifecycle transition. */
    public static final class JobStateChanged implements MetadataRecord {

        private final long jobId;
        private final JobLifecycleState state;
        private final long timestamp;

        public JobStateChanged(long jobId, JobLifecycleState state, long timestamp) {
            this.jobId = requirePositive("jobId", jobId);
            this.state = Objects.requireNonNull(state, "state");
            this.timestamp = timestamp;
        }

        public long getJobId() {
            return jobId;
        }

        public JobLifecycleState getState() {
            return state;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.JOB_STATE_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof JobStateChanged)) {
                return false;
            }
            JobStateChanged that = (JobStateChanged) o;
            return jobId == that.jobId && timestamp == that.timestamp && state == that.state;
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, state, timestamp);
        }

        @Override
        public String toString() {
            return "JobStateChanged{jobId=" + jobId + ", state=" + state + "}";
        }
    }

    /** Explicit removal of a job from the active metadata mirror. */
    public static final class JobRemoved implements MetadataRecord {

        private final long jobId;

        public JobRemoved(long jobId) {
            this.jobId = requirePositive("jobId", jobId);
        }

        public long getJobId() {
            return jobId;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.JOB_REMOVED;
        }

        @Override
        public boolean equals(Object o) {
            return this == o || (o instanceof JobRemoved && jobId == ((JobRemoved) o).jobId);
        }

        @Override
        public int hashCode() {
            return Long.hashCode(jobId);
        }

        @Override
        public String toString() {
            return "JobRemoved{jobId=" + jobId + "}";
        }
    }

    /** A pipeline lifecycle transition inside a job. */
    public static final class PipelineStateChanged implements MetadataRecord {

        private final long jobId;
        private final long pipelineId;
        private final String state;
        private final long timestamp;

        public PipelineStateChanged(long jobId, long pipelineId, String state, long timestamp) {
            this.jobId = requirePositive("jobId", jobId);
            this.pipelineId = requireNonNegative("pipelineId", pipelineId);
            this.state = requireText("state", state);
            this.timestamp = timestamp;
        }

        public long getJobId() {
            return jobId;
        }

        public long getPipelineId() {
            return pipelineId;
        }

        public String getState() {
            return state;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.PIPELINE_STATE_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof PipelineStateChanged)) {
                return false;
            }
            PipelineStateChanged that = (PipelineStateChanged) o;
            return jobId == that.jobId
                    && pipelineId == that.pipelineId
                    && timestamp == that.timestamp
                    && state.equals(that.state);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, pipelineId, state, timestamp);
        }

        @Override
        public String toString() {
            return "PipelineStateChanged{jobId=" + jobId + ", pipelineId=" + pipelineId + "}";
        }
    }

    /** A task-group lifecycle transition inside a pipeline. */
    public static final class TaskGroupStateChanged implements MetadataRecord {

        private final long jobId;
        private final long pipelineId;
        private final long taskGroupId;
        private final String state;
        private final long timestamp;

        public TaskGroupStateChanged(
                long jobId, long pipelineId, long taskGroupId, String state, long timestamp) {
            this.jobId = requirePositive("jobId", jobId);
            this.pipelineId = requireNonNegative("pipelineId", pipelineId);
            this.taskGroupId = requireNonNegative("taskGroupId", taskGroupId);
            this.state = requireText("state", state);
            this.timestamp = timestamp;
        }

        public long getJobId() {
            return jobId;
        }

        public long getPipelineId() {
            return pipelineId;
        }

        public long getTaskGroupId() {
            return taskGroupId;
        }

        public String getState() {
            return state;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.TASK_GROUP_STATE_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TaskGroupStateChanged)) {
                return false;
            }
            TaskGroupStateChanged that = (TaskGroupStateChanged) o;
            return jobId == that.jobId
                    && pipelineId == that.pipelineId
                    && taskGroupId == that.taskGroupId
                    && timestamp == that.timestamp
                    && state.equals(that.state);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, pipelineId, taskGroupId, state, timestamp);
        }

        @Override
        public String toString() {
            return "TaskGroupStateChanged{jobId=" + jobId + ", taskGroupId=" + taskGroupId + "}";
        }
    }

    /** A terminal job summary; large vertex and metric payloads stay in blobs described here. */
    public static final class JobFinished implements MetadataRecord {

        private final long jobId;
        private final JobLifecycleState finalState;
        private final long finishTime;
        private final String vertexInformationDigest;
        private final String metricsDigest;

        public JobFinished(
                long jobId,
                JobLifecycleState finalState,
                long finishTime,
                String vertexInformationDigest,
                String metricsDigest) {
            this.jobId = requirePositive("jobId", jobId);
            this.finalState = Objects.requireNonNull(finalState, "finalState");
            if (!finalState.isTerminal()) {
                throw new IllegalArgumentException(
                        "JobFinished requires a terminal state, got " + finalState);
            }
            this.finishTime = finishTime;
            this.vertexInformationDigest =
                    requireText("vertexInformationDigest", vertexInformationDigest);
            this.metricsDigest = requireText("metricsDigest", metricsDigest);
        }

        public long getJobId() {
            return jobId;
        }

        public JobLifecycleState getFinalState() {
            return finalState;
        }

        public long getFinishTime() {
            return finishTime;
        }

        public String getVertexInformationDigest() {
            return vertexInformationDigest;
        }

        public String getMetricsDigest() {
            return metricsDigest;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.JOB_FINISHED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof JobFinished)) {
                return false;
            }
            JobFinished that = (JobFinished) o;
            return jobId == that.jobId
                    && finishTime == that.finishTime
                    && finalState == that.finalState
                    && vertexInformationDigest.equals(that.vertexInformationDigest)
                    && metricsDigest.equals(that.metricsDigest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    jobId, finalState, finishTime, vertexInformationDigest, metricsDigest);
        }

        @Override
        public String toString() {
            return "JobFinished{jobId=" + jobId + ", finalState=" + finalState + "}";
        }
    }

    // ------------------------------------------------------------------------------------------
    // Checkpoint records
    // ------------------------------------------------------------------------------------------

    /** A checkpoint that reached a majority and may therefore unblock sink commits. */
    public static final class CheckpointCompleted implements MetadataRecord {

        private final long jobId;
        private final long pipelineId;
        private final long checkpointId;
        private final long completionTime;

        public CheckpointCompleted(
                long jobId, long pipelineId, long checkpointId, long completionTime) {
            this.jobId = requirePositive("jobId", jobId);
            this.pipelineId = requireNonNegative("pipelineId", pipelineId);
            this.checkpointId = requireNonNegative("checkpointId", checkpointId);
            this.completionTime = completionTime;
        }

        public long getJobId() {
            return jobId;
        }

        public long getPipelineId() {
            return pipelineId;
        }

        public long getCheckpointId() {
            return checkpointId;
        }

        public long getCompletionTime() {
            return completionTime;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CHECKPOINT_COMPLETED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CheckpointCompleted)) {
                return false;
            }
            CheckpointCompleted that = (CheckpointCompleted) o;
            return jobId == that.jobId
                    && pipelineId == that.pipelineId
                    && checkpointId == that.checkpointId
                    && completionTime == that.completionTime;
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, pipelineId, checkpointId, completionTime);
        }

        @Override
        public String toString() {
            return "CheckpointCompleted{jobId=" + jobId + ", checkpointId=" + checkpointId + "}";
        }
    }

    /** Coordinator-side checkpoint state, such as whether a checkpoint is in progress. */
    public static final class CheckpointCoordinatorStateChanged implements MetadataRecord {

        private final long jobId;
        private final String state;

        public CheckpointCoordinatorStateChanged(long jobId, String state) {
            this.jobId = requirePositive("jobId", jobId);
            this.state = requireText("state", state);
        }

        public long getJobId() {
            return jobId;
        }

        public String getState() {
            return state;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CHECKPOINT_COORDINATOR_STATE_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CheckpointCoordinatorStateChanged)) {
                return false;
            }
            CheckpointCoordinatorStateChanged that = (CheckpointCoordinatorStateChanged) o;
            return jobId == that.jobId && state.equals(that.state);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, state);
        }

        @Override
        public String toString() {
            return "CheckpointCoordinatorStateChanged{jobId=" + jobId + ", state=" + state + "}";
        }
    }

    // ------------------------------------------------------------------------------------------
    // Slot and resource records
    // ------------------------------------------------------------------------------------------

    /** Assignment of a slot to a job pipeline; a slot has exactly one owner at any time. */
    public static final class SlotAssigned implements MetadataRecord {

        private final String slotId;
        private final long jobId;
        private final long pipelineId;

        public SlotAssigned(String slotId, long jobId, long pipelineId) {
            this.slotId = requireText("slotId", slotId);
            this.jobId = requirePositive("jobId", jobId);
            this.pipelineId = requireNonNegative("pipelineId", pipelineId);
        }

        public String getSlotId() {
            return slotId;
        }

        public long getJobId() {
            return jobId;
        }

        public long getPipelineId() {
            return pipelineId;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.SLOT_ASSIGNED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SlotAssigned)) {
                return false;
            }
            SlotAssigned that = (SlotAssigned) o;
            return jobId == that.jobId
                    && pipelineId == that.pipelineId
                    && slotId.equals(that.slotId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(slotId, jobId, pipelineId);
        }

        @Override
        public String toString() {
            return "SlotAssigned{slotId=" + slotId + ", jobId=" + jobId + "}";
        }
    }

    /** Release of a slot previously assigned to the given job. */
    public static final class SlotReleased implements MetadataRecord {

        private final String slotId;
        private final long jobId;

        public SlotReleased(String slotId, long jobId) {
            this.slotId = requireText("slotId", slotId);
            this.jobId = requirePositive("jobId", jobId);
        }

        public String getSlotId() {
            return slotId;
        }

        public long getJobId() {
            return jobId;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.SLOT_RELEASED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SlotReleased)) {
                return false;
            }
            SlotReleased that = (SlotReleased) o;
            return jobId == that.jobId && slotId.equals(that.slotId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(slotId, jobId);
        }

        @Override
        public String toString() {
            return "SlotReleased{slotId=" + slotId + ", jobId=" + jobId + "}";
        }
    }

    // ------------------------------------------------------------------------------------------
    // Cleanup and side-table records
    // ------------------------------------------------------------------------------------------

    /** Registry entry saying that a job or pipeline still needs cleanup. */
    public static final class CleanupPending implements MetadataRecord {

        private final long jobId;
        private final String kind;

        public CleanupPending(long jobId, String kind) {
            this.jobId = requirePositive("jobId", jobId);
            this.kind = requireText("kind", kind);
        }

        public long getJobId() {
            return jobId;
        }

        public String getKind() {
            return kind;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CLEANUP_PENDING;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CleanupPending)) {
                return false;
            }
            CleanupPending that = (CleanupPending) o;
            return jobId == that.jobId && kind.equals(that.kind);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, kind);
        }

        @Override
        public String toString() {
            return "CleanupPending{jobId=" + jobId + ", kind=" + kind + "}";
        }
    }

    /** Completion of a previously registered cleanup. */
    public static final class CleanupDone implements MetadataRecord {

        private final long jobId;
        private final String kind;

        public CleanupDone(long jobId, String kind) {
            this.jobId = requirePositive("jobId", jobId);
            this.kind = requireText("kind", kind);
        }

        public long getJobId() {
            return jobId;
        }

        public String getKind() {
            return kind;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CLEANUP_DONE;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof CleanupDone)) {
                return false;
            }
            CleanupDone that = (CleanupDone) o;
            return jobId == that.jobId && kind.equals(that.kind);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, kind);
        }

        @Override
        public String toString() {
            return "CleanupDone{jobId=" + jobId + ", kind=" + kind + "}";
        }
    }

    /** A reference-count change for a connector jar shared by jobs. */
    public static final class ConnectorJarRefChanged implements MetadataRecord {

        private final String jarId;
        private final int delta;

        public ConnectorJarRefChanged(String jarId, int delta) {
            this.jarId = requireText("jarId", jarId);
            if (delta == 0) {
                throw new IllegalArgumentException("delta must not be zero");
            }
            this.delta = delta;
        }

        public String getJarId() {
            return jarId;
        }

        public int getDelta() {
            return delta;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CONNECTOR_JAR_REF_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ConnectorJarRefChanged)) {
                return false;
            }
            ConnectorJarRefChanged that = (ConnectorJarRefChanged) o;
            return delta == that.delta && jarId.equals(that.jarId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jarId, delta);
        }

        @Override
        public String toString() {
            return "ConnectorJarRefChanged{jarId=" + jarId + ", delta=" + delta + "}";
        }
    }

    /** An error-handler counter maintained by the coordinator. */
    public static final class ErrorHandlerCounterChanged implements MetadataRecord {

        private final long jobId;
        private final String counterId;
        private final long value;

        public ErrorHandlerCounterChanged(long jobId, String counterId, long value) {
            this.jobId = requirePositive("jobId", jobId);
            this.counterId = requireText("counterId", counterId);
            this.value = value;
        }

        public long getJobId() {
            return jobId;
        }

        public String getCounterId() {
            return counterId;
        }

        public long getValue() {
            return value;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.ERROR_HANDLER_COUNTER_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ErrorHandlerCounterChanged)) {
                return false;
            }
            ErrorHandlerCounterChanged that = (ErrorHandlerCounterChanged) o;
            return jobId == that.jobId && value == that.value && counterId.equals(that.counterId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobId, counterId, value);
        }

        @Override
        public String toString() {
            return "ErrorHandlerCounterChanged{jobId=" + jobId + ", counterId=" + counterId + "}";
        }
    }

    // ------------------------------------------------------------------------------------------
    // Worker membership records
    // ------------------------------------------------------------------------------------------

    /** A worker process registering or renewing its membership with a new epoch. */
    public static final class WorkerRegistered implements MetadataRecord {

        private final String workerId;
        private final String processInstanceId;
        private final long workerEpoch;
        private final String address;

        public WorkerRegistered(
                String workerId, String processInstanceId, long workerEpoch, String address) {
            this.workerId = requireText("workerId", workerId);
            this.processInstanceId = requireText("processInstanceId", processInstanceId);
            this.workerEpoch = requirePositive("workerEpoch", workerEpoch);
            this.address = requireText("address", address);
        }

        public String getWorkerId() {
            return workerId;
        }

        public String getProcessInstanceId() {
            return processInstanceId;
        }

        public long getWorkerEpoch() {
            return workerEpoch;
        }

        public String getAddress() {
            return address;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.WORKER_REGISTERED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WorkerRegistered)) {
                return false;
            }
            WorkerRegistered that = (WorkerRegistered) o;
            return workerEpoch == that.workerEpoch
                    && workerId.equals(that.workerId)
                    && processInstanceId.equals(that.processInstanceId)
                    && address.equals(that.address);
        }

        @Override
        public int hashCode() {
            return Objects.hash(workerId, processInstanceId, workerEpoch, address);
        }

        @Override
        public String toString() {
            return "WorkerRegistered{workerId=" + workerId + ", workerEpoch=" + workerEpoch + "}";
        }
    }

    /** Fencing of a worker whose lease expired; its tasks are rescheduled. */
    public static final class WorkerFenced implements MetadataRecord {

        private final String workerId;
        private final long workerEpoch;
        private final String reason;

        public WorkerFenced(String workerId, long workerEpoch, String reason) {
            this.workerId = requireText("workerId", workerId);
            this.workerEpoch = requirePositive("workerEpoch", workerEpoch);
            this.reason = requireText("reason", reason);
        }

        public String getWorkerId() {
            return workerId;
        }

        public long getWorkerEpoch() {
            return workerEpoch;
        }

        public String getReason() {
            return reason;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.WORKER_FENCED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WorkerFenced)) {
                return false;
            }
            WorkerFenced that = (WorkerFenced) o;
            return workerEpoch == that.workerEpoch
                    && workerId.equals(that.workerId)
                    && reason.equals(that.reason);
        }

        @Override
        public int hashCode() {
            return Objects.hash(workerId, workerEpoch, reason);
        }

        @Override
        public String toString() {
            return "WorkerFenced{workerId=" + workerId + ", workerEpoch=" + workerEpoch + "}";
        }
    }

    /** Removal of a worker from the membership after it was fenced or left gracefully. */
    public static final class WorkerRemoved implements MetadataRecord {

        private final String workerId;

        public WorkerRemoved(String workerId) {
            this.workerId = requireText("workerId", workerId);
        }

        public String getWorkerId() {
            return workerId;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.WORKER_REMOVED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WorkerRemoved)) {
                return false;
            }
            WorkerRemoved that = (WorkerRemoved) o;
            return workerId.equals(that.workerId);
        }

        @Override
        public int hashCode() {
            return workerId.hashCode();
        }

        @Override
        public String toString() {
            return "WorkerRemoved{workerId=" + workerId + "}";
        }
    }

    // ------------------------------------------------------------------------------------------
    // Cluster-wide records
    // ------------------------------------------------------------------------------------------

    /** A pre-allocated, non-overlapping block of job IDs. */
    public static final class IdBlockAllocated implements MetadataRecord {

        private final long blockStart;
        private final int blockSize;

        public IdBlockAllocated(long blockStart, int blockSize) {
            this.blockStart = requirePositive("blockStart", blockStart);
            if (blockSize <= 0 || blockSize > MAX_ID_BLOCK_SIZE) {
                throw new IllegalArgumentException(
                        "blockSize must be in [1, " + MAX_ID_BLOCK_SIZE + "]");
            }
            this.blockSize = blockSize;
        }

        public long getBlockStart() {
            return blockStart;
        }

        public int getBlockSize() {
            return blockSize;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.ID_BLOCK_ALLOCATED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof IdBlockAllocated)) {
                return false;
            }
            IdBlockAllocated that = (IdBlockAllocated) o;
            return blockStart == that.blockStart && blockSize == that.blockSize;
        }

        @Override
        public int hashCode() {
            return Objects.hash(blockStart, blockSize);
        }

        @Override
        public String toString() {
            return "IdBlockAllocated{blockStart=" + blockStart + ", blockSize=" + blockSize + "}";
        }
    }

    /** Monotonic feature level used by the rolling-upgrade handshake. */
    public static final class FeatureLevelChanged implements MetadataRecord {

        private final int featureLevel;

        public FeatureLevelChanged(int featureLevel) {
            if (featureLevel < 0) {
                throw new IllegalArgumentException("featureLevel must be non-negative");
            }
            this.featureLevel = featureLevel;
        }

        public int getFeatureLevel() {
            return featureLevel;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.FEATURE_LEVEL_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            return this == o
                    || (o instanceof FeatureLevelChanged
                            && featureLevel == ((FeatureLevelChanged) o).featureLevel);
        }

        @Override
        public int hashCode() {
            return featureLevel;
        }

        @Override
        public String toString() {
            return "FeatureLevelChanged{featureLevel=" + featureLevel + "}";
        }
    }

    /** The set of nodes allowed to vote in the control plane. */
    public static final class ControllerSetChanged implements MetadataRecord {

        private final List<String> controllerIds;

        public ControllerSetChanged(List<String> controllerIds) {
            Objects.requireNonNull(controllerIds, "controllerIds");
            List<String> copy = new ArrayList<>(controllerIds.size());
            for (String id : controllerIds) {
                copy.add(requireText("controllerId", id));
            }
            this.controllerIds = Collections.unmodifiableList(copy);
        }

        public List<String> getControllerIds() {
            return controllerIds;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.CONTROLLER_SET_CHANGED;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ControllerSetChanged)) {
                return false;
            }
            ControllerSetChanged that = (ControllerSetChanged) o;
            return controllerIds.equals(that.controllerIds);
        }

        @Override
        public int hashCode() {
            return controllerIds.hashCode();
        }

        @Override
        public String toString() {
            return "ControllerSetChanged{controllerIds=" + controllerIds + "}";
        }
    }

    /** Deterministic purge of finished jobs, submitted only by the current leader. */
    public static final class PurgeFinishedJobs implements MetadataRecord {

        private final List<Long> jobIds;

        public PurgeFinishedJobs(List<Long> jobIds) {
            Objects.requireNonNull(jobIds, "jobIds");
            List<Long> copy = new ArrayList<>(jobIds.size());
            for (Long jobId : jobIds) {
                copy.add(requirePositive("jobId", jobId == null ? 0L : jobId));
            }
            this.jobIds = Collections.unmodifiableList(copy);
        }

        public List<Long> getJobIds() {
            return jobIds;
        }

        @Override
        public MetadataRecordType type() {
            return MetadataRecordType.PURGE_FINISHED_JOBS;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof PurgeFinishedJobs)) {
                return false;
            }
            PurgeFinishedJobs that = (PurgeFinishedJobs) o;
            return jobIds.equals(that.jobIds);
        }

        @Override
        public int hashCode() {
            return jobIds.hashCode();
        }

        @Override
        public String toString() {
            return "PurgeFinishedJobs{jobIds=" + jobIds + "}";
        }
    }

    // ------------------------------------------------------------------------------------------

    private static long requirePositive(String name, long value) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive, got " + value);
        }
        return value;
    }

    private static long requireNonNegative(String name, long value) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must be non-negative, got " + value);
        }
        return value;
    }

    private static String requireText(String name, String value) {
        Objects.requireNonNull(value, name);
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
