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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable point-in-time image of the authoritative metadata.
 *
 * <p>It is both the value returned to in-process readers and the payload of a state-machine
 * snapshot. All nested value objects are immutable; a snapshot can therefore be published without
 * copying while the state machine keeps applying records on its own working copy.
 */
@Experimental
public final class MetadataSnapshot {

    private final Map<Long, JobEntry> jobs;
    private final Map<Long, FinishedJobEntry> finishedJobs;
    private final Map<String, SlotAssignment> slots;
    private final Map<String, WorkerEntry> workers;
    private final Map<String, CleanupState> cleanups;
    private final Map<String, Long> errorHandlerCounters;
    private final Map<String, Integer> connectorJarReferences;
    private final long nextIdBlockStart;
    private final int featureLevel;
    private final List<String> controllerIds;

    MetadataSnapshot(
            Map<Long, JobEntry> jobs,
            Map<Long, FinishedJobEntry> finishedJobs,
            Map<String, SlotAssignment> slots,
            Map<String, WorkerEntry> workers,
            Map<String, CleanupState> cleanups,
            Map<String, Long> errorHandlerCounters,
            Map<String, Integer> connectorJarReferences,
            long nextIdBlockStart,
            int featureLevel,
            List<String> controllerIds) {
        this.jobs = Collections.unmodifiableMap(new LinkedHashMap<>(jobs));
        this.finishedJobs = Collections.unmodifiableMap(new LinkedHashMap<>(finishedJobs));
        this.slots = Collections.unmodifiableMap(new LinkedHashMap<>(slots));
        this.workers = Collections.unmodifiableMap(new LinkedHashMap<>(workers));
        this.cleanups = Collections.unmodifiableMap(new LinkedHashMap<>(cleanups));
        this.errorHandlerCounters =
                Collections.unmodifiableMap(new LinkedHashMap<>(errorHandlerCounters));
        this.connectorJarReferences =
                Collections.unmodifiableMap(new LinkedHashMap<>(connectorJarReferences));
        this.nextIdBlockStart = nextIdBlockStart;
        this.featureLevel = featureLevel;
        this.controllerIds = Collections.unmodifiableList(controllerIds);
    }

    /** @return the immutable empty metadata image */
    public static MetadataSnapshot empty() {
        return new MetadataSnapshot(
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                1L,
                0,
                Collections.emptyList());
    }

    public Map<Long, JobEntry> getJobs() {
        return jobs;
    }

    public Map<Long, FinishedJobEntry> getFinishedJobs() {
        return finishedJobs;
    }

    public Map<String, SlotAssignment> getSlots() {
        return slots;
    }

    public Map<String, WorkerEntry> getWorkers() {
        return workers;
    }

    public Map<String, CleanupState> getCleanups() {
        return cleanups;
    }

    public Map<String, Long> getErrorHandlerCounters() {
        return errorHandlerCounters;
    }

    public Map<String, Integer> getConnectorJarReferences() {
        return connectorJarReferences;
    }

    /** @return first not yet allocated job id; monotonic across coordinators */
    public long getNextIdBlockStart() {
        return nextIdBlockStart;
    }

    public int getFeatureLevel() {
        return featureLevel;
    }

    public List<String> getControllerIds() {
        return controllerIds;
    }

    /** @return all jobs that are not in a terminal state */
    public Set<Long> runningJobIds() {
        Set<Long> running = new java.util.LinkedHashSet<>();
        for (Map.Entry<Long, JobEntry> entry : jobs.entrySet()) {
            if (!entry.getValue().getState().isTerminal()) {
                running.add(entry.getKey());
            }
        }
        return Collections.unmodifiableSet(running);
    }

    /** Immutable metadata of one active job. */
    public static final class JobEntry {

        private final long jobId;
        private final String jobName;
        private final long submitTime;
        private final JobLifecycleState state;
        private final long stateChangeTime;
        private final String jobInformationDigest;
        private final Map<Long, String> pipelineStates;
        private final Map<String, String> taskGroupStates;
        private final Map<Long, Long> lastCheckpoints;
        private final String checkpointCoordinatorState;

        public JobEntry(
                long jobId,
                String jobName,
                long submitTime,
                JobLifecycleState state,
                long stateChangeTime,
                String jobInformationDigest,
                Map<Long, String> pipelineStates,
                Map<String, String> taskGroupStates,
                Map<Long, Long> lastCheckpoints,
                String checkpointCoordinatorState) {
            this.jobId = jobId;
            this.jobName = jobName;
            this.submitTime = submitTime;
            this.state = state;
            this.stateChangeTime = stateChangeTime;
            this.jobInformationDigest = jobInformationDigest;
            this.pipelineStates = Collections.unmodifiableMap(new LinkedHashMap<>(pipelineStates));
            this.taskGroupStates =
                    Collections.unmodifiableMap(new LinkedHashMap<>(taskGroupStates));
            this.lastCheckpoints =
                    Collections.unmodifiableMap(new LinkedHashMap<>(lastCheckpoints));
            this.checkpointCoordinatorState = checkpointCoordinatorState;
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

        public JobLifecycleState getState() {
            return state;
        }

        public long getStateChangeTime() {
            return stateChangeTime;
        }

        public String getJobInformationDigest() {
            return jobInformationDigest;
        }

        public Map<Long, String> getPipelineStates() {
            return pipelineStates;
        }

        public Map<String, String> getTaskGroupStates() {
            return taskGroupStates;
        }

        public Map<Long, Long> getLastCheckpoints() {
            return lastCheckpoints;
        }

        public String getCheckpointCoordinatorState() {
            return checkpointCoordinatorState;
        }

        JobEntry withState(JobLifecycleState newState, long timestamp) {
            return new JobEntry(
                    jobId,
                    jobName,
                    submitTime,
                    newState,
                    timestamp,
                    jobInformationDigest,
                    pipelineStates,
                    taskGroupStates,
                    lastCheckpoints,
                    checkpointCoordinatorState);
        }

        JobEntry withPipelineState(long pipelineId, String pipelineState) {
            Map<Long, String> copy = new LinkedHashMap<>(pipelineStates);
            copy.put(pipelineId, pipelineState);
            return new JobEntry(
                    jobId,
                    jobName,
                    submitTime,
                    state,
                    stateChangeTime,
                    jobInformationDigest,
                    copy,
                    taskGroupStates,
                    lastCheckpoints,
                    checkpointCoordinatorState);
        }

        JobEntry withTaskGroupState(long pipelineId, long taskGroupId, String taskGroupState) {
            Map<String, String> copy = new LinkedHashMap<>(taskGroupStates);
            copy.put(taskGroupKey(pipelineId, taskGroupId), taskGroupState);
            return new JobEntry(
                    jobId,
                    jobName,
                    submitTime,
                    state,
                    stateChangeTime,
                    jobInformationDigest,
                    pipelineStates,
                    copy,
                    lastCheckpoints,
                    checkpointCoordinatorState);
        }

        JobEntry withCheckpoint(long pipelineId, long checkpointId) {
            Map<Long, Long> copy = new LinkedHashMap<>(lastCheckpoints);
            copy.put(pipelineId, checkpointId);
            return new JobEntry(
                    jobId,
                    jobName,
                    submitTime,
                    state,
                    stateChangeTime,
                    jobInformationDigest,
                    pipelineStates,
                    taskGroupStates,
                    copy,
                    checkpointCoordinatorState);
        }

        JobEntry withCheckpointCoordinatorState(String newState) {
            return new JobEntry(
                    jobId,
                    jobName,
                    submitTime,
                    state,
                    stateChangeTime,
                    jobInformationDigest,
                    pipelineStates,
                    taskGroupStates,
                    lastCheckpoints,
                    newState);
        }

        static String taskGroupKey(long pipelineId, long taskGroupId) {
            return pipelineId + "/" + taskGroupId;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof JobEntry)) {
                return false;
            }
            JobEntry that = (JobEntry) o;
            return jobId == that.jobId
                    && submitTime == that.submitTime
                    && stateChangeTime == that.stateChangeTime
                    && jobName.equals(that.jobName)
                    && state == that.state
                    && jobInformationDigest.equals(that.jobInformationDigest)
                    && pipelineStates.equals(that.pipelineStates)
                    && taskGroupStates.equals(that.taskGroupStates)
                    && lastCheckpoints.equals(that.lastCheckpoints)
                    && Objects.equals(checkpointCoordinatorState, that.checkpointCoordinatorState);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    jobId,
                    jobName,
                    submitTime,
                    state,
                    stateChangeTime,
                    jobInformationDigest,
                    pipelineStates,
                    taskGroupStates,
                    lastCheckpoints,
                    checkpointCoordinatorState);
        }

        @Override
        public String toString() {
            return "JobEntry{jobId=" + jobId + ", state=" + state + "}";
        }
    }

    /** Summary of a finished job, retained until the deterministic purge removes it. */
    public static final class FinishedJobEntry {

        private final long jobId;
        private final JobLifecycleState finalState;
        private final long finishTime;
        private final String vertexInformationDigest;
        private final String metricsDigest;

        public FinishedJobEntry(
                long jobId,
                JobLifecycleState finalState,
                long finishTime,
                String vertexInformationDigest,
                String metricsDigest) {
            this.jobId = jobId;
            this.finalState = finalState;
            this.finishTime = finishTime;
            this.vertexInformationDigest = vertexInformationDigest;
            this.metricsDigest = metricsDigest;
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
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof FinishedJobEntry)) {
                return false;
            }
            FinishedJobEntry that = (FinishedJobEntry) o;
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
    }

    /** Single owner of a slot at the time the snapshot was taken. */
    public static final class SlotAssignment {

        private final String slotId;
        private final long jobId;
        private final long pipelineId;

        public SlotAssignment(String slotId, long jobId, long pipelineId) {
            this.slotId = slotId;
            this.jobId = jobId;
            this.pipelineId = pipelineId;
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
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SlotAssignment)) {
                return false;
            }
            SlotAssignment that = (SlotAssignment) o;
            return jobId == that.jobId
                    && pipelineId == that.pipelineId
                    && slotId.equals(that.slotId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(slotId, jobId, pipelineId);
        }
    }

    /** Membership and fencing state of one worker. */
    public static final class WorkerEntry {

        private final String workerId;
        private final String processInstanceId;
        private final long workerEpoch;
        private final String address;
        private final boolean fenced;
        private final String fenceReason;

        public WorkerEntry(
                String workerId,
                String processInstanceId,
                long workerEpoch,
                String address,
                boolean fenced,
                String fenceReason) {
            this.workerId = workerId;
            this.processInstanceId = processInstanceId;
            this.workerEpoch = workerEpoch;
            this.address = address;
            this.fenced = fenced;
            this.fenceReason = fenceReason;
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

        public boolean isFenced() {
            return fenced;
        }

        public String getFenceReason() {
            return fenceReason;
        }

        WorkerEntry fence(long epoch, String reason) {
            return new WorkerEntry(
                    workerId,
                    processInstanceId,
                    Math.max(workerEpoch, epoch),
                    address,
                    true,
                    reason);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof WorkerEntry)) {
                return false;
            }
            WorkerEntry that = (WorkerEntry) o;
            return workerEpoch == that.workerEpoch
                    && fenced == that.fenced
                    && workerId.equals(that.workerId)
                    && processInstanceId.equals(that.processInstanceId)
                    && address.equals(that.address)
                    && Objects.equals(fenceReason, that.fenceReason);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                    workerId, processInstanceId, workerEpoch, address, fenced, fenceReason);
        }
    }

    /** State of a registered cleanup. */
    public enum CleanupState {
        PENDING,
        DONE
    }
}
