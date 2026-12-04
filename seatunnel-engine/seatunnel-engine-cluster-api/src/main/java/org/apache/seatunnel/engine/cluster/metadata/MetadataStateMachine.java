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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Deterministic metadata state machine shared by every replica of the control plane.
 *
 * <p>Records are applied in log order; all decisions use only record fields, never the local clock
 * or local configuration. A record that violates an invariant is rejected identically on every
 * replica, so an invalid entry can never be committed. A batch is applied atomically: either all
 * records in it are visible or none is.
 *
 * <p>This class is not a Raft implementation. {@code seatunnel-engine-cluster-raft} adapts it to a
 * Ratis {@code StateMachine} and persists {@link MetadataSnapshot} images; local mode and tests
 * drive it directly.
 */
@Experimental
public class MetadataStateMachine {

    private final Map<Long, MetadataSnapshot.JobEntry> jobs = new LinkedHashMap<>();
    private final Map<Long, MetadataSnapshot.FinishedJobEntry> finishedJobs = new LinkedHashMap<>();
    private final Map<String, MetadataSnapshot.SlotAssignment> slots = new LinkedHashMap<>();
    private final Map<String, MetadataSnapshot.WorkerEntry> workers = new LinkedHashMap<>();
    private final Map<String, MetadataSnapshot.CleanupState> cleanups = new LinkedHashMap<>();
    private final Map<String, Long> errorHandlerCounters = new LinkedHashMap<>();
    private final Map<String, Integer> connectorJarReferences = new LinkedHashMap<>();
    private long nextIdBlockStart = 1L;
    private int featureLevel;
    private List<String> controllerIds = Collections.emptyList();

    /**
     * Applies one record.
     *
     * @param record the record to apply
     * @throws MetadataInvariantException when the record is inconsistent with the current state
     */
    public synchronized void apply(MetadataRecord record) throws MetadataInvariantException {
        Objects.requireNonNull(record, "record");
        switch (record.type()) {
            case JOB_SUBMITTED:
                applyJobSubmitted((MetadataRecords.JobSubmitted) record);
                break;
            case JOB_STATE_CHANGED:
                applyJobStateChanged((MetadataRecords.JobStateChanged) record);
                break;
            case JOB_REMOVED:
                applyJobRemoved((MetadataRecords.JobRemoved) record);
                break;
            case PIPELINE_STATE_CHANGED:
                applyPipelineStateChanged((MetadataRecords.PipelineStateChanged) record);
                break;
            case TASK_GROUP_STATE_CHANGED:
                applyTaskGroupStateChanged((MetadataRecords.TaskGroupStateChanged) record);
                break;
            case JOB_FINISHED:
                applyJobFinished((MetadataRecords.JobFinished) record);
                break;
            case CHECKPOINT_COMPLETED:
                applyCheckpointCompleted((MetadataRecords.CheckpointCompleted) record);
                break;
            case CHECKPOINT_COORDINATOR_STATE_CHANGED:
                applyCheckpointCoordinatorStateChanged(
                        (MetadataRecords.CheckpointCoordinatorStateChanged) record);
                break;
            case SLOT_ASSIGNED:
                applySlotAssigned((MetadataRecords.SlotAssigned) record);
                break;
            case SLOT_RELEASED:
                applySlotReleased((MetadataRecords.SlotReleased) record);
                break;
            case CLEANUP_PENDING:
                applyCleanupPending((MetadataRecords.CleanupPending) record);
                break;
            case CLEANUP_DONE:
                applyCleanupDone((MetadataRecords.CleanupDone) record);
                break;
            case CONNECTOR_JAR_REF_CHANGED:
                applyConnectorJarRefChanged((MetadataRecords.ConnectorJarRefChanged) record);
                break;
            case ERROR_HANDLER_COUNTER_CHANGED:
                applyErrorHandlerCounterChanged(
                        (MetadataRecords.ErrorHandlerCounterChanged) record);
                break;
            case WORKER_REGISTERED:
                applyWorkerRegistered((MetadataRecords.WorkerRegistered) record);
                break;
            case WORKER_FENCED:
                applyWorkerFenced((MetadataRecords.WorkerFenced) record);
                break;
            case WORKER_REMOVED:
                applyWorkerRemoved((MetadataRecords.WorkerRemoved) record);
                break;
            case ID_BLOCK_ALLOCATED:
                applyIdBlockAllocated((MetadataRecords.IdBlockAllocated) record);
                break;
            case FEATURE_LEVEL_CHANGED:
                applyFeatureLevelChanged((MetadataRecords.FeatureLevelChanged) record);
                break;
            case CONTROLLER_SET_CHANGED:
                applyControllerSetChanged((MetadataRecords.ControllerSetChanged) record);
                break;
            case PURGE_FINISHED_JOBS:
                applyPurgeFinishedJobs((MetadataRecords.PurgeFinishedJobs) record);
                break;
            default:
                throw new MetadataInvariantException(
                        record.type(), "no apply rule for this record type");
        }
    }

    /**
     * Applies a batch atomically.
     *
     * @param records records committed together in one log entry
     * @throws MetadataInvariantException when any record fails; the previous state is restored
     */
    public synchronized void applyBatch(List<? extends MetadataRecord> records)
            throws MetadataInvariantException {
        Objects.requireNonNull(records, "records");
        if (records.isEmpty()) {
            return;
        }
        MetadataSnapshot before = snapshot();
        try {
            for (MetadataRecord record : records) {
                apply(record);
            }
        } catch (RuntimeException e) {
            restore(before);
            throw e;
        }
    }

    /** @return an immutable image of the current state */
    public synchronized MetadataSnapshot snapshot() {
        return new MetadataSnapshot(
                jobs,
                finishedJobs,
                slots,
                workers,
                cleanups,
                errorHandlerCounters,
                connectorJarReferences,
                nextIdBlockStart,
                featureLevel,
                controllerIds);
    }

    /**
     * Replaces the whole state, for example after installing a snapshot or restoring a batch.
     *
     * @param snapshot image to install
     */
    public synchronized void restore(MetadataSnapshot snapshot) {
        Objects.requireNonNull(snapshot, "snapshot");
        jobs.clear();
        jobs.putAll(snapshot.getJobs());
        finishedJobs.clear();
        finishedJobs.putAll(snapshot.getFinishedJobs());
        slots.clear();
        slots.putAll(snapshot.getSlots());
        workers.clear();
        workers.putAll(snapshot.getWorkers());
        cleanups.clear();
        cleanups.putAll(snapshot.getCleanups());
        errorHandlerCounters.clear();
        errorHandlerCounters.putAll(snapshot.getErrorHandlerCounters());
        connectorJarReferences.clear();
        connectorJarReferences.putAll(snapshot.getConnectorJarReferences());
        nextIdBlockStart = snapshot.getNextIdBlockStart();
        featureLevel = snapshot.getFeatureLevel();
        controllerIds = snapshot.getControllerIds();
    }

    // ------------------------------------------------------------------------------------------
    // Queries
    // ------------------------------------------------------------------------------------------

    public synchronized Optional<MetadataSnapshot.JobEntry> job(long jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }

    public synchronized Map<Long, MetadataSnapshot.FinishedJobEntry> finishedJobs() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(finishedJobs));
    }

    public synchronized Set<Long> runningJobIds() {
        return snapshot().runningJobIds();
    }

    public synchronized Optional<MetadataSnapshot.SlotAssignment> slot(String slotId) {
        return Optional.ofNullable(slots.get(slotId));
    }

    public synchronized Optional<MetadataSnapshot.WorkerEntry> worker(String workerId) {
        return Optional.ofNullable(workers.get(workerId));
    }

    public synchronized long nextIdBlockStart() {
        return nextIdBlockStart;
    }

    public synchronized int featureLevel() {
        return featureLevel;
    }

    public synchronized List<String> controllerIds() {
        return controllerIds;
    }

    // ------------------------------------------------------------------------------------------
    // Apply rules
    // ------------------------------------------------------------------------------------------

    private void applyJobSubmitted(MetadataRecords.JobSubmitted record)
            throws MetadataInvariantException {
        if (jobs.containsKey(record.getJobId())) {
            throw invalid(record.type(), "job " + record.getJobId() + " already exists");
        }
        if (finishedJobs.containsKey(record.getJobId())) {
            throw invalid(record.type(), "job id " + record.getJobId() + " was already used");
        }
        jobs.put(
                record.getJobId(),
                new MetadataSnapshot.JobEntry(
                        record.getJobId(),
                        record.getJobName(),
                        record.getSubmitTime(),
                        record.getInitialState(),
                        record.getSubmitTime(),
                        record.getJobInformationDigest(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        null));
    }

    private void applyJobStateChanged(MetadataRecords.JobStateChanged record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        if (job.getState().isTerminal()) {
            throw invalid(
                    record.type(),
                    "job " + record.getJobId() + " is already terminal: " + job.getState());
        }
        if (job.getState() == record.getState()) {
            throw invalid(
                    record.type(),
                    "job " + record.getJobId() + " is already in state " + record.getState());
        }
        jobs.put(record.getJobId(), job.withState(record.getState(), record.getTimestamp()));
    }

    private void applyJobRemoved(MetadataRecords.JobRemoved record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        if (!job.getState().isTerminal()) {
            throw invalid(
                    record.type(),
                    "job " + record.getJobId() + " is not terminal: " + job.getState());
        }
        requireNoSlots(record.type(), record.getJobId());
        if (hasPendingCleanup(record.getJobId())) {
            throw invalid(record.type(), "job " + record.getJobId() + " still needs cleanup");
        }
        jobs.remove(record.getJobId());
        finishedJobs.remove(record.getJobId());
    }

    private void applyPipelineStateChanged(MetadataRecords.PipelineStateChanged record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        requireJobMutable(record.type(), job);
        jobs.put(
                record.getJobId(),
                job.withPipelineState(record.getPipelineId(), record.getState()));
    }

    private void applyTaskGroupStateChanged(MetadataRecords.TaskGroupStateChanged record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        requireJobMutable(record.type(), job);
        jobs.put(
                record.getJobId(),
                job.withTaskGroupState(
                        record.getPipelineId(), record.getTaskGroupId(), record.getState()));
    }

    private void applyJobFinished(MetadataRecords.JobFinished record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        if (job.getState().isTerminal() && job.getState() != record.getFinalState()) {
            throw invalid(
                    record.type(),
                    "job "
                            + record.getJobId()
                            + " is already terminal as "
                            + job.getState()
                            + ", not "
                            + record.getFinalState());
        }
        if (!job.getState().isTerminal()) {
            jobs.put(
                    record.getJobId(),
                    job.withState(record.getFinalState(), record.getFinishTime()));
        }
        if (finishedJobs.containsKey(record.getJobId())) {
            throw invalid(record.type(), "job " + record.getJobId() + " is already finished");
        }
        finishedJobs.put(
                record.getJobId(),
                new MetadataSnapshot.FinishedJobEntry(
                        record.getJobId(),
                        record.getFinalState(),
                        record.getFinishTime(),
                        record.getVertexInformationDigest(),
                        record.getMetricsDigest()));
    }

    private void applyCheckpointCompleted(MetadataRecords.CheckpointCompleted record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        requireJobMutable(record.type(), job);
        Long previous = job.getLastCheckpoints().get(record.getPipelineId());
        if (previous != null && record.getCheckpointId() <= previous) {
            throw invalid(
                    record.type(),
                    "checkpoint id "
                            + record.getCheckpointId()
                            + " is not greater than the last recorded "
                            + previous);
        }
        jobs.put(
                record.getJobId(),
                job.withCheckpoint(record.getPipelineId(), record.getCheckpointId()));
    }

    private void applyCheckpointCoordinatorStateChanged(
            MetadataRecords.CheckpointCoordinatorStateChanged record)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = requireJob(record.type(), record.getJobId());
        requireJobMutable(record.type(), job);
        jobs.put(record.getJobId(), job.withCheckpointCoordinatorState(record.getState()));
    }

    private void applySlotAssigned(MetadataRecords.SlotAssigned record)
            throws MetadataInvariantException {
        MetadataSnapshot.SlotAssignment existing = slots.get(record.getSlotId());
        if (existing != null) {
            if (existing.getJobId() == record.getJobId()
                    && existing.getPipelineId() == record.getPipelineId()) {
                return;
            }
            throw invalid(
                    record.type(),
                    "slot "
                            + record.getSlotId()
                            + " is held by job "
                            + existing.getJobId()
                            + ", cannot assign to job "
                            + record.getJobId());
        }
        requireJob(record.type(), record.getJobId());
        slots.put(
                record.getSlotId(),
                new MetadataSnapshot.SlotAssignment(
                        record.getSlotId(), record.getJobId(), record.getPipelineId()));
    }

    private void applySlotReleased(MetadataRecords.SlotReleased record)
            throws MetadataInvariantException {
        MetadataSnapshot.SlotAssignment existing = slots.get(record.getSlotId());
        if (existing == null) {
            throw invalid(record.type(), "slot " + record.getSlotId() + " is not assigned");
        }
        if (existing.getJobId() != record.getJobId()) {
            throw invalid(
                    record.type(),
                    "slot "
                            + record.getSlotId()
                            + " is held by job "
                            + existing.getJobId()
                            + ", not "
                            + record.getJobId());
        }
        slots.remove(record.getSlotId());
    }

    private void applyCleanupPending(MetadataRecords.CleanupPending record)
            throws MetadataInvariantException {
        String key = cleanupKey(record.getJobId(), record.getKind());
        if (cleanups.containsKey(key)) {
            throw invalid(record.type(), "cleanup " + key + " is already registered");
        }
        cleanups.put(key, MetadataSnapshot.CleanupState.PENDING);
    }

    private void applyCleanupDone(MetadataRecords.CleanupDone record)
            throws MetadataInvariantException {
        String key = cleanupKey(record.getJobId(), record.getKind());
        MetadataSnapshot.CleanupState state = cleanups.get(key);
        if (state == null) {
            throw invalid(record.type(), "cleanup " + key + " is not registered");
        }
        if (state == MetadataSnapshot.CleanupState.DONE) {
            throw invalid(record.type(), "cleanup " + key + " is already done");
        }
        cleanups.put(key, MetadataSnapshot.CleanupState.DONE);
    }

    private void applyConnectorJarRefChanged(MetadataRecords.ConnectorJarRefChanged record)
            throws MetadataInvariantException {
        int current = connectorJarReferences.getOrDefault(record.getJarId(), 0);
        int updated = current + record.getDelta();
        if (updated < 0) {
            throw invalid(
                    record.type(),
                    "jar "
                            + record.getJarId()
                            + " reference count would become negative: "
                            + updated);
        }
        connectorJarReferences.put(record.getJarId(), updated);
    }

    private void applyErrorHandlerCounterChanged(MetadataRecords.ErrorHandlerCounterChanged record)
            throws MetadataInvariantException {
        requireJob(record.type(), record.getJobId());
        if (record.getValue() < 0) {
            throw invalid(record.type(), "counter value must be non-negative");
        }
        errorHandlerCounters.put(
                cleanupKey(record.getJobId(), record.getCounterId()), record.getValue());
    }

    private void applyWorkerRegistered(MetadataRecords.WorkerRegistered record)
            throws MetadataInvariantException {
        MetadataSnapshot.WorkerEntry existing = workers.get(record.getWorkerId());
        if (existing == null) {
            workers.put(record.getWorkerId(), newWorker(record, false, null));
            return;
        }
        if (record.getWorkerEpoch() < existing.getWorkerEpoch()) {
            throw invalid(
                    record.type(),
                    "worker "
                            + record.getWorkerId()
                            + " epoch "
                            + record.getWorkerEpoch()
                            + " is older than the registered epoch "
                            + existing.getWorkerEpoch());
        }
        if (record.getWorkerEpoch() == existing.getWorkerEpoch()) {
            if (existing.getProcessInstanceId().equals(record.getProcessInstanceId())
                    && existing.getAddress().equals(record.getAddress())) {
                return;
            }
            throw invalid(
                    record.type(),
                    "worker "
                            + record.getWorkerId()
                            + " reuses epoch "
                            + record.getWorkerEpoch()
                            + " for a different process instance");
        }
        if (existing.isFenced()
                && existing.getProcessInstanceId().equals(record.getProcessInstanceId())) {
            throw invalid(
                    record.type(),
                    "fenced worker " + record.getWorkerId() + " cannot re-register unchanged");
        }
        workers.put(record.getWorkerId(), newWorker(record, false, null));
    }

    private void applyWorkerFenced(MetadataRecords.WorkerFenced record)
            throws MetadataInvariantException {
        MetadataSnapshot.WorkerEntry existing = workers.get(record.getWorkerId());
        if (existing == null) {
            throw invalid(record.type(), "worker " + record.getWorkerId() + " is unknown");
        }
        if (record.getWorkerEpoch() < existing.getWorkerEpoch()) {
            throw invalid(
                    record.type(),
                    "fence epoch "
                            + record.getWorkerEpoch()
                            + " is older than the registered epoch "
                            + existing.getWorkerEpoch());
        }
        if (existing.isFenced() && existing.getWorkerEpoch() >= record.getWorkerEpoch()) {
            throw invalid(
                    record.type(),
                    "worker " + record.getWorkerId() + " is already fenced at that epoch");
        }
        workers.put(
                record.getWorkerId(), existing.fence(record.getWorkerEpoch(), record.getReason()));
    }

    private void applyWorkerRemoved(MetadataRecords.WorkerRemoved record)
            throws MetadataInvariantException {
        if (!workers.containsKey(record.getWorkerId())) {
            throw invalid(record.type(), "worker " + record.getWorkerId() + " is unknown");
        }
        workers.remove(record.getWorkerId());
    }

    private void applyIdBlockAllocated(MetadataRecords.IdBlockAllocated record)
            throws MetadataInvariantException {
        if (record.getBlockStart() < nextIdBlockStart) {
            throw invalid(
                    record.type(),
                    "block starting at "
                            + record.getBlockStart()
                            + " overlaps the already allocated range ending at "
                            + nextIdBlockStart);
        }
        nextIdBlockStart = record.getBlockStart() + record.getBlockSize();
    }

    private void applyFeatureLevelChanged(MetadataRecords.FeatureLevelChanged record)
            throws MetadataInvariantException {
        if (record.getFeatureLevel() <= featureLevel) {
            throw invalid(
                    record.type(),
                    "feature level " + record.getFeatureLevel() + " is not above " + featureLevel);
        }
        featureLevel = record.getFeatureLevel();
    }

    private void applyControllerSetChanged(MetadataRecords.ControllerSetChanged record)
            throws MetadataInvariantException {
        if (record.getControllerIds().isEmpty()) {
            throw invalid(record.type(), "controller set must not be empty");
        }
        Set<String> unique = new LinkedHashSet<>(record.getControllerIds());
        if (unique.size() != record.getControllerIds().size()) {
            throw invalid(record.type(), "controller set contains duplicates");
        }
        controllerIds = record.getControllerIds();
    }

    private void applyPurgeFinishedJobs(MetadataRecords.PurgeFinishedJobs record)
            throws MetadataInvariantException {
        List<Long> purged = new ArrayList<>(record.getJobIds().size());
        for (Long jobId : record.getJobIds()) {
            MetadataSnapshot.JobEntry job = jobs.get(jobId);
            if (job != null && !job.getState().isTerminal()) {
                throw invalid(record.type(), "job " + jobId + " is still running");
            }
            if (job == null && !finishedJobs.containsKey(jobId)) {
                throw invalid(record.type(), "job " + jobId + " is unknown");
            }
            requireNoSlots(record.type(), jobId);
            if (hasPendingCleanup(jobId)) {
                throw invalid(record.type(), "job " + jobId + " still needs cleanup");
            }
            purged.add(jobId);
        }
        for (Long jobId : purged) {
            jobs.remove(jobId);
            finishedJobs.remove(jobId);
            errorHandlerCounters.keySet().removeIf(key -> key.startsWith(jobId + "/"));
        }
    }

    // ------------------------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------------------------

    private MetadataSnapshot.JobEntry requireJob(MetadataRecordType type, long jobId)
            throws MetadataInvariantException {
        MetadataSnapshot.JobEntry job = jobs.get(jobId);
        if (job == null) {
            throw invalid(type, "job " + jobId + " is unknown");
        }
        return job;
    }

    private void requireJobMutable(MetadataRecordType type, MetadataSnapshot.JobEntry job)
            throws MetadataInvariantException {
        if (job.getState().isTerminal()) {
            throw invalid(
                    type, "job " + job.getJobId() + " is already terminal: " + job.getState());
        }
    }

    private void requireNoSlots(MetadataRecordType type, long jobId)
            throws MetadataInvariantException {
        for (MetadataSnapshot.SlotAssignment assignment : slots.values()) {
            if (assignment.getJobId() == jobId) {
                throw invalid(
                        type,
                        "job "
                                + jobId
                                + " still holds slot "
                                + assignment.getSlotId()
                                + "; release it first");
            }
        }
    }

    private boolean hasPendingCleanup(long jobId) {
        String prefix = jobId + "/";
        for (Map.Entry<String, MetadataSnapshot.CleanupState> entry : cleanups.entrySet()) {
            if (entry.getKey().startsWith(prefix)
                    && entry.getValue() == MetadataSnapshot.CleanupState.PENDING) {
                return true;
            }
        }
        return false;
    }

    private static MetadataSnapshot.WorkerEntry newWorker(
            MetadataRecords.WorkerRegistered record, boolean fenced, String reason) {
        return new MetadataSnapshot.WorkerEntry(
                record.getWorkerId(),
                record.getProcessInstanceId(),
                record.getWorkerEpoch(),
                record.getAddress(),
                fenced,
                reason);
    }

    private static String cleanupKey(long jobId, String kind) {
        return jobId + "/" + kind;
    }

    private static MetadataInvariantException invalid(MetadataRecordType type, String message) {
        return new MetadataInvariantException(type, message);
    }
}
