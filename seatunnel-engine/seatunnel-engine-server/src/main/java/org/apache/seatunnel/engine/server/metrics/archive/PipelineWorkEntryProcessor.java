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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/** Partition-side {@link EntryProcessor} governing atomic updates to {@link PipelineWorkRecord}. */
public class PipelineWorkEntryProcessor
        implements EntryProcessor<Object, Object, PipelineWorkEntryProcessor.Outcome>,
                IdentifiedDataSerializable {

    /** Supported atomic work transitions. */
    public enum Action {
        CREATE_OR_ENSURE,
        RECORD_AUTHORIZED_ATTEMPT,
        SET_WAIT_DEADLINE,
        SET_INHERITED_BASELINE,
        MARK_SAVEPOINT_REQUIRED,
        COMPACT_FOR_CLEANUP,
        ADVANCE_RECLAIM_CURSOR,
        MARK_WORKER_TARGET_CLEANED,
        MARK_GROUP_TOMBSTONE_DELETED,
        MARK_SAVEPOINT_HANDOVER_DONE,
        DEFER_NEXT_DELETE,
        DELETE_IF_SETTLED
    }

    /** Result codes returned by work transitions. */
    public enum Outcome {
        APPLIED,
        ALREADY_APPLIED,
        ABSENT,
        NOT_SETTLED,
        CREATE_CLOSED,
        VERSION_MISMATCH,
        CONFLICT
    }

    private Action action;
    private String jobRunId;
    private long jobId;
    private int pipelineId;
    private long manifestVersion;
    private Set<TaskGroupLocation> expectedGroups;
    private boolean dispatchAuthorized;
    private boolean savepointHandoverRequired;
    private TaskGroupLocation location;
    private int attemptSeq;
    private long executionId;
    private long deadlineMs;
    private String targetMemberUuid;
    private String targetKey;
    private String pipelineStatus;
    private String pipelineCommitId;
    private long nextDeleteAtMs;
    private int expectedCursor;
    private int newCursor;
    private long expectedVersion;
    private String savepointId;
    private byte[] inheritedBaselineBlob;
    private MetricsQuality inheritedBaselineQuality;
    private String inheritedBaselineReason;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineWorkEntryProcessor() {}

    public static PipelineWorkEntryProcessor createOrEnsure(
            String jobRunId,
            long jobId,
            int pipelineId,
            long manifestVersion,
            Set<TaskGroupLocation> expectedGroups,
            boolean dispatchAuthorized,
            boolean savepointHandoverRequired) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.CREATE_OR_ENSURE;
        p.jobRunId = jobRunId;
        p.jobId = jobId;
        p.pipelineId = pipelineId;
        p.manifestVersion = manifestVersion;
        p.expectedGroups =
                expectedGroups == null
                        ? new LinkedHashSet<>()
                        : new LinkedHashSet<>(expectedGroups);
        p.dispatchAuthorized = dispatchAuthorized;
        p.savepointHandoverRequired = savepointHandoverRequired;
        return p;
    }

    public static PipelineWorkEntryProcessor recordAuthorizedAttempt(
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            long deadlineMs,
            String targetMemberUuid) {
        return recordAuthorizedAttempt(
                location, attemptSeq, executionId, deadlineMs, targetMemberUuid, 0L);
    }

    /** Fences a first-initialization retry against changes in the previously examined Work. */
    public static PipelineWorkEntryProcessor recordAuthorizedAttempt(
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            long deadlineMs,
            String targetMemberUuid,
            long expectedVersion) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.expectedVersion = expectedVersion;
        p.action = Action.RECORD_AUTHORIZED_ATTEMPT;
        p.location = location;
        p.attemptSeq = attemptSeq;
        p.executionId = executionId;
        p.deadlineMs = deadlineMs;
        p.targetMemberUuid = targetMemberUuid;
        return p;
    }

    public static PipelineWorkEntryProcessor setWaitDeadlineIfAbsent(long waitDeadlineMs) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.SET_WAIT_DEADLINE;
        p.deadlineMs = waitDeadlineMs;
        return p;
    }

    public static PipelineWorkEntryProcessor setInheritedBaseline(
            byte[] baselineBlob, MetricsQuality quality, String reason) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.SET_INHERITED_BASELINE;
        p.inheritedBaselineBlob = baselineBlob;
        p.inheritedBaselineQuality = quality;
        p.inheritedBaselineReason = reason;
        return p;
    }

    public static PipelineWorkEntryProcessor markSavepointRequired(String savepointId) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.MARK_SAVEPOINT_REQUIRED;
        p.savepointId = savepointId;
        return p;
    }

    public static PipelineWorkEntryProcessor compactForCleanup(
            String pipelineStatus, String pipelineCommitId, long nextDeleteAtMs) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.COMPACT_FOR_CLEANUP;
        p.pipelineStatus = pipelineStatus;
        p.pipelineCommitId = pipelineCommitId;
        p.nextDeleteAtMs = nextDeleteAtMs;
        return p;
    }

    public static PipelineWorkEntryProcessor advanceReclaimCursor(
            TaskGroupLocation location, int expectedCursor, int newCursor) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.ADVANCE_RECLAIM_CURSOR;
        p.location = location;
        p.expectedCursor = expectedCursor;
        p.newCursor = newCursor;
        return p;
    }

    /** A new authorization changes the version and invalidates the missing-target proof. */
    static PipelineWorkEntryProcessor skipUnissued(
            TaskGroupLocation location, int cursor, long version) {
        PipelineWorkEntryProcessor p = advanceReclaimCursor(location, cursor, cursor + 1);
        p.expectedVersion = version;
        return p;
    }

    /** Advance and retire the worker target in one partition mutation. */
    static PipelineWorkEntryProcessor retirePredecessor(
            String key, TaskGroupLocation location, int seq) {
        PipelineWorkEntryProcessor p = advanceReclaimCursor(location, seq, seq + 1);
        p.targetKey = key;
        return p;
    }

    public static PipelineWorkEntryProcessor markWorkerTargetCleaned(String targetKey) {
        return recordWorkerCleanupAttempt(targetKey, true);
    }

    /** Records success or advances a retrying target to the back of the work item's order. */
    public static PipelineWorkEntryProcessor recordWorkerCleanupAttempt(
            String targetKey, boolean targetCleaned) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.MARK_WORKER_TARGET_CLEANED;
        p.targetKey = targetKey;
        p.dispatchAuthorized = targetCleaned;
        return p;
    }

    public static PipelineWorkEntryProcessor markGroupTombstoneDeleted(TaskGroupLocation location) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.MARK_GROUP_TOMBSTONE_DELETED;
        p.location = location;
        return p;
    }

    public static PipelineWorkEntryProcessor markSavepointHandoverDone() {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.MARK_SAVEPOINT_HANDOVER_DONE;
        return p;
    }

    public static PipelineWorkEntryProcessor deferNextDelete(long nextDeleteAtMs) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.DEFER_NEXT_DELETE;
        p.nextDeleteAtMs = nextDeleteAtMs;
        return p;
    }

    public static PipelineWorkEntryProcessor deleteIfSettled(long expectedVersion) {
        PipelineWorkEntryProcessor p = new PipelineWorkEntryProcessor();
        p.action = Action.DELETE_IF_SETTLED;
        p.expectedVersion = expectedVersion;
        return p;
    }

    @Override
    public Outcome process(Map.Entry<Object, Object> entry) {
        Object raw = entry.getValue();
        PipelineWorkRecord existing =
                raw instanceof PipelineWorkRecord ? (PipelineWorkRecord) raw : null;
        if (raw != null && existing == null) {
            return Outcome.CONFLICT;
        }
        switch (action) {
            case CREATE_OR_ENSURE:
                if (existing != null) {
                    if (existing.getManifestVersion() != manifestVersion) {
                        return Outcome.CONFLICT;
                    }
                    return Outcome.ALREADY_APPLIED;
                }
                entry.setValue(
                        new PipelineWorkRecord(
                                jobRunId,
                                jobId,
                                pipelineId,
                                manifestVersion,
                                expectedGroups,
                                dispatchAuthorized,
                                savepointHandoverRequired));
                return Outcome.APPLIED;

            case RECORD_AUTHORIZED_ATTEMPT:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.isCreateEligibilityClosed()) {
                    return Outcome.CREATE_CLOSED;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                if (attemptSeq < existing.getReclaimCursor(location)
                        || (attemptSeq <= existing.getMaxAttemptSeq(location)
                                && existing.getWorkerCleanTargets().values().stream()
                                        .anyMatch(
                                                t ->
                                                        t.getLocation().equals(location)
                                                                && t.getAttemptSeq() == attemptSeq
                                                                && t.getExecutionId()
                                                                        != executionId))) {
                    return Outcome.CONFLICT;
                }
                PipelineWorkRecord recorded = existing.copy();
                recorded.recordAuthorizedAttempt(
                        location, attemptSeq, executionId, deadlineMs, targetMemberUuid);
                entry.setValue(recorded);
                return Outcome.APPLIED;

            case SET_WAIT_DEADLINE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getWaitDeadlineMs() > 0L) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord withWait = existing.copy();
                withWait.setWaitDeadlineIfAbsent(deadlineMs);
                entry.setValue(withWait);
                return Outcome.APPLIED;

            case SET_INHERITED_BASELINE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getInheritedBaselineBlob() != null) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord withBase = existing.copy();
                withBase.setInheritedBaseline(
                        inheritedBaselineBlob, inheritedBaselineQuality, inheritedBaselineReason);
                entry.setValue(withBase);
                return Outcome.APPLIED;

            case MARK_SAVEPOINT_REQUIRED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.isSavepointHandoverRequired()
                        && (savepointId == null || savepointId.equals(existing.getSavepointId()))) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord withSp = existing.copy();
                withSp.markSavepointHandoverRequired(savepointId);
                entry.setValue(withSp);
                return Outcome.APPLIED;

            case COMPACT_FOR_CLEANUP:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStage() == PipelineWorkRecord.Stage.CLEANUP_COMPACTED) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord compacted = existing.copy();
                compacted.compactForCleanup(pipelineStatus, pipelineCommitId, nextDeleteAtMs);
                entry.setValue(compacted);
                return Outcome.APPLIED;

            case ADVANCE_RECLAIM_CURSOR:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                int currentCursor = existing.getReclaimCursor(location);
                if (currentCursor >= newCursor) {
                    return Outcome.ALREADY_APPLIED;
                }
                if (currentCursor != expectedCursor) {
                    return Outcome.VERSION_MISMATCH;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                PipelineWorkRecord advanced = existing.copy();
                if (targetKey != null) {
                    PipelineWorkRecord.WorkerCleanTarget target =
                            existing.getWorkerCleanTargets().get(targetKey);
                    if (target == null
                            || target.getAttemptSeq() != expectedCursor
                            || !location.equals(target.getLocation())
                            || expectedCursor >= existing.getMaxAttemptSeq(location)) {
                        return Outcome.CONFLICT;
                    }
                    advanced.retirePredecessor(targetKey);
                }
                advanced.advanceReclaimCursor(location, newCursor);
                entry.setValue(advanced);
                return Outcome.APPLIED;

            case MARK_WORKER_TARGET_CLEANED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getWorkerCleanedTargets().contains(targetKey)) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord cleaned = existing.copy();
                if (dispatchAuthorized) {
                    cleaned.markWorkerTargetCleaned(targetKey);
                } else {
                    cleaned.rotateWorkerCleanupTarget(targetKey);
                }
                entry.setValue(cleaned);
                return Outcome.APPLIED;

            case MARK_GROUP_TOMBSTONE_DELETED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getGroupTombstoneDeleted().contains(location)) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord deleted = existing.copy();
                deleted.markGroupTombstoneDeleted(location);
                entry.setValue(deleted);
                return Outcome.APPLIED;

            case MARK_SAVEPOINT_HANDOVER_DONE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.isSavepointHandoverDone()) {
                    return Outcome.ALREADY_APPLIED;
                }
                PipelineWorkRecord spDone = existing.copy();
                spDone.markSavepointHandoverDone();
                entry.setValue(spDone);
                return Outcome.APPLIED;

            case DEFER_NEXT_DELETE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                PipelineWorkRecord deferred = existing.copy();
                deferred.deferNextDelete(nextDeleteAtMs);
                entry.setValue(deferred);
                return Outcome.APPLIED;

            case DELETE_IF_SETTLED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (!existing.isFullySettledForDeletion()) {
                    return Outcome.NOT_SETTLED;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                entry.setValue(null);
                return Outcome.APPLIED;

            default:
                return Outcome.CONFLICT;
        }
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.PIPELINE_WORK_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeString(jobRunId);
        out.writeLong(jobId);
        out.writeInt(pipelineId);
        out.writeLong(manifestVersion);
        int expSize = expectedGroups == null ? 0 : expectedGroups.size();
        out.writeInt(expSize);
        if (expectedGroups != null) {
            for (TaskGroupLocation loc : expectedGroups) {
                out.writeObject(loc);
            }
        }
        out.writeBoolean(dispatchAuthorized);
        out.writeBoolean(savepointHandoverRequired);
        out.writeObject(location);
        out.writeInt(attemptSeq);
        out.writeLong(executionId);
        out.writeLong(deadlineMs);
        out.writeString(targetMemberUuid);
        out.writeString(targetKey);
        out.writeString(pipelineStatus);
        out.writeString(pipelineCommitId);
        out.writeLong(nextDeleteAtMs);
        out.writeInt(expectedCursor);
        out.writeInt(newCursor);
        out.writeLong(expectedVersion);
        out.writeString(savepointId);
        out.writeByteArray(inheritedBaselineBlob);
        out.writeString(inheritedBaselineQuality == null ? null : inheritedBaselineQuality.name());
        out.writeString(inheritedBaselineReason);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.jobRunId = in.readString();
        this.jobId = in.readLong();
        this.pipelineId = in.readInt();
        this.manifestVersion = in.readLong();
        int expSize = in.readInt();
        this.expectedGroups = new LinkedHashSet<>(expSize);
        for (int i = 0; i < expSize; i++) {
            this.expectedGroups.add(in.readObject());
        }
        this.dispatchAuthorized = in.readBoolean();
        this.savepointHandoverRequired = in.readBoolean();
        this.location = in.readObject();
        this.attemptSeq = in.readInt();
        this.executionId = in.readLong();
        this.deadlineMs = in.readLong();
        this.targetMemberUuid = in.readString();
        this.targetKey = in.readString();
        this.pipelineStatus = in.readString();
        this.pipelineCommitId = in.readString();
        this.nextDeleteAtMs = in.readLong();
        this.expectedCursor = in.readInt();
        this.newCursor = in.readInt();
        this.expectedVersion = in.readLong();
        this.savepointId = in.readString();
        this.inheritedBaselineBlob = in.readByteArray();
        String qName = in.readString();
        this.inheritedBaselineQuality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.inheritedBaselineReason = in.readString();
    }
}
