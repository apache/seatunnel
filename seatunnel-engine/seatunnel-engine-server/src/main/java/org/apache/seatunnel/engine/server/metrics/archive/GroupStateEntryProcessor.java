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

import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.Map;

/**
 * Partition-side {@link EntryProcessor} governing atomic single-key operations on {@link
 * GroupStateRecord}: first creation with non-renewable deadline D, periodic backup updates,
 * 101-to-102 replacement intent/handover, lightweight tombstone compaction, and B-2 conditional
 * tombstone deletion.
 */
public class GroupStateEntryProcessor
        implements EntryProcessor<Object, Object, GroupStateEntryProcessor.Outcome>,
                IdentifiedDataSerializable {

    /** Supported single-key group transitions. */
    public enum Action {
        INIT_FIRST,
        UPDATE_BACKUP,
        SEAL_BACKUP,
        REGISTER_REPLACE_INTENT,
        COMPLETE_REPLACE_HANDOVER,
        CLOSE_TO_TOMBSTONE,
        DELETE_TOMBSTONE
    }

    /** Result codes returned by group transitions. */
    public enum Outcome {
        APPLIED,
        ALREADY_APPLIED,
        ABSENT,
        EXPIRED_DEADLINE,
        DEADLINE_NOT_ELAPSED,
        STALE_EXECUTION,
        STALE_OWNER,
        VERSION_MISMATCH,
        CONFLICT
    }

    private Action action;
    private long ownerEpoch;
    private int attemptSeq;
    private long executionId;
    private String memberUuid;
    private long deadlineMs;
    private long nowMs;
    private long clockSkewMarginMs;
    private long publishSeq;
    private TerminalMetricsSummary backupSummary;
    private int toAttemptSeq;
    private long toExecutionId;
    private String toMemberUuid;
    private long toDeadlineMs;
    private byte[] mergedPredecessorBlob;
    private MetricsQuality mergedPredecessorQuality;
    private String degradationReason;
    private long expectedVersion;

    private transient long resolvedNowMs;
    private transient boolean mutated;

    /** Rechecks old creation eligibility on the same partition that will create the Group. */
    public static GroupStateEntryProcessor initAfterDeadline(
            long ownerEpoch,
            int attemptSeq,
            long executionId,
            String memberUuid,
            long deadlineMs,
            long nowMs,
            long previousDeadlineMs,
            long clockSkewMarginMs) {
        GroupStateEntryProcessor processor =
                initFirst(ownerEpoch, attemptSeq, executionId, memberUuid, deadlineMs, nowMs);
        processor.toDeadlineMs = previousDeadlineMs;
        processor.clockSkewMarginMs = clockSkewMarginMs;
        return processor;
    }

    /** Default constructor required by Hazelcast serialization. */
    public GroupStateEntryProcessor() {}

    /**
     * Creates a processor for first group initialization subject to non-renewable deadline D.
     *
     * @param ownerEpoch scheduling owner epoch
     * @param attemptSeq 1-based attempt sequence
     * @param executionId unique execution ID
     * @param memberUuid target worker member UUID
     * @param deadlineMs non-renewable creation deadline D
     * @param nowMs deterministic current time checked on primary and backup
     * @return configured processor
     */
    public static GroupStateEntryProcessor initFirst(
            long ownerEpoch,
            int attemptSeq,
            long executionId,
            String memberUuid,
            long deadlineMs,
            long nowMs) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.INIT_FIRST;
        p.ownerEpoch = ownerEpoch;
        p.attemptSeq = attemptSeq;
        p.executionId = executionId;
        p.memberUuid = memberUuid;
        p.deadlineMs = deadlineMs;
        p.nowMs = nowMs;
        return p;
    }

    /**
     * Creates a processor that updates the single latest periodic backup only when execution
     * identity matches and {@code publishSeq} advances monotonically.
     *
     * @param attemptSeq reporting attempt sequence
     * @param executionId reporting execution ID
     * @param publishSeq monotonic publication sequence
     * @param backupSummary bounded backup summary
     * @return configured processor
     */
    public static GroupStateEntryProcessor updateBackup(
            int attemptSeq,
            long executionId,
            long publishSeq,
            TerminalMetricsSummary backupSummary) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.UPDATE_BACKUP;
        p.attemptSeq = attemptSeq;
        p.executionId = executionId;
        p.publishSeq = publishSeq;
        p.backupSummary = backupSummary;
        return p;
    }

    /**
     * Creates a processor that freezes the periodic backup slot for an attempt before sealing its
     * receipt with backup fallback.
     *
     * @param attemptSeq expected active attempt sequence
     * @param executionId expected active execution ID
     * @return configured processor
     */
    public static GroupStateEntryProcessor sealBackup(int attemptSeq, long executionId) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.SEAL_BACKUP;
        p.attemptSeq = attemptSeq;
        p.executionId = executionId;
        return p;
    }

    /**
     * Creates a processor that registers a unique 101-to-102 replacement intent on the group key.
     *
     * @param ownerEpoch current or higher scheduling owner epoch
     * @param fromAttemptSeq expected predecessor attempt sequence
     * @param fromExecutionId expected predecessor execution ID
     * @param toAttemptSeq successor attempt sequence (strictly greater)
     * @param toExecutionId successor execution ID
     * @param toMemberUuid successor worker member UUID
     * @param toDeadlineMs successor creation deadline D
     * @return configured processor
     */
    public static GroupStateEntryProcessor registerReplaceIntent(
            long ownerEpoch,
            int fromAttemptSeq,
            long fromExecutionId,
            int toAttemptSeq,
            long toExecutionId,
            String toMemberUuid,
            long toDeadlineMs) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.REGISTER_REPLACE_INTENT;
        p.ownerEpoch = ownerEpoch;
        p.attemptSeq = fromAttemptSeq;
        p.executionId = fromExecutionId;
        p.toAttemptSeq = toAttemptSeq;
        p.toExecutionId = toExecutionId;
        p.toMemberUuid = toMemberUuid;
        p.toDeadlineMs = toDeadlineMs;
        return p;
    }

    /**
     * Creates a processor that hands over the sealed predecessor base and activates the successor.
     *
     * @param ownerEpoch expected owner epoch
     * @param toAttemptSeq expected successor attempt sequence
     * @param toExecutionId expected successor execution ID
     * @param mergedPredecessorBlob merged predecessor counters blob
     * @param mergedPredecessorQuality accumulated predecessor quality
     * @param degradationReason optional degradation reason
     * @return configured processor
     */
    public static GroupStateEntryProcessor completeReplaceHandover(
            long ownerEpoch,
            int toAttemptSeq,
            long toExecutionId,
            byte[] mergedPredecessorBlob,
            MetricsQuality mergedPredecessorQuality,
            String degradationReason) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.COMPLETE_REPLACE_HANDOVER;
        p.ownerEpoch = ownerEpoch;
        p.toAttemptSeq = toAttemptSeq;
        p.toExecutionId = toExecutionId;
        p.mergedPredecessorBlob = mergedPredecessorBlob;
        p.mergedPredecessorQuality = mergedPredecessorQuality;
        p.degradationReason = degradationReason;
        return p;
    }

    /**
     * Creates a processor that compacts the group state into a lightweight closed tombstone after
     * history publication and savepoint handover succeed.
     *
     * @param closedAtMs deterministic close timestamp
     * @return configured processor
     */
    public static GroupStateEntryProcessor closeToTombstone(long closedAtMs) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.CLOSE_TO_TOMBSTONE;
        p.nowMs = closedAtMs;
        return p;
    }

    /**
     * Creates a processor that physically removes a closed tombstone once {@code safeNowMs >=
     * maxCreateDeadlineMs + clockSkewMarginMs} and version matches (B-2).
     *
     * @param expectedVersion expected closed record version
     * @param safeNowMs deterministic trusted clock reading
     * @param clockSkewMarginMs cluster clock skew safety margin
     * @return configured processor
     */
    public static GroupStateEntryProcessor deleteTombstone(
            long expectedVersion, long safeNowMs, long clockSkewMarginMs) {
        GroupStateEntryProcessor p = new GroupStateEntryProcessor();
        p.action = Action.DELETE_TOMBSTONE;
        p.expectedVersion = expectedVersion;
        p.nowMs = safeNowMs;
        p.clockSkewMarginMs = clockSkewMarginMs;
        return p;
    }

    @Override
    public Outcome process(Map.Entry<Object, Object> entry) {
        this.mutated = false;
        this.resolvedNowMs = nowMs > 0L ? nowMs : System.currentTimeMillis();
        Object raw = entry.getValue();
        GroupStateRecord existing = raw instanceof GroupStateRecord ? (GroupStateRecord) raw : null;
        if (raw != null && existing == null) {
            return Outcome.CONFLICT;
        }
        switch (action) {
            case INIT_FIRST:
                if (existing != null) {
                    if (existing.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                        return Outcome.STALE_EXECUTION;
                    }
                    if (existing.getCurrentAttemptSeq() == attemptSeq
                            && existing.getCurrentExecutionId() == executionId) {
                        return Outcome.ALREADY_APPLIED;
                    }
                    return Outcome.CONFLICT;
                }
                if (toDeadlineMs > 0L && resolvedNowMs < toDeadlineMs + clockSkewMarginMs) {
                    return Outcome.DEADLINE_NOT_ELAPSED;
                }
                if (deadlineMs > 0L && resolvedNowMs > deadlineMs) {
                    return Outcome.EXPIRED_DEADLINE;
                }
                entry.setValue(
                        new GroupStateRecord(
                                ownerEpoch, attemptSeq, executionId, memberUuid, deadlineMs));
                mutated = true;
                return Outcome.APPLIED;

            case UPDATE_BACKUP:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getPhase() != GroupStateRecord.Phase.ACTIVE
                        || existing.isBackupSealed()) {
                    return Outcome.STALE_EXECUTION;
                }
                if (existing.getCurrentAttemptSeq() != attemptSeq
                        || existing.getCurrentExecutionId() != executionId) {
                    return Outcome.STALE_EXECUTION;
                }
                if (publishSeq <= existing.getLatestPublishSeq()) {
                    return Outcome.ALREADY_APPLIED;
                }
                GroupStateRecord updated = existing.copy();
                updated.updateBackup(publishSeq, backupSummary);
                entry.setValue(updated);
                mutated = true;
                return Outcome.APPLIED;

            case SEAL_BACKUP:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getCurrentAttemptSeq() != attemptSeq
                        || existing.getCurrentExecutionId() != executionId) {
                    return Outcome.STALE_EXECUTION;
                }
                if (existing.isBackupSealed()) {
                    return Outcome.ALREADY_APPLIED;
                }
                GroupStateRecord sealed = existing.copy();
                sealed.sealBackup();
                entry.setValue(sealed);
                mutated = true;
                return Outcome.APPLIED;

            case REGISTER_REPLACE_INTENT:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                    return Outcome.STALE_EXECUTION;
                }
                if (ownerEpoch < existing.getOwnerEpoch()) {
                    return Outcome.STALE_OWNER;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.ACTIVE
                        && existing.getCurrentAttemptSeq() == toAttemptSeq
                        && existing.getCurrentExecutionId() == toExecutionId) {
                    return Outcome.ALREADY_APPLIED;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.REPLACING) {
                    if (existing.getCurrentAttemptSeq() == attemptSeq
                            && existing.getCurrentExecutionId() == executionId
                            && existing.getPendingReplaceToAttemptSeq() == toAttemptSeq
                            && existing.getPendingReplaceToExecutionId() == toExecutionId) {
                        return Outcome.ALREADY_APPLIED;
                    }
                    return Outcome.CONFLICT;
                }
                if (existing.getCurrentAttemptSeq() != attemptSeq
                        || existing.getCurrentExecutionId() != executionId) {
                    return Outcome.STALE_EXECUTION;
                }
                if (toAttemptSeq <= attemptSeq) {
                    return Outcome.CONFLICT;
                }
                GroupStateRecord replacing = existing.copy();
                replacing.registerReplaceIntent(
                        ownerEpoch, toAttemptSeq, toExecutionId, toMemberUuid, toDeadlineMs);
                entry.setValue(replacing);
                mutated = true;
                return Outcome.APPLIED;

            case COMPLETE_REPLACE_HANDOVER:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                    return Outcome.STALE_EXECUTION;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.ACTIVE
                        && existing.getCurrentAttemptSeq() == toAttemptSeq
                        && existing.getCurrentExecutionId() == toExecutionId) {
                    return Outcome.ALREADY_APPLIED;
                }
                if (existing.getPhase() != GroupStateRecord.Phase.REPLACING
                        || existing.getPendingReplaceToAttemptSeq() != toAttemptSeq
                        || existing.getPendingReplaceToExecutionId() != toExecutionId) {
                    return Outcome.CONFLICT;
                }
                if (ownerEpoch < existing.getOwnerEpoch()) {
                    return Outcome.STALE_OWNER;
                }
                GroupStateRecord activated = existing.copy();
                activated.completeReplaceHandover(
                        mergedPredecessorBlob, mergedPredecessorQuality, degradationReason);
                entry.setValue(activated);
                mutated = true;
                return Outcome.APPLIED;

            case CLOSE_TO_TOMBSTONE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getPhase() == GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                    return Outcome.ALREADY_APPLIED;
                }
                GroupStateRecord closed = existing.copy();
                closed.closeToTombstone(resolvedNowMs);
                entry.setValue(closed);
                mutated = true;
                return Outcome.APPLIED;

            case DELETE_TOMBSTONE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getPhase() != GroupStateRecord.Phase.CLOSED_TOMBSTONE) {
                    return Outcome.CONFLICT;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                long safeThreshold =
                        existing.getMaxCreateDeadlineMs() + Math.max(0L, clockSkewMarginMs);
                if (existing.getMaxCreateDeadlineMs() > 0L && resolvedNowMs < safeThreshold) {
                    return Outcome.DEADLINE_NOT_ELAPSED;
                }
                entry.setValue(null);
                mutated = true;
                return Outcome.APPLIED;

            default:
                return Outcome.CONFLICT;
        }
    }

    @Override
    public EntryProcessor<Object, Object, Outcome> getBackupProcessor() {
        if (!mutated) {
            return null;
        }
        GroupStateEntryProcessor backup = new GroupStateEntryProcessor();
        backup.action = this.action;
        backup.ownerEpoch = this.ownerEpoch;
        backup.attemptSeq = this.attemptSeq;
        backup.executionId = this.executionId;
        backup.memberUuid = this.memberUuid;
        backup.deadlineMs = this.deadlineMs;
        backup.nowMs = this.resolvedNowMs;
        backup.clockSkewMarginMs = this.clockSkewMarginMs;
        backup.publishSeq = this.publishSeq;
        backup.backupSummary = this.backupSummary;
        backup.toAttemptSeq = this.toAttemptSeq;
        backup.toExecutionId = this.toExecutionId;
        backup.toMemberUuid = this.toMemberUuid;
        backup.toDeadlineMs = this.toDeadlineMs;
        backup.mergedPredecessorBlob = this.mergedPredecessorBlob;
        backup.mergedPredecessorQuality = this.mergedPredecessorQuality;
        backup.degradationReason = this.degradationReason;
        backup.expectedVersion = this.expectedVersion;
        return backup;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.GROUP_STATE_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeLong(ownerEpoch);
        out.writeInt(attemptSeq);
        out.writeLong(executionId);
        out.writeString(memberUuid);
        out.writeLong(deadlineMs);
        out.writeLong(nowMs);
        out.writeLong(clockSkewMarginMs);
        out.writeLong(publishSeq);
        out.writeObject(backupSummary);
        out.writeInt(toAttemptSeq);
        out.writeLong(toExecutionId);
        out.writeString(toMemberUuid);
        out.writeLong(toDeadlineMs);
        out.writeByteArray(mergedPredecessorBlob);
        out.writeString(mergedPredecessorQuality == null ? null : mergedPredecessorQuality.name());
        out.writeString(degradationReason);
        out.writeLong(expectedVersion);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.ownerEpoch = in.readLong();
        this.attemptSeq = in.readInt();
        this.executionId = in.readLong();
        this.memberUuid = in.readString();
        this.deadlineMs = in.readLong();
        this.nowMs = in.readLong();
        this.clockSkewMarginMs = in.readLong();
        this.publishSeq = in.readLong();
        this.backupSummary = in.readObject();
        this.toAttemptSeq = in.readInt();
        this.toExecutionId = in.readLong();
        this.toMemberUuid = in.readString();
        this.toDeadlineMs = in.readLong();
        this.mergedPredecessorBlob = in.readByteArray();
        String qName = in.readString();
        this.mergedPredecessorQuality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.degradationReason = in.readString();
        this.expectedVersion = in.readLong();
    }
}
