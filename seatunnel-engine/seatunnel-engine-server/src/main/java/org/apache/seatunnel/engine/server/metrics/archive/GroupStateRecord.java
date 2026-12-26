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

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;

/**
 * Consolidated per-group live state {@code Group(jobRunId, TaskGroupLocation)} stored in {@code
 * Constant.IMAP_METRICS_GROUP_STATE}.
 */
public class GroupStateRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Typed Hazelcast key {@code Group(jobRunId, TaskGroupLocation)}. */
    public static final class Key implements IdentifiedDataSerializable, Serializable {

        private static final long serialVersionUID = 1L;

        private String jobRunId;
        private TaskGroupLocation taskGroupLocation;

        public Key() {}

        public Key(String jobRunId, TaskGroupLocation taskGroupLocation) {
            this.jobRunId = jobRunId;
            this.taskGroupLocation = taskGroupLocation;
        }

        public String getJobRunId() {
            return jobRunId;
        }

        public TaskGroupLocation getTaskGroupLocation() {
            return taskGroupLocation;
        }

        @Override
        public int getFactoryId() {
            return TaskDataSerializerHook.FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return TaskDataSerializerHook.GROUP_STATE_KEY;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeString(jobRunId);
            out.writeObject(taskGroupLocation);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            this.jobRunId = in.readString();
            this.taskGroupLocation = in.readObject();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Key that = (Key) o;
            return Objects.equals(jobRunId, that.jobRunId)
                    && Objects.equals(taskGroupLocation, that.taskGroupLocation);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobRunId, taskGroupLocation);
        }
    }

    /** Lifecycle phase of a task-group state entry. */
    public enum Phase {
        ACTIVE,
        REPLACING,
        CLOSED_TOMBSTONE
    }

    private Phase phase = Phase.ACTIVE;
    private long ownerEpoch;
    private int currentAttemptSeq;
    private long currentExecutionId;
    private String targetMemberUuid;
    private long createDeadlineMs;
    private long maxCreateDeadlineMs;
    private long latestPublishSeq;
    private TerminalMetricsSummary latestBackupSummary;
    private boolean backupSealed;

    private byte[] predecessorBaseBlob;
    private MetricsQuality predecessorQuality;
    private String predecessorDegradationReason;
    private int lastHandedOverAttemptSeq;

    private int pendingReplaceToAttemptSeq;
    private long pendingReplaceToExecutionId;
    private String pendingReplaceTargetMemberUuid;
    private long pendingReplaceDeadlineMs;

    private long closedAtMs;
    private long version;

    /** Default constructor required by Hazelcast serialization. */
    public GroupStateRecord() {}

    /**
     * Creates an initial active group state record for the first deployment attempt.
     *
     * @param ownerEpoch scheduling owner epoch
     * @param attemptSeq monotonic 1-based attempt sequence
     * @param executionId unique execution ID
     * @param targetMemberUuid assigned worker member UUID
     * @param createDeadlineMs non-renewable creation deadline D
     */
    public GroupStateRecord(
            long ownerEpoch,
            int attemptSeq,
            long executionId,
            String targetMemberUuid,
            long createDeadlineMs) {
        this.phase = Phase.ACTIVE;
        this.ownerEpoch = ownerEpoch;
        this.currentAttemptSeq = attemptSeq;
        this.currentExecutionId = executionId;
        this.targetMemberUuid = targetMemberUuid;
        this.createDeadlineMs = createDeadlineMs;
        this.maxCreateDeadlineMs = createDeadlineMs;
        this.version = 1L;
    }

    /**
     * Returns a shallow copy for atomic updates inside entry processors.
     *
     * @return copy of this record
     */
    public GroupStateRecord copy() {
        GroupStateRecord copy = new GroupStateRecord();
        copy.phase = this.phase;
        copy.ownerEpoch = this.ownerEpoch;
        copy.currentAttemptSeq = this.currentAttemptSeq;
        copy.currentExecutionId = this.currentExecutionId;
        copy.targetMemberUuid = this.targetMemberUuid;
        copy.createDeadlineMs = this.createDeadlineMs;
        copy.maxCreateDeadlineMs = this.maxCreateDeadlineMs;
        copy.latestPublishSeq = this.latestPublishSeq;
        copy.latestBackupSummary = this.latestBackupSummary;
        copy.backupSealed = this.backupSealed;
        copy.predecessorBaseBlob =
                this.predecessorBaseBlob == null
                        ? null
                        : Arrays.copyOf(this.predecessorBaseBlob, this.predecessorBaseBlob.length);
        copy.predecessorQuality = this.predecessorQuality;
        copy.predecessorDegradationReason = this.predecessorDegradationReason;
        copy.lastHandedOverAttemptSeq = this.lastHandedOverAttemptSeq;
        copy.pendingReplaceToAttemptSeq = this.pendingReplaceToAttemptSeq;
        copy.pendingReplaceToExecutionId = this.pendingReplaceToExecutionId;
        copy.pendingReplaceTargetMemberUuid = this.pendingReplaceTargetMemberUuid;
        copy.pendingReplaceDeadlineMs = this.pendingReplaceDeadlineMs;
        copy.closedAtMs = this.closedAtMs;
        copy.version = this.version;
        return copy;
    }

    public Phase getPhase() {
        return phase;
    }

    public long getOwnerEpoch() {
        return ownerEpoch;
    }

    public int getCurrentAttemptSeq() {
        return currentAttemptSeq;
    }

    public long getCurrentExecutionId() {
        return currentExecutionId;
    }

    public String getTargetMemberUuid() {
        return targetMemberUuid;
    }

    public long getCreateDeadlineMs() {
        return createDeadlineMs;
    }

    public long getMaxCreateDeadlineMs() {
        return maxCreateDeadlineMs;
    }

    public long getLatestPublishSeq() {
        return latestPublishSeq;
    }

    public TerminalMetricsSummary getLatestBackupSummary() {
        return latestBackupSummary;
    }

    public boolean isBackupSealed() {
        return backupSealed;
    }

    public byte[] getPredecessorBaseBlob() {
        return predecessorBaseBlob == null
                ? null
                : Arrays.copyOf(predecessorBaseBlob, predecessorBaseBlob.length);
    }

    public MetricsQuality getPredecessorQuality() {
        return predecessorQuality;
    }

    public String getPredecessorDegradationReason() {
        return predecessorDegradationReason;
    }

    public int getLastHandedOverAttemptSeq() {
        return lastHandedOverAttemptSeq;
    }

    public int getPendingReplaceToAttemptSeq() {
        return pendingReplaceToAttemptSeq;
    }

    public long getPendingReplaceToExecutionId() {
        return pendingReplaceToExecutionId;
    }

    public String getPendingReplaceTargetMemberUuid() {
        return pendingReplaceTargetMemberUuid;
    }

    public long getPendingReplaceDeadlineMs() {
        return pendingReplaceDeadlineMs;
    }

    public long getClosedAtMs() {
        return closedAtMs;
    }

    public long getVersion() {
        return version;
    }

    void updateBackup(long publishSeq, TerminalMetricsSummary backupSummary) {
        this.latestPublishSeq = publishSeq;
        this.latestBackupSummary = backupSummary;
        this.version++;
    }

    void sealBackup() {
        this.backupSealed = true;
        this.version++;
    }

    void registerReplaceIntent(
            long newOwnerEpoch,
            int toAttemptSeq,
            long toExecutionId,
            String toMemberUuid,
            long toDeadlineMs) {
        this.phase = Phase.REPLACING;
        this.ownerEpoch = newOwnerEpoch;
        this.pendingReplaceToAttemptSeq = toAttemptSeq;
        this.pendingReplaceToExecutionId = toExecutionId;
        this.pendingReplaceTargetMemberUuid = toMemberUuid;
        this.pendingReplaceDeadlineMs = toDeadlineMs;
        this.maxCreateDeadlineMs = Math.max(this.maxCreateDeadlineMs, toDeadlineMs);
        this.version++;
    }

    void completeReplaceHandover(
            byte[] mergedPredecessorBlob,
            MetricsQuality mergedPredecessorQuality,
            String degradationReason) {
        this.lastHandedOverAttemptSeq = this.currentAttemptSeq;
        this.predecessorBaseBlob =
                mergedPredecessorBlob == null
                        ? null
                        : Arrays.copyOf(mergedPredecessorBlob, mergedPredecessorBlob.length);
        this.predecessorQuality = mergedPredecessorQuality;
        this.predecessorDegradationReason = degradationReason;

        this.currentAttemptSeq = this.pendingReplaceToAttemptSeq;
        this.currentExecutionId = this.pendingReplaceToExecutionId;
        this.targetMemberUuid = this.pendingReplaceTargetMemberUuid;
        this.createDeadlineMs = this.pendingReplaceDeadlineMs;
        this.maxCreateDeadlineMs =
                Math.max(this.maxCreateDeadlineMs, this.pendingReplaceDeadlineMs);
        this.latestPublishSeq = 0L;
        this.latestBackupSummary = null;
        this.backupSealed = false;

        this.pendingReplaceToAttemptSeq = 0;
        this.pendingReplaceToExecutionId = 0L;
        this.pendingReplaceTargetMemberUuid = null;
        this.pendingReplaceDeadlineMs = 0L;
        this.phase = Phase.ACTIVE;
        this.version++;
    }

    void closeToTombstone(long closedAtMs) {
        this.phase = Phase.CLOSED_TOMBSTONE;
        this.closedAtMs = closedAtMs;
        this.latestBackupSummary = null;
        this.predecessorBaseBlob = null;
        this.backupSealed = true;
        this.version++;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.GROUP_STATE_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(phase == null ? null : phase.name());
        out.writeLong(ownerEpoch);
        out.writeInt(currentAttemptSeq);
        out.writeLong(currentExecutionId);
        out.writeString(targetMemberUuid);
        out.writeLong(createDeadlineMs);
        out.writeLong(maxCreateDeadlineMs);
        out.writeLong(latestPublishSeq);
        out.writeObject(latestBackupSummary);
        out.writeBoolean(backupSealed);
        out.writeByteArray(predecessorBaseBlob);
        out.writeString(predecessorQuality == null ? null : predecessorQuality.name());
        out.writeString(predecessorDegradationReason);
        out.writeInt(lastHandedOverAttemptSeq);
        out.writeInt(pendingReplaceToAttemptSeq);
        out.writeLong(pendingReplaceToExecutionId);
        out.writeString(pendingReplaceTargetMemberUuid);
        out.writeLong(pendingReplaceDeadlineMs);
        out.writeLong(closedAtMs);
        out.writeLong(version);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String phaseName = in.readString();
        this.phase = phaseName == null ? Phase.ACTIVE : Phase.valueOf(phaseName);
        this.ownerEpoch = in.readLong();
        this.currentAttemptSeq = in.readInt();
        this.currentExecutionId = in.readLong();
        this.targetMemberUuid = in.readString();
        this.createDeadlineMs = in.readLong();
        this.maxCreateDeadlineMs = in.readLong();
        this.latestPublishSeq = in.readLong();
        this.latestBackupSummary = in.readObject();
        this.backupSealed = in.readBoolean();
        this.predecessorBaseBlob = in.readByteArray();
        String qName = in.readString();
        this.predecessorQuality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.predecessorDegradationReason = in.readString();
        this.lastHandedOverAttemptSeq = in.readInt();
        this.pendingReplaceToAttemptSeq = in.readInt();
        this.pendingReplaceToExecutionId = in.readLong();
        this.pendingReplaceTargetMemberUuid = in.readString();
        this.pendingReplaceDeadlineMs = in.readLong();
        this.closedAtMs = in.readLong();
        this.version = in.readLong();
    }
}
