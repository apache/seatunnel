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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Per-pipeline archive and cleanup work state {@code Work(jobRunId, pipelineId)}.
 *
 * <p>Tracks per-group maximum authorized {@code attemptSeq} N, monotonic sequential reclamation
 * cursor, per-execution worker cleanup targets across multi-hop redeployments (A-&gt;B-&gt;C),
 * persistent pipeline-level wait deadline, savepoint handover/inherited baseline state, and B-2
 * compacted tombstone cleanup obligations.
 */
public class PipelineWorkRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Typed Hazelcast key {@code Work(jobRunId, pipelineId)}. */
    public static final class Key implements IdentifiedDataSerializable, Serializable {

        private static final long serialVersionUID = 1L;

        private String jobRunId;
        private int pipelineId;

        public Key() {}

        public Key(String jobRunId, int pipelineId) {
            this.jobRunId = jobRunId;
            this.pipelineId = pipelineId;
        }

        public String getJobRunId() {
            return jobRunId;
        }

        public int getPipelineId() {
            return pipelineId;
        }

        @Override
        public int getFactoryId() {
            return TaskDataSerializerHook.FACTORY_ID;
        }

        @Override
        public int getClassId() {
            return TaskDataSerializerHook.PIPELINE_WORK_KEY;
        }

        @Override
        public void writeData(ObjectDataOutput out) throws IOException {
            out.writeString(jobRunId);
            out.writeInt(pipelineId);
        }

        @Override
        public void readData(ObjectDataInput in) throws IOException {
            this.jobRunId = in.readString();
            this.pipelineId = in.readInt();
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
            return pipelineId == that.pipelineId && Objects.equals(jobRunId, that.jobRunId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jobRunId, pipelineId);
        }
    }

    /** Execution-scoped worker cleanup target retained for every dispatched attempt. */
    public static final class WorkerCleanTarget implements Serializable {

        private static final long serialVersionUID = 1L;

        private final TaskGroupLocation location;
        private final int attemptSeq;
        private final long executionId;
        private final String memberUuid;
        private final long createDeadlineMs;

        public WorkerCleanTarget(
                TaskGroupLocation location,
                int attemptSeq,
                long executionId,
                String memberUuid,
                long createDeadlineMs) {
            this.location = location;
            this.attemptSeq = attemptSeq;
            this.executionId = executionId;
            this.memberUuid = memberUuid;
            this.createDeadlineMs = createDeadlineMs;
        }

        public static String targetKey(
                TaskGroupLocation location, int attemptSeq, long executionId) {
            return location.getTaskGroupId() + ":" + attemptSeq + ":" + executionId;
        }

        public TaskGroupLocation getLocation() {
            return location;
        }

        public int getAttemptSeq() {
            return attemptSeq;
        }

        public long getExecutionId() {
            return executionId;
        }

        public String getMemberUuid() {
            return memberUuid;
        }

        public long getCreateDeadlineMs() {
            return createDeadlineMs;
        }
    }

    /** Lifecycle stage of a pipeline archive work item. */
    public enum Stage {
        ACTIVE_ARCHIVE,
        CLEANUP_COMPACTED
    }

    private String jobRunId;
    private long jobId;
    private int pipelineId;
    private long manifestVersion;
    private Stage stage = Stage.ACTIVE_ARCHIVE;
    private String pipelineStatus;
    private boolean dispatchAuthorized;
    private boolean createEligibilityClosed;
    private Set<TaskGroupLocation> expectedGroups = new LinkedHashSet<>();
    private Map<TaskGroupLocation, Integer> groupMaxAttemptSeq = new LinkedHashMap<>();
    private Map<TaskGroupLocation, Integer> groupReclaimCursor = new LinkedHashMap<>();
    private Map<TaskGroupLocation, Long> groupMaxDeadlineMs = new LinkedHashMap<>();
    private Set<TaskGroupLocation> groupTombstoneDeleted = new LinkedHashSet<>();
    private Map<String, WorkerCleanTarget> workerCleanTargets = new LinkedHashMap<>();
    private Set<String> workerCleanedTargets = new LinkedHashSet<>();
    private long waitDeadlineMs;
    private long nextDeleteAtMs;
    private String pipelineCommitId;
    private boolean savepointHandoverRequired;
    private boolean savepointHandoverDone;
    private String savepointId;
    private byte[] inheritedBaselineBlob;
    private MetricsQuality inheritedBaselineQuality;
    private String inheritedBaselineReason;
    private long version;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineWorkRecord() {}

    public PipelineWorkRecord(
            String jobRunId,
            long jobId,
            int pipelineId,
            long manifestVersion,
            Set<TaskGroupLocation> expectedGroups,
            boolean dispatchAuthorized,
            boolean savepointHandoverRequired) {
        this.jobRunId = jobRunId;
        this.jobId = jobId;
        this.pipelineId = pipelineId;
        this.manifestVersion = manifestVersion;
        this.stage = Stage.ACTIVE_ARCHIVE;
        this.dispatchAuthorized = dispatchAuthorized;
        this.savepointHandoverRequired = savepointHandoverRequired;
        if (expectedGroups != null) {
            this.expectedGroups.addAll(expectedGroups);
            for (TaskGroupLocation loc : expectedGroups) {
                this.groupMaxAttemptSeq.put(loc, 0);
                this.groupReclaimCursor.put(loc, 1);
                this.groupMaxDeadlineMs.put(loc, 0L);
            }
        }
        this.version = 1L;
    }

    public PipelineWorkRecord copy() {
        PipelineWorkRecord copy = new PipelineWorkRecord();
        copy.jobRunId = this.jobRunId;
        copy.jobId = this.jobId;
        copy.pipelineId = this.pipelineId;
        copy.manifestVersion = this.manifestVersion;
        copy.stage = this.stage;
        copy.pipelineStatus = this.pipelineStatus;
        copy.dispatchAuthorized = this.dispatchAuthorized;
        copy.createEligibilityClosed = this.createEligibilityClosed;
        copy.expectedGroups = new LinkedHashSet<>(this.expectedGroups);
        copy.groupMaxAttemptSeq = new LinkedHashMap<>(this.groupMaxAttemptSeq);
        copy.groupReclaimCursor = new LinkedHashMap<>(this.groupReclaimCursor);
        copy.groupMaxDeadlineMs = new LinkedHashMap<>(this.groupMaxDeadlineMs);
        copy.groupTombstoneDeleted = new LinkedHashSet<>(this.groupTombstoneDeleted);
        copy.workerCleanTargets = new LinkedHashMap<>(this.workerCleanTargets);
        copy.workerCleanedTargets = new LinkedHashSet<>(this.workerCleanedTargets);
        copy.waitDeadlineMs = this.waitDeadlineMs;
        copy.nextDeleteAtMs = this.nextDeleteAtMs;
        copy.pipelineCommitId = this.pipelineCommitId;
        copy.savepointHandoverRequired = this.savepointHandoverRequired;
        copy.savepointHandoverDone = this.savepointHandoverDone;
        copy.savepointId = this.savepointId;
        copy.inheritedBaselineBlob =
                this.inheritedBaselineBlob == null
                        ? null
                        : Arrays.copyOf(
                                this.inheritedBaselineBlob, this.inheritedBaselineBlob.length);
        copy.inheritedBaselineQuality = this.inheritedBaselineQuality;
        copy.inheritedBaselineReason = this.inheritedBaselineReason;
        copy.version = this.version;
        return copy;
    }

    public boolean isFullySettledForDeletion() {
        if (stage != Stage.CLEANUP_COMPACTED || !createEligibilityClosed) {
            return false;
        }
        if (savepointHandoverRequired && !savepointHandoverDone) {
            return false;
        }
        for (TaskGroupLocation loc : expectedGroups) {
            int maxSeq = groupMaxAttemptSeq.getOrDefault(loc, 0);
            int cursor = groupReclaimCursor.getOrDefault(loc, 1);
            if (cursor <= maxSeq) {
                return false;
            }
            if (!groupTombstoneDeleted.contains(loc)) {
                return false;
            }
        }
        for (String targetKey : workerCleanTargets.keySet()) {
            if (!workerCleanedTargets.contains(targetKey)) {
                return false;
            }
        }
        return true;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    public long getJobId() {
        return jobId;
    }

    public int getPipelineId() {
        return pipelineId;
    }

    public long getManifestVersion() {
        return manifestVersion;
    }

    /** The sweep needs only keys of pipelines with outstanding predecessors. */
    public boolean isPredecessorCleanupPending() {
        return stage == Stage.ACTIVE_ARCHIVE
                && groupMaxAttemptSeq.entrySet().stream()
                        .anyMatch(e -> getReclaimCursor(e.getKey()) < e.getValue());
    }

    public Stage getStage() {
        return stage;
    }

    public String getPipelineStatus() {
        return pipelineStatus;
    }

    public boolean isDispatchAuthorized() {
        return dispatchAuthorized;
    }

    public boolean isCreateEligibilityClosed() {
        return createEligibilityClosed;
    }

    public Set<TaskGroupLocation> getExpectedGroups() {
        return Collections.unmodifiableSet(expectedGroups);
    }

    public int getMaxAttemptSeq(TaskGroupLocation location) {
        return groupMaxAttemptSeq.getOrDefault(location, 0);
    }

    public int getReclaimCursor(TaskGroupLocation location) {
        return groupReclaimCursor.getOrDefault(location, 1);
    }

    public long getMaxDeadlineMs(TaskGroupLocation location) {
        return groupMaxDeadlineMs.getOrDefault(location, 0L);
    }

    public Map<TaskGroupLocation, Integer> getGroupMaxAttemptSeq() {
        return Collections.unmodifiableMap(groupMaxAttemptSeq);
    }

    public Map<TaskGroupLocation, Integer> getGroupReclaimCursor() {
        return Collections.unmodifiableMap(groupReclaimCursor);
    }

    public Map<TaskGroupLocation, Long> getGroupMaxDeadlineMs() {
        return Collections.unmodifiableMap(groupMaxDeadlineMs);
    }

    public Set<TaskGroupLocation> getGroupTombstoneDeleted() {
        return Collections.unmodifiableSet(groupTombstoneDeleted);
    }

    public Map<String, WorkerCleanTarget> getWorkerCleanTargets() {
        return Collections.unmodifiableMap(workerCleanTargets);
    }

    public Set<String> getWorkerCleanedTargets() {
        return Collections.unmodifiableSet(workerCleanedTargets);
    }

    public long getWaitDeadlineMs() {
        return waitDeadlineMs;
    }

    public long getNextDeleteAtMs() {
        return nextDeleteAtMs;
    }

    public String getPipelineCommitId() {
        return pipelineCommitId;
    }

    public boolean isSavepointHandoverRequired() {
        return savepointHandoverRequired;
    }

    public boolean isSavepointHandoverDone() {
        return savepointHandoverDone;
    }

    public String getSavepointId() {
        return savepointId;
    }

    public byte[] getInheritedBaselineBlob() {
        return inheritedBaselineBlob == null
                ? null
                : Arrays.copyOf(inheritedBaselineBlob, inheritedBaselineBlob.length);
    }

    public MetricsQuality getInheritedBaselineQuality() {
        return inheritedBaselineQuality;
    }

    public String getInheritedBaselineReason() {
        return inheritedBaselineReason;
    }

    public long getVersion() {
        return version;
    }

    void recordAuthorizedAttempt(
            TaskGroupLocation location,
            int attemptSeq,
            long executionId,
            long deadlineMs,
            String targetMemberUuid) {
        this.expectedGroups.add(location);
        this.dispatchAuthorized = true;
        int prevMax = this.groupMaxAttemptSeq.getOrDefault(location, 0);
        if (attemptSeq > prevMax) {
            this.groupMaxAttemptSeq.put(location, attemptSeq);
        }
        this.groupReclaimCursor.putIfAbsent(location, 1);
        long prevDeadline = this.groupMaxDeadlineMs.getOrDefault(location, 0L);
        if (deadlineMs > prevDeadline) {
            this.groupMaxDeadlineMs.put(location, deadlineMs);
        }
        if (targetMemberUuid != null) {
            String key = WorkerCleanTarget.targetKey(location, attemptSeq, executionId);
            this.workerCleanTargets.putIfAbsent(
                    key,
                    new WorkerCleanTarget(
                            location, attemptSeq, executionId, targetMemberUuid, deadlineMs));
        }
        this.version++;
    }

    /** Retire exactly the acknowledged attempt together with its contiguous cursor step. */
    void retirePredecessor(String key) {
        workerCleanTargets.remove(key);
        workerCleanedTargets.remove(key);
    }

    void advanceReclaimCursor(TaskGroupLocation location, int newCursor) {
        int current = this.groupReclaimCursor.getOrDefault(location, 1);
        if (newCursor > current) {
            this.groupReclaimCursor.put(location, newCursor);
            this.version++;
        }
    }

    /** Move a failed target behind the others so it cannot consume each pass's RPC budget. */
    void rotateWorkerCleanupTarget(String targetKey) {
        WorkerCleanTarget target = workerCleanTargets.remove(targetKey);
        if (target != null) {
            workerCleanTargets.put(targetKey, target);
            version++;
        }
    }

    void markWorkerTargetCleaned(String targetKey) {
        if (targetKey != null && this.workerCleanedTargets.add(targetKey)) {
            this.version++;
        }
    }

    void markGroupTombstoneDeleted(TaskGroupLocation location) {
        if (this.groupTombstoneDeleted.add(location)) {
            this.version++;
        }
    }

    void setWaitDeadlineIfAbsent(long deadlineMs) {
        if (this.waitDeadlineMs <= 0L && deadlineMs > 0L) {
            this.waitDeadlineMs = deadlineMs;
            this.version++;
        }
    }

    void markSavepointHandoverRequired(String savepointId) {
        this.savepointHandoverRequired = true;
        if (savepointId != null) {
            this.savepointId = savepointId;
        }
        this.version++;
    }

    void markSavepointHandoverDone() {
        if (!this.savepointHandoverDone) {
            this.savepointHandoverDone = true;
            this.version++;
        }
    }

    void setInheritedBaseline(byte[] blob, MetricsQuality quality, String reason) {
        if (this.inheritedBaselineBlob == null && blob != null) {
            this.inheritedBaselineBlob = Arrays.copyOf(blob, blob.length);
            this.inheritedBaselineQuality = quality;
            this.inheritedBaselineReason = reason;
            this.version++;
        }
    }

    void compactForCleanup(String pipelineStatus, String pipelineCommitId, long nextDeleteAtMs) {
        this.stage = Stage.CLEANUP_COMPACTED;
        this.createEligibilityClosed = true;
        if (pipelineStatus != null) {
            this.pipelineStatus = pipelineStatus;
        }
        if (pipelineCommitId != null) {
            this.pipelineCommitId = pipelineCommitId;
        }
        this.nextDeleteAtMs = nextDeleteAtMs;
        this.inheritedBaselineBlob = null;
        this.version++;
    }

    void deferNextDelete(long nextDeleteAtMs) {
        this.nextDeleteAtMs = Math.max(this.nextDeleteAtMs, nextDeleteAtMs);
        this.version++;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.PIPELINE_WORK_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(jobRunId);
        out.writeLong(jobId);
        out.writeInt(pipelineId);
        out.writeLong(manifestVersion);
        out.writeString(stage == null ? null : stage.name());
        out.writeString(pipelineStatus);
        out.writeBoolean(dispatchAuthorized);
        out.writeBoolean(createEligibilityClosed);
        out.writeInt(expectedGroups.size());
        for (TaskGroupLocation loc : expectedGroups) {
            out.writeObject(loc);
        }
        out.writeInt(groupMaxAttemptSeq.size());
        for (Map.Entry<TaskGroupLocation, Integer> e : groupMaxAttemptSeq.entrySet()) {
            out.writeObject(e.getKey());
            out.writeInt(e.getValue());
        }
        out.writeInt(groupReclaimCursor.size());
        for (Map.Entry<TaskGroupLocation, Integer> e : groupReclaimCursor.entrySet()) {
            out.writeObject(e.getKey());
            out.writeInt(e.getValue());
        }
        out.writeInt(groupMaxDeadlineMs.size());
        for (Map.Entry<TaskGroupLocation, Long> e : groupMaxDeadlineMs.entrySet()) {
            out.writeObject(e.getKey());
            out.writeLong(e.getValue());
        }
        out.writeInt(groupTombstoneDeleted.size());
        for (TaskGroupLocation loc : groupTombstoneDeleted) {
            out.writeObject(loc);
        }
        out.writeInt(workerCleanTargets.size());
        for (Map.Entry<String, WorkerCleanTarget> e : workerCleanTargets.entrySet()) {
            WorkerCleanTarget t = e.getValue();
            out.writeString(e.getKey());
            out.writeObject(t.getLocation());
            out.writeInt(t.getAttemptSeq());
            out.writeLong(t.getExecutionId());
            out.writeString(t.getMemberUuid());
            out.writeLong(t.getCreateDeadlineMs());
        }
        out.writeInt(workerCleanedTargets.size());
        for (String key : workerCleanedTargets) {
            out.writeString(key);
        }
        out.writeLong(waitDeadlineMs);
        out.writeLong(nextDeleteAtMs);
        out.writeString(pipelineCommitId);
        out.writeBoolean(savepointHandoverRequired);
        out.writeBoolean(savepointHandoverDone);
        out.writeString(savepointId);
        out.writeByteArray(inheritedBaselineBlob);
        out.writeString(inheritedBaselineQuality == null ? null : inheritedBaselineQuality.name());
        out.writeString(inheritedBaselineReason);
        out.writeLong(version);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.jobRunId = in.readString();
        this.jobId = in.readLong();
        this.pipelineId = in.readInt();
        this.manifestVersion = in.readLong();
        String stageName = in.readString();
        this.stage = stageName == null ? Stage.ACTIVE_ARCHIVE : Stage.valueOf(stageName);
        this.pipelineStatus = in.readString();
        this.dispatchAuthorized = in.readBoolean();
        this.createEligibilityClosed = in.readBoolean();
        int expSize = in.readInt();
        this.expectedGroups = new LinkedHashSet<>(expSize);
        for (int i = 0; i < expSize; i++) {
            this.expectedGroups.add(in.readObject());
        }
        int maxSize = in.readInt();
        this.groupMaxAttemptSeq = new LinkedHashMap<>(maxSize);
        for (int i = 0; i < maxSize; i++) {
            this.groupMaxAttemptSeq.put(in.readObject(), in.readInt());
        }
        int curSize = in.readInt();
        this.groupReclaimCursor = new LinkedHashMap<>(curSize);
        for (int i = 0; i < curSize; i++) {
            this.groupReclaimCursor.put(in.readObject(), in.readInt());
        }
        int ddlSize = in.readInt();
        this.groupMaxDeadlineMs = new LinkedHashMap<>(ddlSize);
        for (int i = 0; i < ddlSize; i++) {
            this.groupMaxDeadlineMs.put(in.readObject(), in.readLong());
        }
        int tombSize = in.readInt();
        this.groupTombstoneDeleted = new LinkedHashSet<>(tombSize);
        for (int i = 0; i < tombSize; i++) {
            this.groupTombstoneDeleted.add(in.readObject());
        }
        int targetSize = in.readInt();
        this.workerCleanTargets = new LinkedHashMap<>(targetSize);
        for (int i = 0; i < targetSize; i++) {
            String key = in.readString();
            TaskGroupLocation loc = in.readObject();
            int seq = in.readInt();
            long execId = in.readLong();
            String uuid = in.readString();
            long ddl = in.readLong();
            this.workerCleanTargets.put(key, new WorkerCleanTarget(loc, seq, execId, uuid, ddl));
        }
        int cleanedSize = in.readInt();
        this.workerCleanedTargets = new LinkedHashSet<>(cleanedSize);
        for (int i = 0; i < cleanedSize; i++) {
            this.workerCleanedTargets.add(in.readString());
        }
        this.waitDeadlineMs = in.readLong();
        this.nextDeleteAtMs = in.readLong();
        this.pipelineCommitId = in.readString();
        this.savepointHandoverRequired = in.readBoolean();
        this.savepointHandoverDone = in.readBoolean();
        this.savepointId = in.readString();
        this.inheritedBaselineBlob = in.readByteArray();
        String qName = in.readString();
        this.inheritedBaselineQuality = qName == null ? null : MetricsQuality.valueOf(qName);
        this.inheritedBaselineReason = in.readString();
        this.version = in.readLong();
    }
}
