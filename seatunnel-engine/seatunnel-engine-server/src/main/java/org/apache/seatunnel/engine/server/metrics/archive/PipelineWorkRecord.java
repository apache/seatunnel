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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Per-pipeline archive and cleanup work state {@code Work(jobRunId, pipelineId)}.
 *
 * <p>Implements both B-1 (per-group maximum authorized {@code attemptSeq} N and monotonic
 * sequential reclamation cursor starting at 1) and B-2 (compacting into {@link
 * Stage#CLEANUP_COMPACTED} with {@code nextDeleteAtMs} after {@code History} becomes {@code READY},
 * holding reclamation obligations until every receipt, worker target, and group tombstone has been
 * safely settled).
 */
public class PipelineWorkRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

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
    private Map<TaskGroupLocation, String> workerCleanTargets = new LinkedHashMap<>();
    private Set<TaskGroupLocation> workerCleanedGroups = new LinkedHashSet<>();
    private long waitDeadlineMs;
    private long nextDeleteAtMs;
    private String pipelineCommitId;
    private boolean savepointHandoverRequired;
    private boolean savepointHandoverDone;
    private long version;

    /** Default constructor required by Hazelcast serialization. */
    public PipelineWorkRecord() {}

    /**
     * Creates a new pipeline archive work record.
     *
     * @param jobRunId owning job run ID
     * @param jobId SeaTunnel job ID
     * @param pipelineId pipeline ID
     * @param manifestVersion parent run manifest version
     * @param expectedGroups expected task group locations for this pipeline
     * @param dispatchAuthorized whether first dispatch has been authorized for this pipeline
     * @param savepointHandoverRequired whether savepoint baseline handover is required before
     *     cleanup
     */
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

    /**
     * Creates a copy for atomic mutations inside entry processors.
     *
     * @return copy of this record
     */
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
        copy.workerCleanedGroups = new LinkedHashSet<>(this.workerCleanedGroups);
        copy.waitDeadlineMs = this.waitDeadlineMs;
        copy.nextDeleteAtMs = this.nextDeleteAtMs;
        copy.pipelineCommitId = this.pipelineCommitId;
        copy.savepointHandoverRequired = this.savepointHandoverRequired;
        copy.savepointHandoverDone = this.savepointHandoverDone;
        copy.version = this.version;
        return copy;
    }

    /**
     * Checks whether all B-1 and B-2 obligations for this work record are settled so it can be
     * physically deleted.
     *
     * @return {@code true} only when all receipts, worker targets, group tombstones, savepoint
     *     handover, and creation closure are complete
     */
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
            if (workerCleanTargets.containsKey(loc) && !workerCleanedGroups.contains(loc)) {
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

    public Map<TaskGroupLocation, String> getWorkerCleanTargets() {
        return Collections.unmodifiableMap(workerCleanTargets);
    }

    public Set<TaskGroupLocation> getWorkerCleanedGroups() {
        return Collections.unmodifiableSet(workerCleanedGroups);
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

    public long getVersion() {
        return version;
    }

    void recordAuthorizedAttempt(
            TaskGroupLocation location, int attemptSeq, long deadlineMs, String targetMemberUuid) {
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
            this.workerCleanTargets.put(location, targetMemberUuid);
        }
        this.version++;
    }

    void advanceReclaimCursor(TaskGroupLocation location, int newCursor) {
        int current = this.groupReclaimCursor.getOrDefault(location, 1);
        if (newCursor > current) {
            this.groupReclaimCursor.put(location, newCursor);
            this.version++;
        }
    }

    void markWorkerCleaned(TaskGroupLocation location) {
        if (this.workerCleanedGroups.add(location)) {
            this.version++;
        }
    }

    void markGroupTombstoneDeleted(TaskGroupLocation location) {
        if (this.groupTombstoneDeleted.add(location)) {
            this.version++;
        }
    }

    void markSavepointHandoverDone() {
        if (!this.savepointHandoverDone) {
            this.savepointHandoverDone = true;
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
        this.version++;
    }

    void updateNextDeleteAtMs(long nextDeleteAtMs) {
        this.nextDeleteAtMs = nextDeleteAtMs;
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
        for (Map.Entry<TaskGroupLocation, String> e : workerCleanTargets.entrySet()) {
            out.writeObject(e.getKey());
            out.writeString(e.getValue());
        }
        out.writeInt(workerCleanedGroups.size());
        for (TaskGroupLocation loc : workerCleanedGroups) {
            out.writeObject(loc);
        }
        out.writeLong(waitDeadlineMs);
        out.writeLong(nextDeleteAtMs);
        out.writeString(pipelineCommitId);
        out.writeBoolean(savepointHandoverRequired);
        out.writeBoolean(savepointHandoverDone);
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

        int egSize = in.readInt();
        this.expectedGroups = new LinkedHashSet<>(egSize);
        for (int i = 0; i < egSize; i++) {
            this.expectedGroups.add(in.readObject());
        }

        int maxSeqSize = in.readInt();
        this.groupMaxAttemptSeq = new LinkedHashMap<>(maxSeqSize);
        for (int i = 0; i < maxSeqSize; i++) {
            this.groupMaxAttemptSeq.put(in.readObject(), in.readInt());
        }

        int curSize = in.readInt();
        this.groupReclaimCursor = new LinkedHashMap<>(curSize);
        for (int i = 0; i < curSize; i++) {
            this.groupReclaimCursor.put(in.readObject(), in.readInt());
        }

        int maxDSize = in.readInt();
        this.groupMaxDeadlineMs = new LinkedHashMap<>(maxDSize);
        for (int i = 0; i < maxDSize; i++) {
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
            this.workerCleanTargets.put(in.readObject(), in.readString());
        }

        int cleanedSize = in.readInt();
        this.workerCleanedGroups = new LinkedHashSet<>(cleanedSize);
        for (int i = 0; i < cleanedSize; i++) {
            this.workerCleanedGroups.add(in.readObject());
        }

        this.waitDeadlineMs = in.readLong();
        this.nextDeleteAtMs = in.readLong();
        this.pipelineCommitId = in.readString();
        this.savepointHandoverRequired = in.readBoolean();
        this.savepointHandoverDone = in.readBoolean();
        this.version = in.readLong();
    }
}
