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

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Authoritative job-run manifest stored in {@code Constant.IMAP_METRICS_RUN_ARCHIVE} keyed by
 * {@code jobRunId}.
 *
 * <p>Unifies single-pipeline (commercial) and multi-pipeline (WT) jobs under a fixed expected
 * pipeline list, tracks per-pipeline first-dispatch authorization and job-level dispatch closure on
 * the same key, anchors the {@code T < B < W < H} time boundaries, and publishes the single
 * job-wide {@code jobCommitId} once every expected pipeline history is {@code READY}.
 */
public class RunArchiveRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Lifecycle state of a job-run archive manifest. */
    public enum Status {
        ACTIVE,
        PENDING_COMMIT,
        READY,
        EXPIRED
    }

    private String jobRunId;
    private long jobId;
    private List<Integer> expectedPipelineIds = new ArrayList<>();
    private long manifestVersion;
    private Map<Integer, Boolean> authorizedPipelines = new LinkedHashMap<>();
    private boolean dispatchClosed;
    private Status status = Status.ACTIVE;
    private String terminalJobStatus;
    private long terminalAtMs;
    private long waitBudgetDeadlineMs;
    private long webDeadlineMs;
    private long engineExpireAtMs;
    private long nextActionAtMs;
    private String jobCommitId;
    private String savepointId;
    private boolean expiredCleanupDone;
    private long expiredAtMs;
    private long version;

    /** Remains false between publishing READY and settling the compatible history write. */
    private boolean legacyProjectionDone;

    /** Terminal checkpoint deletion remains replayable independently of caller cleanup. */
    private String checkpointDisposalAuthority;

    /** Default constructor required by Hazelcast serialization. */
    public RunArchiveRecord() {}

    /**
     * Creates a new active run archive manifest.
     *
     * @param jobRunId unique run identifier
     * @param jobId SeaTunnel job identifier
     * @param expectedPipelineIds sorted expected pipeline identifiers
     * @param manifestVersion manifest version monotonically assigned at registration
     * @param savepointId optional savepoint identifier if started/stopped with savepoint
     */
    public RunArchiveRecord(
            String jobRunId,
            long jobId,
            List<Integer> expectedPipelineIds,
            long manifestVersion,
            String savepointId) {
        this.jobRunId = jobRunId;
        this.jobId = jobId;
        List<Integer> sorted =
                expectedPipelineIds == null
                        ? new ArrayList<>()
                        : new ArrayList<>(expectedPipelineIds);
        Collections.sort(sorted);
        this.expectedPipelineIds = sorted;
        this.manifestVersion = manifestVersion;
        for (Integer pid : sorted) {
            this.authorizedPipelines.put(pid, Boolean.FALSE);
        }
        this.dispatchClosed = false;
        this.status = Status.ACTIVE;
        this.savepointId = savepointId;
        this.version = 1L;
    }

    /**
     * Creates a shallow copy suitable for immutable state transitions inside entry processors.
     *
     * @return mutable copy with incremented version not yet applied
     */
    public RunArchiveRecord copy() {
        RunArchiveRecord copy = new RunArchiveRecord();
        copy.jobRunId = this.jobRunId;
        copy.jobId = this.jobId;
        copy.expectedPipelineIds = new ArrayList<>(this.expectedPipelineIds);
        copy.manifestVersion = this.manifestVersion;
        copy.authorizedPipelines = new LinkedHashMap<>(this.authorizedPipelines);
        copy.dispatchClosed = this.dispatchClosed;
        copy.status = this.status;
        copy.terminalJobStatus = this.terminalJobStatus;
        copy.terminalAtMs = this.terminalAtMs;
        copy.waitBudgetDeadlineMs = this.waitBudgetDeadlineMs;
        copy.webDeadlineMs = this.webDeadlineMs;
        copy.engineExpireAtMs = this.engineExpireAtMs;
        copy.nextActionAtMs = this.nextActionAtMs;
        copy.jobCommitId = this.jobCommitId;
        copy.savepointId = this.savepointId;
        copy.expiredCleanupDone = this.expiredCleanupDone;
        copy.expiredAtMs = this.expiredAtMs;
        copy.version = this.version;
        copy.legacyProjectionDone = this.legacyProjectionDone;
        copy.checkpointDisposalAuthority = this.checkpointDisposalAuthority;
        return copy;
    }

    public String getJobRunId() {
        return jobRunId;
    }

    /** A candidate only. The current JobInfo must also be absent or owned by another run. */
    public boolean isUndispatched() {
        return status == Status.ACTIVE
                && !dispatchClosed
                && !authorizedPipelines.containsValue(Boolean.TRUE);
    }

    public long getJobId() {
        return jobId;
    }

    public List<Integer> getExpectedPipelineIds() {
        return Collections.unmodifiableList(expectedPipelineIds);
    }

    public long getManifestVersion() {
        return manifestVersion;
    }

    public Map<Integer, Boolean> getAuthorizedPipelines() {
        return Collections.unmodifiableMap(authorizedPipelines);
    }

    public boolean isPipelineAuthorized(int pipelineId) {
        return Boolean.TRUE.equals(authorizedPipelines.get(pipelineId));
    }

    public boolean isDispatchClosed() {
        return dispatchClosed;
    }

    public Status getStatus() {
        return status;
    }

    public String getTerminalJobStatus() {
        return terminalJobStatus;
    }

    public long getTerminalAtMs() {
        return terminalAtMs;
    }

    public long getWaitBudgetDeadlineMs() {
        return waitBudgetDeadlineMs;
    }

    public long getWebDeadlineMs() {
        return webDeadlineMs;
    }

    public long getEngineExpireAtMs() {
        return engineExpireAtMs;
    }

    public long getNextActionAtMs() {
        return nextActionAtMs;
    }

    public String getJobCommitId() {
        return jobCommitId;
    }

    public String getSavepointId() {
        return savepointId;
    }

    public boolean isExpiredCleanupDone() {
        return expiredCleanupDone;
    }

    public long getExpiredAtMs() {
        return expiredAtMs;
    }

    public String getCheckpointDisposalAuthority() {
        return checkpointDisposalAuthority;
    }

    public boolean isCheckpointDisposalPending() {
        return checkpointDisposalAuthority != null;
    }

    void setCheckpointDisposalAuthority(String authority) {
        this.checkpointDisposalAuthority = authority;
        version++;
    }

    public boolean isLegacyProjectionDone() {
        return legacyProjectionDone;
    }

    void markLegacyProjectionDone() {
        legacyProjectionDone = true;
        version++;
    }

    public long getVersion() {
        return version;
    }

    void markPipelineAuthorized(int pipelineId) {
        this.authorizedPipelines.put(pipelineId, Boolean.TRUE);
        this.version++;
    }

    void markTerminal(
            String terminalJobStatus,
            long terminalAtMs,
            long waitBudgetDeadlineMs,
            long webDeadlineMs,
            long engineExpireAtMs,
            long nextActionAtMs,
            String savepointId) {
        this.dispatchClosed = true;
        this.status = Status.PENDING_COMMIT;
        this.terminalJobStatus = terminalJobStatus;
        this.terminalAtMs = terminalAtMs;
        this.waitBudgetDeadlineMs = waitBudgetDeadlineMs;
        this.webDeadlineMs = webDeadlineMs;
        this.engineExpireAtMs = engineExpireAtMs;
        this.nextActionAtMs = nextActionAtMs;
        if (savepointId != null) {
            this.savepointId = savepointId;
        }
        this.version++;
    }

    void publishJobCommit(String jobCommitId, long nextActionAtMs) {
        this.jobCommitId = jobCommitId;
        this.status = Status.READY;
        this.nextActionAtMs = nextActionAtMs;
        this.version++;
    }

    void markExpired(long expiredAtMs, long nextActionAtMs) {
        this.dispatchClosed = true;
        this.status = Status.EXPIRED;
        if (this.expiredAtMs <= 0L) {
            this.expiredAtMs = expiredAtMs;
        }
        this.nextActionAtMs = nextActionAtMs;
        this.version++;
    }

    void markExpiredCleanupDone(long deleteAfterMs) {
        this.expiredCleanupDone = true;
        this.nextActionAtMs = Math.max(this.nextActionAtMs, deleteAfterMs);
        this.version++;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.RUN_ARCHIVE_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(jobRunId);
        out.writeLong(jobId);
        out.writeInt(expectedPipelineIds.size());
        for (Integer pid : expectedPipelineIds) {
            out.writeInt(pid);
        }
        out.writeLong(manifestVersion);
        out.writeInt(authorizedPipelines.size());
        for (Map.Entry<Integer, Boolean> e : authorizedPipelines.entrySet()) {
            out.writeInt(e.getKey());
            out.writeBoolean(Boolean.TRUE.equals(e.getValue()));
        }
        out.writeBoolean(dispatchClosed);
        out.writeString(status == null ? null : status.name());
        out.writeString(terminalJobStatus);
        out.writeLong(terminalAtMs);
        out.writeLong(waitBudgetDeadlineMs);
        out.writeLong(webDeadlineMs);
        out.writeLong(engineExpireAtMs);
        out.writeLong(nextActionAtMs);
        out.writeString(jobCommitId);
        out.writeString(savepointId);
        out.writeBoolean(expiredCleanupDone);
        out.writeLong(expiredAtMs);
        out.writeLong(version);
        out.writeBoolean(legacyProjectionDone);
        out.writeString(checkpointDisposalAuthority);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.jobRunId = in.readString();
        this.jobId = in.readLong();
        int pidSize = in.readInt();
        this.expectedPipelineIds = new ArrayList<>(pidSize);
        for (int i = 0; i < pidSize; i++) {
            this.expectedPipelineIds.add(in.readInt());
        }
        this.manifestVersion = in.readLong();
        int authSize = in.readInt();
        this.authorizedPipelines = new LinkedHashMap<>(authSize);
        for (int i = 0; i < authSize; i++) {
            this.authorizedPipelines.put(in.readInt(), in.readBoolean());
        }
        this.dispatchClosed = in.readBoolean();
        String statusName = in.readString();
        this.status = statusName == null ? Status.ACTIVE : Status.valueOf(statusName);
        this.terminalJobStatus = in.readString();
        this.terminalAtMs = in.readLong();
        this.waitBudgetDeadlineMs = in.readLong();
        this.webDeadlineMs = in.readLong();
        this.engineExpireAtMs = in.readLong();
        this.nextActionAtMs = in.readLong();
        this.jobCommitId = in.readString();
        this.savepointId = in.readString();
        this.expiredCleanupDone = in.readBoolean();
        this.expiredAtMs = in.readLong();
        this.version = in.readLong();
        this.legacyProjectionDone = in.readBoolean();
        this.checkpointDisposalAuthority = in.readString();
    }
}
