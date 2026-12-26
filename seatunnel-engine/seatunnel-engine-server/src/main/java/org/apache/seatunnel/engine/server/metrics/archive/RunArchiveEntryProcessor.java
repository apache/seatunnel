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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Partition-side {@link EntryProcessor} governing atomic state transitions on {@link
 * RunArchiveRecord}.
 *
 * <p>First-dispatch authorization and closing new dispatches serialize on the same run key so
 * failover or pending-cancel races produce one authoritative decision across primary and backup.
 */
public class RunArchiveEntryProcessor
        implements EntryProcessor<String, RunArchiveRecord, RunArchiveEntryProcessor.Outcome>,
                IdentifiedDataSerializable {

    /** Supported atomic operations on a run manifest. */
    public enum Action {
        REGISTER_RUN,
        AUTHORIZE_PIPELINE_DISPATCH,
        MARK_TERMINAL,
        PUBLISH_JOB_COMMIT,
        MARK_EXPIRED,
        MARK_EXPIRED_CLEANUP_DONE,
        DELETE_IF_EXPIRED,
        MARK_LEGACY_PROJECTION_DONE,
        SET_CHECKPOINT_DISPOSAL
    }

    /** Result codes returned by run manifest transitions. */
    public enum Outcome {
        APPLIED,
        ALREADY_APPLIED,
        ABSENT,
        DISPATCH_CLOSED,
        EXPIRED,
        VERSION_MISMATCH,
        CONFLICT
    }

    private Action action;
    private long jobId;
    private List<Integer> expectedPipelineIds;
    private long manifestVersion;
    private int pipelineId;
    private String terminalJobStatus;
    private long terminalAtMs;
    private long waitBudgetDeadlineMs;
    private long webDeadlineMs;
    private long engineExpireAtMs;
    private long nextActionAtMs;
    private long nowMs;
    private long expectedVersion;
    private String jobCommitId;
    private String savepointId;

    /** Default constructor required by Hazelcast serialization. */
    public RunArchiveEntryProcessor() {}

    /**
     * Builds an idempotent registration processor for a new job run.
     *
     * @param jobId SeaTunnel job identifier
     * @param expectedPipelineIds expected pipeline identifiers in the physical plan
     * @param manifestVersion manifest version
     * @param savepointId optional savepoint identifier
     * @return configured entry processor
     */
    public static RunArchiveEntryProcessor registerRun(
            long jobId,
            List<Integer> expectedPipelineIds,
            long manifestVersion,
            String savepointId) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.REGISTER_RUN;
        p.jobId = jobId;
        p.expectedPipelineIds =
                expectedPipelineIds == null
                        ? new ArrayList<>()
                        : new ArrayList<>(expectedPipelineIds);
        p.manifestVersion = manifestVersion;
        p.savepointId = savepointId;
        return p;
    }

    /**
     * Builds a processor that atomically authorizes first dispatch for a pipeline while the run is
     * still open.
     *
     * @param pipelineId pipeline identifier to authorize
     * @return configured entry processor
     */
    public static RunArchiveEntryProcessor authorizePipelineDispatch(int pipelineId) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.AUTHORIZE_PIPELINE_DISPATCH;
        p.pipelineId = pipelineId;
        return p;
    }

    /**
     * Builds a processor that records business terminal state, closes new dispatches, and freezes
     * the {@code T < B < W < H} deadlines without ever extending previously fixed deadlines.
     *
     * @param terminalJobStatus business terminal job status name
     * @param terminalAtMs terminal timestamp T
     * @param waitBudgetDeadlineMs wait budget cutoff B
     * @param webDeadlineMs Web final pull cutoff W
     * @param engineExpireAtMs Engine readability cutoff H
     * @param nextActionAtMs next scheduled background scan timestamp
     * @param savepointId optional savepoint identifier
     * @return configured entry processor
     */
    public static RunArchiveEntryProcessor markTerminal(
            String terminalJobStatus,
            long terminalAtMs,
            long waitBudgetDeadlineMs,
            long webDeadlineMs,
            long engineExpireAtMs,
            long nextActionAtMs,
            String savepointId) {
        if (!(terminalAtMs < waitBudgetDeadlineMs
                && waitBudgetDeadlineMs < webDeadlineMs
                && webDeadlineMs < engineExpireAtMs)) {
            throw new IllegalArgumentException(
                    "Deadlines must strictly satisfy T < B < W < H: T="
                            + terminalAtMs
                            + ", B="
                            + waitBudgetDeadlineMs
                            + ", W="
                            + webDeadlineMs
                            + ", H="
                            + engineExpireAtMs);
        }
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.MARK_TERMINAL;
        p.terminalJobStatus = terminalJobStatus;
        p.terminalAtMs = terminalAtMs;
        p.waitBudgetDeadlineMs = waitBudgetDeadlineMs;
        p.webDeadlineMs = webDeadlineMs;
        p.engineExpireAtMs = engineExpireAtMs;
        p.nextActionAtMs = nextActionAtMs;
        p.savepointId = savepointId;
        return p;
    }

    /**
     * Builds a processor that conditionally publishes the single job-wide {@code jobCommitId}.
     *
     * @param expectedVersion expected run record version
     * @param jobCommitId deterministic job commit identifier
     * @param nowMs deterministic current time checked against H
     * @param nextActionAtMs next scan time (typically H)
     * @return configured entry processor
     */
    public static RunArchiveEntryProcessor publishJobCommit(
            long expectedVersion, String jobCommitId, long nowMs, long nextActionAtMs) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.PUBLISH_JOB_COMMIT;
        p.expectedVersion = expectedVersion;
        p.jobCommitId = jobCommitId;
        p.nowMs = nowMs;
        p.nextActionAtMs = nextActionAtMs;
        return p;
    }

    /**
     * Builds a processor that marks the run expired once H has elapsed.
     *
     * @param nowMs deterministic current time checked against H
     * @param nextActionAtMs next cleanup scan timestamp
     * @return configured entry processor
     */
    public static RunArchiveEntryProcessor markExpired(long nowMs, long nextActionAtMs) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.MARK_EXPIRED;
        p.nowMs = nowMs;
        p.nextActionAtMs = nextActionAtMs;
        return p;
    }

    public static RunArchiveEntryProcessor markExpiredCleanupDone(long deleteAfterMs) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.MARK_EXPIRED_CLEANUP_DONE;
        p.nextActionAtMs = deleteAfterMs;
        return p;
    }

    public static RunArchiveEntryProcessor deleteIfExpired(long expectedVersion, long nowMs) {
        RunArchiveEntryProcessor p = new RunArchiveEntryProcessor();
        p.action = Action.DELETE_IF_EXPIRED;
        p.expectedVersion = expectedVersion;
        p.nowMs = nowMs;
        return p;
    }

    /** Settles only the projection of the exact published job commit. */
    public static RunArchiveEntryProcessor markLegacyProjectionDone(String jobCommitId) {
        RunArchiveEntryProcessor processor = new RunArchiveEntryProcessor();
        processor.action = Action.MARK_LEGACY_PROJECTION_DONE;
        processor.jobCommitId = jobCommitId;
        return processor;
    }

    /** Persists the storage authority for retry, or clears it when disposal is settled. */
    public static RunArchiveEntryProcessor setCheckpointDisposal(String authority) {
        RunArchiveEntryProcessor processor = new RunArchiveEntryProcessor();
        processor.action = Action.SET_CHECKPOINT_DISPOSAL;
        processor.savepointId = authority;
        return processor;
    }

    /** Close only a failed registration that still has no dispatch authorization. */
    public static RunArchiveEntryProcessor abortRegistration(long version, long now) {
        RunArchiveEntryProcessor p =
                markTerminal("FAILED", now, now + 1, now + 2, now + 3, now + 3, null);
        p.expectedVersion = version;
        return p;
    }

    @Override
    public Outcome process(Map.Entry<String, RunArchiveRecord> entry) {
        RunArchiveRecord existing = entry.getValue();
        switch (action) {
            case REGISTER_RUN:
                if (existing != null) {
                    if (existing.getJobId() != jobId
                            || existing.getManifestVersion() != manifestVersion) {
                        return Outcome.CONFLICT;
                    }
                    return Outcome.ALREADY_APPLIED;
                }
                entry.setValue(
                        new RunArchiveRecord(
                                entry.getKey(),
                                jobId,
                                expectedPipelineIds,
                                manifestVersion,
                                savepointId));
                return Outcome.APPLIED;

            case AUTHORIZE_PIPELINE_DISPATCH:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.EXPIRED) {
                    return Outcome.EXPIRED;
                }
                if (existing.isDispatchClosed()
                        || existing.getStatus() != RunArchiveRecord.Status.ACTIVE) {
                    return Outcome.DISPATCH_CLOSED;
                }
                if (!existing.getExpectedPipelineIds().contains(pipelineId)) {
                    return Outcome.CONFLICT;
                }
                if (existing.isPipelineAuthorized(pipelineId)) {
                    return Outcome.ALREADY_APPLIED;
                }
                RunArchiveRecord authorized = existing.copy();
                authorized.markPipelineAuthorized(pipelineId);
                entry.setValue(authorized);
                return Outcome.APPLIED;

            case MARK_TERMINAL:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.EXPIRED) {
                    return Outcome.EXPIRED;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.PENDING_COMMIT
                        || existing.getStatus() == RunArchiveRecord.Status.READY) {
                    // Replays never extend already frozen deadlines.
                    return Outcome.ALREADY_APPLIED;
                }
                if (expectedVersion > 0L
                        && (existing.getVersion() != expectedVersion
                                || !existing.isUndispatched())) {
                    return Outcome.VERSION_MISMATCH;
                }
                RunArchiveRecord terminal = existing.copy();
                terminal.markTerminal(
                        terminalJobStatus,
                        terminalAtMs,
                        waitBudgetDeadlineMs,
                        webDeadlineMs,
                        engineExpireAtMs,
                        nextActionAtMs,
                        savepointId);
                entry.setValue(terminal);
                return Outcome.APPLIED;

            case PUBLISH_JOB_COMMIT:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.EXPIRED) {
                    return Outcome.EXPIRED;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.READY) {
                    return Objects.equals(existing.getJobCommitId(), jobCommitId)
                            ? Outcome.ALREADY_APPLIED
                            : Outcome.CONFLICT;
                }
                if (existing.getStatus() != RunArchiveRecord.Status.PENDING_COMMIT) {
                    return Outcome.CONFLICT;
                }
                if (existing.getEngineExpireAtMs() > 0L
                        && nowMs >= existing.getEngineExpireAtMs()) {
                    return Outcome.EXPIRED;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                RunArchiveRecord ready = existing.copy();
                ready.publishJobCommit(jobCommitId, nextActionAtMs);
                entry.setValue(ready);
                return Outcome.APPLIED;

            case MARK_LEGACY_PROJECTION_DONE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() != RunArchiveRecord.Status.READY
                        || !Objects.equals(existing.getJobCommitId(), jobCommitId)) {
                    return Outcome.CONFLICT;
                }
                if (existing.isLegacyProjectionDone()) {
                    return Outcome.ALREADY_APPLIED;
                }
                RunArchiveRecord projected = existing.copy();
                projected.markLegacyProjectionDone();
                entry.setValue(projected);
                return Outcome.APPLIED;

            case SET_CHECKPOINT_DISPOSAL:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.ACTIVE) {
                    return Outcome.CONFLICT;
                }
                if (Objects.equals(existing.getCheckpointDisposalAuthority(), savepointId)) {
                    return Outcome.ALREADY_APPLIED;
                }
                RunArchiveRecord disposal = existing.copy();
                disposal.setCheckpointDisposalAuthority(savepointId);
                entry.setValue(disposal);
                return Outcome.APPLIED;

            case MARK_EXPIRED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() == RunArchiveRecord.Status.EXPIRED) {
                    return Outcome.ALREADY_APPLIED;
                }
                if (existing.getEngineExpireAtMs() > 0L && nowMs < existing.getEngineExpireAtMs()) {
                    return Outcome.VERSION_MISMATCH;
                }
                RunArchiveRecord expired = existing.copy();
                expired.markExpired(nowMs, nextActionAtMs);
                entry.setValue(expired);
                return Outcome.APPLIED;

            case MARK_EXPIRED_CLEANUP_DONE:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() != RunArchiveRecord.Status.EXPIRED) {
                    return Outcome.CONFLICT;
                }
                if (existing.isExpiredCleanupDone()) {
                    return Outcome.ALREADY_APPLIED;
                }
                RunArchiveRecord done = existing.copy();
                done.markExpiredCleanupDone(nextActionAtMs);
                entry.setValue(done);
                return Outcome.APPLIED;

            case DELETE_IF_EXPIRED:
                if (existing == null) {
                    return Outcome.ABSENT;
                }
                if (existing.getStatus() != RunArchiveRecord.Status.EXPIRED
                        || !existing.isExpiredCleanupDone()) {
                    return Outcome.CONFLICT;
                }
                if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
                    return Outcome.VERSION_MISMATCH;
                }
                if (existing.getNextActionAtMs() > 0L && nowMs < existing.getNextActionAtMs()) {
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
        return TaskDataSerializerHook.RUN_ARCHIVE_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeLong(jobId);
        int size = expectedPipelineIds == null ? 0 : expectedPipelineIds.size();
        out.writeInt(size);
        if (expectedPipelineIds != null) {
            for (Integer pid : expectedPipelineIds) {
                out.writeInt(pid);
            }
        }
        out.writeLong(manifestVersion);
        out.writeInt(pipelineId);
        out.writeString(terminalJobStatus);
        out.writeLong(terminalAtMs);
        out.writeLong(waitBudgetDeadlineMs);
        out.writeLong(webDeadlineMs);
        out.writeLong(engineExpireAtMs);
        out.writeLong(nextActionAtMs);
        out.writeLong(nowMs);
        out.writeLong(expectedVersion);
        out.writeString(jobCommitId);
        out.writeString(savepointId);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.jobId = in.readLong();
        int size = in.readInt();
        this.expectedPipelineIds = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            this.expectedPipelineIds.add(in.readInt());
        }
        this.manifestVersion = in.readLong();
        this.pipelineId = in.readInt();
        this.terminalJobStatus = in.readString();
        this.terminalAtMs = in.readLong();
        this.waitBudgetDeadlineMs = in.readLong();
        this.webDeadlineMs = in.readLong();
        this.engineExpireAtMs = in.readLong();
        this.nextActionAtMs = in.readLong();
        this.nowMs = in.readLong();
        this.expectedVersion = in.readLong();
        this.jobCommitId = in.readString();
        this.savepointId = in.readString();
    }
}
