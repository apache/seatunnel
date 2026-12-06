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
import java.util.Objects;

/**
 * Unified partition-side {@link EntryProcessor} governing all atomic single-key operations on
 * {@link ExecutionReceiptRecord}: pre-creation ({@link Action#INIT}), terminal sample receipt
 * ({@link Action#ACCEPT_SAMPLE}), archival sealing ({@link Action#SEAL}), and post-handover
 * compaction or safe physical deletion ({@link Action#DELETE}).
 *
 * <p>For deadline-sensitive transitions ({@link Action#INIT} and physical {@link Action#DELETE}),
 * when {@code nowMs <= 0} (production default), the partition primary evaluates its own wall clock
 * at execution time and replicates that exact resolved timestamp to backup replicas via {@link
 * #getBackupProcessor()}, preventing delayed queued commands from reviving reclaimed keys after
 * {@code D + clockSkewMarginMs}.
 */
public class ExecutionReceiptEntryProcessor
        implements EntryProcessor<Object, Object, Object>, IdentifiedDataSerializable {

    /** Supported single-key receipt operations. */
    public enum Action {
        INIT,
        ACCEPT_SAMPLE,
        SEAL,
        DELETE
    }

    /** Outcome for {@link Action#INIT}. */
    public enum InitResult {
        CREATED,
        ALREADY_EXISTS,
        EXPIRED_DEADLINE,
        CONFLICT
    }

    /** Outcome for {@link Action#DELETE}. */
    public enum DeleteResult {
        DELETED,
        COMPACTED,
        ABSENT,
        NOT_DECIDED,
        DEADLINE_NOT_ELAPSED,
        VERSION_MISMATCH,
        CONFLICT
    }

    private Action action;
    private long executionId;
    private String memberUuid;
    private long createDeadlineMs;
    private long nowMs;
    private TerminalMetricsSummary summary;
    private String decisionNote;
    private long expectedVersion;
    private boolean compactOnly;
    private long clockSkewMarginMs;

    private transient long resolvedNowMs;
    private transient boolean mutated;

    /** Default constructor required by Hazelcast serialization. */
    public ExecutionReceiptEntryProcessor() {}

    /**
     * Pre-creates an execution receipt slot prior to worker dispatch. Pass {@code nowMs <= 0} in
     * production so the partition primary checks its own wall clock against {@code
     * createDeadlineMs}.
     */
    public static ExecutionReceiptEntryProcessor init(
            long executionId, String memberUuid, long createDeadlineMs, long nowMs) {
        ExecutionReceiptEntryProcessor p = new ExecutionReceiptEntryProcessor();
        p.action = Action.INIT;
        p.executionId = executionId;
        p.memberUuid = memberUuid;
        p.createDeadlineMs = createDeadlineMs;
        p.nowMs = nowMs;
        return p;
    }

    /** Accepts a worker terminal metrics summary into an open receipt. */
    public static ExecutionReceiptEntryProcessor acceptSample(
            long executionId, TerminalMetricsSummary summary) {
        ExecutionReceiptEntryProcessor p = new ExecutionReceiptEntryProcessor();
        p.action = Action.ACCEPT_SAMPLE;
        p.executionId = executionId;
        p.summary = summary;
        return p;
    }

    /** Atomically seals an open receipt to {@link ExecutionReceiptRecord.Phase#DECIDED}. */
    public static ExecutionReceiptEntryProcessor seal(
            long executionId,
            TerminalMetricsSummary backupFallback,
            long decidedAtMs,
            String decisionNote) {
        ExecutionReceiptEntryProcessor p = new ExecutionReceiptEntryProcessor();
        p.action = Action.SEAL;
        p.executionId = executionId;
        p.summary = backupFallback;
        p.nowMs = decidedAtMs;
        p.decisionNote = decisionNote;
        return p;
    }

    /**
     * Compacts payload bytes ({@code compactOnly == true}) or physically deletes a decided receipt
     * once {@code effectiveNowMs >= createDeadlineMs + clockSkewMarginMs}. Pass {@code nowMs <= 0}
     * in production so the partition primary checks its own wall clock.
     */
    public static ExecutionReceiptEntryProcessor delete(
            long executionId,
            long expectedVersion,
            boolean compactOnly,
            long nowMs,
            long clockSkewMarginMs) {
        ExecutionReceiptEntryProcessor p = new ExecutionReceiptEntryProcessor();
        p.action = Action.DELETE;
        p.executionId = executionId;
        p.expectedVersion = expectedVersion;
        p.compactOnly = compactOnly;
        p.nowMs = nowMs;
        p.clockSkewMarginMs = clockSkewMarginMs;
        return p;
    }

    @Override
    public Object process(Map.Entry<Object, Object> entry) {
        this.mutated = false;
        this.resolvedNowMs = nowMs > 0L ? nowMs : System.currentTimeMillis();
        switch (action) {
            case INIT:
                return processInit(entry);
            case ACCEPT_SAMPLE:
                return processAcceptSample(entry);
            case SEAL:
                return processSeal(entry);
            case DELETE:
                return processDelete(entry);
            default:
                return null;
        }
    }

    @Override
    public EntryProcessor<Object, Object, Object> getBackupProcessor() {
        if (!mutated) {
            return null;
        }
        ExecutionReceiptEntryProcessor backup = new ExecutionReceiptEntryProcessor();
        backup.action = this.action;
        backup.executionId = this.executionId;
        backup.memberUuid = this.memberUuid;
        backup.createDeadlineMs = this.createDeadlineMs;
        backup.nowMs = this.resolvedNowMs;
        backup.summary = this.summary;
        backup.decisionNote = this.decisionNote;
        backup.expectedVersion = this.expectedVersion;
        backup.compactOnly = this.compactOnly;
        backup.clockSkewMarginMs = this.clockSkewMarginMs;
        return backup;
    }

    private InitResult processInit(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj != null) {
            if (!(existingObj instanceof ExecutionReceiptRecord)) {
                return InitResult.CONFLICT;
            }
            ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
            if (existing.getExecutionId() != executionId) {
                return InitResult.CONFLICT;
            }
            return InitResult.ALREADY_EXISTS;
        }
        if (createDeadlineMs > 0L && resolvedNowMs > createDeadlineMs) {
            return InitResult.EXPIRED_DEADLINE;
        }
        entry.setValue(new ExecutionReceiptRecord(executionId, memberUuid, createDeadlineMs));
        mutated = true;
        return InitResult.CREATED;
    }

    private TaskStatusAckResponse.SampleAck processAcceptSample(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj == null) {
            return TaskStatusAckResponse.SampleAck.STALE_EXECUTION;
        }
        if (!(existingObj instanceof ExecutionReceiptRecord)) {
            return TaskStatusAckResponse.SampleAck.CONFLICT;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (existing.getExecutionId() != executionId) {
            return TaskStatusAckResponse.SampleAck.CONFLICT;
        }
        String incomingFingerprint = summary == null ? null : summary.getContentFingerprint();
        if (existing.getAcceptedFingerprint() != null) {
            if (Objects.equals(existing.getAcceptedFingerprint(), incomingFingerprint)) {
                return TaskStatusAckResponse.SampleAck.ALREADY_RECORDED;
            }
            return TaskStatusAckResponse.SampleAck.CONFLICT;
        }
        if (existing.getPhase() != ExecutionReceiptRecord.Phase.OPEN) {
            return TaskStatusAckResponse.SampleAck.STALE_EXECUTION;
        }
        if (summary == null) {
            return TaskStatusAckResponse.SampleAck.CONFLICT;
        }
        entry.setValue(existing.withAcceptedSample(summary));
        mutated = true;
        return TaskStatusAckResponse.SampleAck.ACCEPTED;
    }

    private ExecutionReceiptRecord processSeal(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (!(existingObj instanceof ExecutionReceiptRecord)) {
            return null;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (executionId > 0L && existing.getExecutionId() != executionId) {
            return null;
        }
        if (existing.getPhase() != ExecutionReceiptRecord.Phase.OPEN) {
            return existing;
        }
        TerminalMetricsSummary selected;
        MetricsQuality selectedQuality;
        String note;
        if (existing.getTerminalSummary() != null) {
            selected = existing.getTerminalSummary();
            selectedQuality =
                    selected.getQuality() == null ? MetricsQuality.COMPLETE : selected.getQuality();
            note = decisionNote != null ? decisionNote : "terminal_sample";
        } else if (summary != null) {
            selected = summary;
            selectedQuality =
                    summary.getQuality() == MetricsQuality.PARTIAL
                            ? MetricsQuality.PARTIAL
                            : MetricsQuality.BACKUP;
            note = decisionNote != null ? decisionNote : "periodic_backup_fallback";
        } else {
            selected = null;
            selectedQuality = MetricsQuality.MISSING;
            note = decisionNote != null ? decisionNote : "no_sample_or_backup";
        }
        ExecutionReceiptRecord decided =
                existing.withDecision(selected, selectedQuality, resolvedNowMs, note);
        entry.setValue(decided);
        mutated = true;
        return decided;
    }

    private DeleteResult processDelete(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj == null) {
            return DeleteResult.ABSENT;
        }
        if (!(existingObj instanceof ExecutionReceiptRecord)) {
            return DeleteResult.CONFLICT;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (executionId > 0L && existing.getExecutionId() != executionId) {
            return DeleteResult.CONFLICT;
        }
        if (existing.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
            return DeleteResult.NOT_DECIDED;
        }
        if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
            return DeleteResult.VERSION_MISMATCH;
        }
        if (compactOnly) {
            if (existing.getPhase() == ExecutionReceiptRecord.Phase.COMPACTED) {
                return DeleteResult.COMPACTED;
            }
            entry.setValue(existing.compact());
            mutated = true;
            return DeleteResult.COMPACTED;
        }
        if (existing.getCreateDeadlineMs() > 0L
                && resolvedNowMs < existing.getCreateDeadlineMs() + clockSkewMarginMs) {
            return DeleteResult.DEADLINE_NOT_ELAPSED;
        }
        entry.setValue(null);
        mutated = true;
        return DeleteResult.DELETED;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.EXECUTION_RECEIPT_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeString(action == null ? null : action.name());
        out.writeLong(executionId);
        out.writeString(memberUuid);
        out.writeLong(createDeadlineMs);
        out.writeLong(nowMs);
        out.writeObject(summary);
        out.writeString(decisionNote);
        out.writeLong(expectedVersion);
        out.writeBoolean(compactOnly);
        out.writeLong(clockSkewMarginMs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        String actionName = in.readString();
        this.action = actionName == null ? null : Action.valueOf(actionName);
        this.executionId = in.readLong();
        this.memberUuid = in.readString();
        this.createDeadlineMs = in.readLong();
        this.nowMs = in.readLong();
        this.summary = in.readObject();
        this.decisionNote = in.readString();
        this.expectedVersion = in.readLong();
        this.compactOnly = in.readBoolean();
        this.clockSkewMarginMs = in.readLong();
    }
}
