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
import java.util.Objects;

/**
 * Durable per-attempt receipt record stored under {@link ExecutionReceiptKey}.
 *
 * <p>Arbitrates terminal sample delivery ({@code OPEN}) and archival input selection ({@code
 * DECIDED}) atomically on one partition key. The {@code executionId} is immutably bound at
 * pre-creation time; any operation presenting a different {@code executionId} for the same {@code
 * attemptSeq} receives {@link TaskStatusSampleAck#CONFLICT}.
 */
public class ExecutionReceiptRecord implements IdentifiedDataSerializable, Serializable {

    private static final long serialVersionUID = 1L;

    /** Lifecycle phases of an execution receipt record. */
    public enum Phase {
        /** Pre-created before worker dispatch; open to receive the execution's terminal sample. */
        OPEN,

        /** Archival input for this execution has been atomically selected and sealed. */
        DECIDED,

        /**
         * Payload body has been transferred to downstream history or successor group; only compact
         * deduplication credentials remain until deletion is safe.
         */
        COMPACTED
    }

    private long executionId;
    private String memberUuid;
    private long createDeadlineMs;
    private long version;
    private Phase phase;

    private String acceptedSampleId;
    private String acceptedFingerprint;
    private TerminalMetricsSummary terminalSummary;

    private TerminalMetricsSummary decidedSummary;
    private MetricsQuality decidedQuality;
    private long decidedAtMs;
    private String decisionNote;

    /** Default constructor required by Hazelcast serialization. */
    public ExecutionReceiptRecord() {}

    /**
     * Creates a new {@link Phase#OPEN} execution receipt record bound to an authorized deployment.
     *
     * @param executionId immutable execution identifier bound to this attemptSeq
     * @param memberUuid target worker member UUID
     * @param createDeadlineMs non-renewable creation deadline D from the deployment intent
     */
    public ExecutionReceiptRecord(long executionId, String memberUuid, long createDeadlineMs) {
        this.executionId = executionId;
        this.memberUuid = memberUuid;
        this.createDeadlineMs = createDeadlineMs;
        this.version = 1L;
        this.phase = Phase.OPEN;
    }

    /**
     * Creates a copy of this receipt with an accepted terminal sample while staying {@link
     * Phase#OPEN}.
     *
     * @param summary validated terminal summary
     * @return updated receipt record
     */
    public ExecutionReceiptRecord withAcceptedSample(TerminalMetricsSummary summary) {
        ExecutionReceiptRecord copy = copy();
        copy.acceptedSampleId = summary.getSampleId();
        copy.acceptedFingerprint = summary.getContentFingerprint();
        copy.terminalSummary = summary;
        copy.version = this.version + 1L;
        return copy;
    }

    /**
     * Transitions this receipt to {@link Phase#DECIDED} with the selected archival input.
     *
     * @param selectedSummary selected terminal or backup summary, or {@code null} when missing
     * @param selectedQuality final provenance classification for this attempt
     * @param decidedAtMs deterministic decision timestamp supplied by coordinator
     * @param note bounded diagnostic note explaining the decision source
     * @return sealed receipt record
     */
    public ExecutionReceiptRecord withDecision(
            TerminalMetricsSummary selectedSummary,
            MetricsQuality selectedQuality,
            long decidedAtMs,
            String note) {
        ExecutionReceiptRecord copy = copy();
        copy.phase = Phase.DECIDED;
        copy.decidedSummary = selectedSummary;
        copy.decidedQuality = selectedQuality;
        copy.decidedAtMs = decidedAtMs;
        copy.decisionNote = note;
        copy.version = this.version + 1L;
        return copy;
    }

    /**
     * Compacts this decided receipt after its payload has been safely transferred downstream,
     * preserving only the binding and deduplication credentials.
     *
     * @return compacted receipt record without large payload blobs
     */
    public ExecutionReceiptRecord compact() {
        ExecutionReceiptRecord copy = copy();
        copy.phase = Phase.COMPACTED;
        copy.terminalSummary = null;
        copy.decidedSummary = null;
        copy.version = this.version + 1L;
        return copy;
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

    public long getVersion() {
        return version;
    }

    public Phase getPhase() {
        return phase;
    }

    public String getAcceptedSampleId() {
        return acceptedSampleId;
    }

    public String getAcceptedFingerprint() {
        return acceptedFingerprint;
    }

    public TerminalMetricsSummary getTerminalSummary() {
        return terminalSummary;
    }

    public TerminalMetricsSummary getDecidedSummary() {
        return decidedSummary;
    }

    public MetricsQuality getDecidedQuality() {
        return decidedQuality;
    }

    public long getDecidedAtMs() {
        return decidedAtMs;
    }

    public String getDecisionNote() {
        return decisionNote;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.EXECUTION_RECEIPT_RECORD;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(executionId);
        out.writeString(memberUuid);
        out.writeLong(createDeadlineMs);
        out.writeLong(version);
        out.writeString(phase == null ? null : phase.name());
        out.writeString(acceptedSampleId);
        out.writeString(acceptedFingerprint);
        out.writeObject(terminalSummary);
        out.writeObject(decidedSummary);
        out.writeString(decidedQuality == null ? null : decidedQuality.name());
        out.writeLong(decidedAtMs);
        out.writeString(decisionNote);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.executionId = in.readLong();
        this.memberUuid = in.readString();
        this.createDeadlineMs = in.readLong();
        this.version = in.readLong();
        String phaseName = in.readString();
        this.phase = phaseName == null ? null : Phase.valueOf(phaseName);
        this.acceptedSampleId = in.readString();
        this.acceptedFingerprint = in.readString();
        this.terminalSummary = in.readObject();
        this.decidedSummary = in.readObject();
        String qualityName = in.readString();
        this.decidedQuality = qualityName == null ? null : MetricsQuality.valueOf(qualityName);
        this.decidedAtMs = in.readLong();
        this.decisionNote = in.readString();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ExecutionReceiptRecord that = (ExecutionReceiptRecord) o;
        return executionId == that.executionId
                && createDeadlineMs == that.createDeadlineMs
                && version == that.version
                && decidedAtMs == that.decidedAtMs
                && Objects.equals(memberUuid, that.memberUuid)
                && phase == that.phase
                && Objects.equals(acceptedSampleId, that.acceptedSampleId)
                && Objects.equals(acceptedFingerprint, that.acceptedFingerprint)
                && Objects.equals(terminalSummary, that.terminalSummary)
                && Objects.equals(decidedSummary, that.decidedSummary)
                && decidedQuality == that.decidedQuality
                && Objects.equals(decisionNote, that.decisionNote);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                executionId,
                memberUuid,
                createDeadlineMs,
                version,
                phase,
                acceptedSampleId,
                acceptedFingerprint,
                terminalSummary,
                decidedSummary,
                decidedQuality,
                decidedAtMs,
                decisionNote);
    }

    private ExecutionReceiptRecord copy() {
        ExecutionReceiptRecord copy = new ExecutionReceiptRecord();
        copy.executionId = this.executionId;
        copy.memberUuid = this.memberUuid;
        copy.createDeadlineMs = this.createDeadlineMs;
        copy.version = this.version;
        copy.phase = this.phase;
        copy.acceptedSampleId = this.acceptedSampleId;
        copy.acceptedFingerprint = this.acceptedFingerprint;
        copy.terminalSummary = this.terminalSummary;
        copy.decidedSummary = this.decidedSummary;
        copy.decidedQuality = this.decidedQuality;
        copy.decidedAtMs = this.decidedAtMs;
        copy.decisionNote = this.decisionNote;
        return copy;
    }
}
