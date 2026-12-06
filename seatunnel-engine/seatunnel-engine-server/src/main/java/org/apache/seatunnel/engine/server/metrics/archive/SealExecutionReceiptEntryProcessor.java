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
 * Partition-side {@link EntryProcessor} that atomically transitions an {@link
 * ExecutionReceiptRecord} from {@link ExecutionReceiptRecord.Phase#OPEN} to {@link
 * ExecutionReceiptRecord.Phase#DECIDED}.
 *
 * <p>Prefers an already accepted terminal sample over the supplied backup fallback, records {@link
 * MetricsQuality#MISSING} when neither is available, and returns the existing immutable decision on
 * replays without re-sampling.
 */
public class SealExecutionReceiptEntryProcessor
        implements EntryProcessor<Object, Object, ExecutionReceiptRecord>,
                IdentifiedDataSerializable {

    private long expectedExecutionId;
    private TerminalMetricsSummary backupFallback;
    private long decidedAtMs;
    private String decisionNote;

    /** Default constructor required by Hazelcast serialization. */
    public SealExecutionReceiptEntryProcessor() {}

    /**
     * Creates a receipt sealing processor with deterministic decision metadata.
     *
     * @param expectedExecutionId authorized execution ID bound to this attemptSeq
     * @param backupFallback last confirmed periodic backup for this execution, or {@code null}
     * @param decidedAtMs deterministic decision timestamp applied on primary and backup
     * @param decisionNote optional diagnostic note for backup or missing fallbacks
     */
    public SealExecutionReceiptEntryProcessor(
            long expectedExecutionId,
            TerminalMetricsSummary backupFallback,
            long decidedAtMs,
            String decisionNote) {
        this.expectedExecutionId = expectedExecutionId;
        this.backupFallback = backupFallback;
        this.decidedAtMs = decidedAtMs;
        this.decisionNote = decisionNote;
    }

    @Override
    public ExecutionReceiptRecord process(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (!(existingObj instanceof ExecutionReceiptRecord)) {
            return null;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (existing.getExecutionId() != expectedExecutionId) {
            return null;
        }
        if (existing.getPhase() != ExecutionReceiptRecord.Phase.OPEN) {
            return existing;
        }
        TerminalMetricsSummary selected;
        MetricsQuality selectedQuality;
        String note = decisionNote;
        if (existing.getTerminalSummary() != null) {
            selected = existing.getTerminalSummary();
            selectedQuality =
                    selected.getQuality() == null ? MetricsQuality.COMPLETE : selected.getQuality();
            note = selected.getDegradationReason();
        } else if (backupFallback != null) {
            selected = backupFallback;
            selectedQuality =
                    backupFallback.getQuality() == MetricsQuality.PARTIAL
                            ? MetricsQuality.PARTIAL
                            : MetricsQuality.BACKUP;
        } else {
            selected = null;
            selectedQuality = MetricsQuality.MISSING;
        }
        ExecutionReceiptRecord decided =
                existing.withDecision(selected, selectedQuality, decidedAtMs, note);
        entry.setValue(decided);
        return decided;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.SEAL_EXECUTION_RECEIPT_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(expectedExecutionId);
        out.writeObject(backupFallback);
        out.writeLong(decidedAtMs);
        out.writeString(decisionNote);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.expectedExecutionId = in.readLong();
        this.backupFallback = in.readObject();
        this.decidedAtMs = in.readLong();
        this.decisionNote = in.readString();
    }
}
