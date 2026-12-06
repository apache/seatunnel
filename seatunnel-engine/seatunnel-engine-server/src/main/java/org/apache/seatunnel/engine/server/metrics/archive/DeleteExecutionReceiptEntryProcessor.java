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
 * Partition-side {@link EntryProcessor} that conditionally deletes or compacts a sealed {@link
 * ExecutionReceiptRecord} during B-1 sequential cursor reclamation.
 *
 * <p>Requires matching {@code executionId}, expected record version, closed phase ({@link
 * ExecutionReceiptRecord.Phase#DECIDED} or {@link ExecutionReceiptRecord.Phase#COMPACTED}), and
 * safety of the creation deadline before physically removing the key.
 */
public class DeleteExecutionReceiptEntryProcessor
        implements EntryProcessor<Object, Object, DeleteExecutionReceiptEntryProcessor.Result>,
                IdentifiedDataSerializable {

    /** Outcome of a conditional receipt compaction or deletion attempt. */
    public enum Result {
        DELETED,
        COMPACTED,
        ABSENT,
        NOT_CLOSED,
        DEADLINE_NOT_ELAPSED,
        VERSION_MISMATCH,
        CONFLICT
    }

    private long expectedExecutionId;
    private long expectedVersion;
    private boolean compactOnly;
    private long safeNowMs;
    private long clockSkewMarginMs;

    /** Default constructor required by Hazelcast serialization. */
    public DeleteExecutionReceiptEntryProcessor() {}

    /**
     * Creates a conditional receipt reclamation processor.
     *
     * @param expectedExecutionId immutable execution ID bound to the receipt
     * @param expectedVersion expected record version observed before reclamation
     * @param compactOnly {@code true} to compact payload while keeping dedup credentials; {@code
     *     false} to delete the key physically
     * @param safeNowMs deterministic current time used to check {@code createDeadlineMs +
     *     clockSkewMarginMs}
     * @param clockSkewMarginMs configured cluster clock skew safety margin
     */
    public DeleteExecutionReceiptEntryProcessor(
            long expectedExecutionId,
            long expectedVersion,
            boolean compactOnly,
            long safeNowMs,
            long clockSkewMarginMs) {
        this.expectedExecutionId = expectedExecutionId;
        this.expectedVersion = expectedVersion;
        this.compactOnly = compactOnly;
        this.safeNowMs = safeNowMs;
        this.clockSkewMarginMs = clockSkewMarginMs;
    }

    @Override
    public Result process(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj == null) {
            return Result.ABSENT;
        }
        if (!(existingObj instanceof ExecutionReceiptRecord)) {
            return Result.CONFLICT;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (existing.getExecutionId() != expectedExecutionId) {
            return Result.CONFLICT;
        }
        if (existing.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
            return Result.NOT_CLOSED;
        }
        if (expectedVersion > 0L && existing.getVersion() != expectedVersion) {
            return Result.VERSION_MISMATCH;
        }
        if (compactOnly) {
            if (existing.getPhase() == ExecutionReceiptRecord.Phase.COMPACTED) {
                return Result.COMPACTED;
            }
            entry.setValue(existing.compact());
            return Result.COMPACTED;
        }
        if (existing.getCreateDeadlineMs() > 0L
                && safeNowMs < existing.getCreateDeadlineMs() + Math.max(0L, clockSkewMarginMs)) {
            return Result.DEADLINE_NOT_ELAPSED;
        }
        entry.setValue(null);
        return Result.DELETED;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.DELETE_EXECUTION_RECEIPT_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(expectedExecutionId);
        out.writeLong(expectedVersion);
        out.writeBoolean(compactOnly);
        out.writeLong(safeNowMs);
        out.writeLong(clockSkewMarginMs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.expectedExecutionId = in.readLong();
        this.expectedVersion = in.readLong();
        this.compactOnly = in.readBoolean();
        this.safeNowMs = in.readLong();
        this.clockSkewMarginMs = in.readLong();
    }
}
