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
 * Partition-side {@link EntryProcessor} that records a worker's terminal metrics sample into a
 * pre-created {@link ExecutionReceiptRecord}.
 *
 * <p>Never creates a missing receipt key. Verifies {@code executionId} binding, deduplicates
 * identical retries by {@code (sampleId, contentFingerprint)}, detects conflicts without
 * overwriting existing data, and refuses new samples once the receipt has been sealed.
 */
public class AcceptTerminalSampleEntryProcessor
        implements EntryProcessor<Object, Object, TaskStatusSampleAck>, IdentifiedDataSerializable {

    private long executionId;
    private TerminalMetricsSummary summary;

    /** Default constructor required by Hazelcast serialization. */
    public AcceptTerminalSampleEntryProcessor() {}

    /**
     * Creates a terminal sample acceptance processor.
     *
     * @param executionId reporting execution identifier
     * @param summary bounded immutable terminal metrics summary
     */
    public AcceptTerminalSampleEntryProcessor(long executionId, TerminalMetricsSummary summary) {
        this.executionId = executionId;
        this.summary = summary;
    }

    @Override
    public TaskStatusSampleAck process(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj == null) {
            return TaskStatusSampleAck.STALE_EXECUTION;
        }
        if (!(existingObj instanceof ExecutionReceiptRecord) || summary == null) {
            return TaskStatusSampleAck.CONFLICT;
        }
        ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
        if (existing.getExecutionId() != executionId) {
            return TaskStatusSampleAck.CONFLICT;
        }
        if (existing.getAcceptedSampleId() != null) {
            if (Objects.equals(existing.getAcceptedSampleId(), summary.getSampleId())) {
                if (Objects.equals(
                        existing.getAcceptedFingerprint(), summary.getContentFingerprint())) {
                    return TaskStatusSampleAck.ALREADY_RECORDED;
                }
                return TaskStatusSampleAck.CONFLICT;
            }
            if (existing.getPhase() == ExecutionReceiptRecord.Phase.OPEN) {
                return TaskStatusSampleAck.CONFLICT;
            }
            return TaskStatusSampleAck.STALE_EXECUTION;
        }
        if (existing.getPhase() != ExecutionReceiptRecord.Phase.OPEN) {
            return TaskStatusSampleAck.STALE_EXECUTION;
        }
        entry.setValue(existing.withAcceptedSample(summary));
        return TaskStatusSampleAck.ACCEPTED;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.ACCEPT_TERMINAL_SAMPLE_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(executionId);
        out.writeObject(summary);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.executionId = in.readLong();
        this.summary = in.readObject();
    }
}
