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
 * Partition-side {@link EntryProcessor} that pre-creates {@link ExecutionReceiptRecord} prior to
 * worker dispatch.
 *
 * <p>Enforces the non-renewable creation deadline {@code createDeadlineMs} deterministically on
 * primary and backup, makes identical retries idempotent, and rejects same-attemptSeq requests
 * carrying a different {@code executionId} with {@link Result#CONFLICT}.
 */
public class InitExecutionReceiptEntryProcessor
        implements EntryProcessor<Object, Object, InitExecutionReceiptEntryProcessor.Result>,
                IdentifiedDataSerializable {

    /** Outcome of attempting to pre-create an execution receipt slot. */
    public enum Result {
        CREATED,
        ALREADY_EXISTS,
        EXPIRED_DEADLINE,
        CONFLICT
    }

    private long executionId;
    private String memberUuid;
    private long createDeadlineMs;
    private long nowMs;

    /** Default constructor required by Hazelcast serialization. */
    public InitExecutionReceiptEntryProcessor() {}

    /**
     * Creates a receipt initialization processor with deterministic timestamp inputs.
     *
     * @param executionId authorized execution ID to bind to this attemptSeq
     * @param memberUuid target worker member UUID
     * @param createDeadlineMs non-renewable creation deadline D
     * @param nowMs deterministic invocation timestamp checked on primary and backup
     */
    public InitExecutionReceiptEntryProcessor(
            long executionId, String memberUuid, long createDeadlineMs, long nowMs) {
        this.executionId = executionId;
        this.memberUuid = memberUuid;
        this.createDeadlineMs = createDeadlineMs;
        this.nowMs = nowMs;
    }

    @Override
    public Result process(Map.Entry<Object, Object> entry) {
        Object existingObj = entry.getValue();
        if (existingObj != null) {
            if (!(existingObj instanceof ExecutionReceiptRecord)) {
                return Result.CONFLICT;
            }
            ExecutionReceiptRecord existing = (ExecutionReceiptRecord) existingObj;
            if (existing.getExecutionId() != executionId) {
                return Result.CONFLICT;
            }
            return Result.ALREADY_EXISTS;
        }
        if (createDeadlineMs > 0L && nowMs > createDeadlineMs) {
            return Result.EXPIRED_DEADLINE;
        }
        entry.setValue(new ExecutionReceiptRecord(executionId, memberUuid, createDeadlineMs));
        return Result.CREATED;
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.INIT_EXECUTION_RECEIPT_PROCESSOR;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(executionId);
        out.writeString(memberUuid);
        out.writeLong(createDeadlineMs);
        out.writeLong(nowMs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        this.executionId = in.readLong();
        this.memberUuid = in.readString();
        this.createDeadlineMs = in.readLong();
        this.nowMs = in.readLong();
    }
}
