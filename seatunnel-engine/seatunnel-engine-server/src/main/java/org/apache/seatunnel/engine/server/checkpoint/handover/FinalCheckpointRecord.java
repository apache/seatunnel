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

package org.apache.seatunnel.engine.server.checkpoint.handover;

import org.apache.seatunnel.engine.server.serializable.CheckpointDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * One durable revision of a pipeline's final checkpoint. The owner changes on takeover or retry.
 * The revision changes on every write, including writes that leave the status unchanged.
 */
@Getter
@NoArgsConstructor
public final class FinalCheckpointRecord implements IdentifiedDataSerializable {
    private long initializationTimestamp;
    private UUID ownerId;
    private UUID revision;
    private FinalCheckpointStatus status;
    private long timestamp;
    private Map<Long, Long> executions;

    private FinalCheckpointRecord(
            long initializationTimestamp,
            UUID ownerId,
            FinalCheckpointStatus status,
            long timestamp,
            Map<Long, Long> executions) {
        this.initializationTimestamp = initializationTimestamp;
        this.ownerId = ownerId;
        this.revision = UUID.randomUUID();
        this.status = status;
        this.timestamp = timestamp;
        this.executions = executions;
    }

    /** A retry keeps the previous timestamp so a delayed barrier cannot match the new attempt. */
    static FinalCheckpointRecord open(long initializationTimestamp, long lastTimestamp) {
        return new FinalCheckpointRecord(
                initializationTimestamp,
                UUID.randomUUID(),
                FinalCheckpointStatus.OPEN,
                lastTimestamp,
                Map.of());
    }

    /** Freeze the task group and execution IDs acknowledged by the start handshake. */
    FinalCheckpointRecord started(Map<Long, Long> deployments) {
        return new FinalCheckpointRecord(
                initializationTimestamp,
                ownerId,
                status,
                timestamp,
                Collections.unmodifiableMap(new TreeMap<>(deployments)));
    }

    /** The final barrier has a fixed ID. Its timestamp must increase even on clock rollback. */
    FinalCheckpointRecord begin(long now) {
        long nextTimestamp = Math.max(now, Math.addExact(timestamp, 1));
        return new FinalCheckpointRecord(
                initializationTimestamp,
                ownerId,
                FinalCheckpointStatus.WAITING_ACK,
                nextTimestamp,
                executions);
    }

    FinalCheckpointRecord transitionTo(FinalCheckpointStatus next) {
        return new FinalCheckpointRecord(
                initializationTimestamp, ownerId, next, timestamp, executions);
    }

    /** A new master may keep a running execution but cannot inherit an in-flight notification. */
    FinalCheckpointRecord takeover() {
        FinalCheckpointStatus next = status;
        if (status != FinalCheckpointStatus.OPEN) {
            next = status.interrupted();
        }
        return new FinalCheckpointRecord(
                initializationTimestamp, UUID.randomUUID(), next, timestamp, executions);
    }

    /** Only the exact execution participating in the current barrier may prepare a transaction. */
    public boolean acceptsBarrier(long groupId, long executionId, long barrierTimestamp) {
        return status == FinalCheckpointStatus.WAITING_ACK
                && timestamp == barrierTimestamp
                && Long.valueOf(executionId).equals(executions.get(groupId));
    }

    @Override
    public int getFactoryId() {
        return CheckpointDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return CheckpointDataSerializerHook.FINAL_CHECKPOINT_RECORD;
    }

    /** Stable task group order is required for Hazelcast's binary conditional replace. */
    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(initializationTimestamp);
        out.writeObject(ownerId);
        out.writeObject(revision);
        out.writeString(status.name());
        out.writeLong(timestamp);
        out.writeInt(executions.size());
        for (Map.Entry<Long, Long> execution : executions.entrySet()) {
            out.writeLong(execution.getKey());
            out.writeLong(execution.getValue());
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        initializationTimestamp = in.readLong();
        ownerId = in.readObject();
        revision = in.readObject();
        status = FinalCheckpointStatus.valueOf(in.readString());
        timestamp = in.readLong();
        int size = in.readInt();
        if (ownerId == null
                || revision == null
                || size < 0
                || (size == 0
                        && status != FinalCheckpointStatus.OPEN
                        && status != FinalCheckpointStatus.INVALID)) {
            throw new IOException("Invalid final checkpoint record in " + status);
        }
        Map<Long, Long> restored = new TreeMap<>();
        for (int i = 0; i < size; i++) {
            long groupId = in.readLong();
            long executionId = in.readLong();
            if (executionId < 0 || restored.put(groupId, executionId) != null) {
                throw new IOException("Invalid execution for task group " + groupId);
            }
        }
        executions = Collections.unmodifiableMap(restored);
    }
}
