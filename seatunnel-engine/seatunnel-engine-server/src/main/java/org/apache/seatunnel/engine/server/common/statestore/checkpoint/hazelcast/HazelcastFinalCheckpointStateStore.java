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

package org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast;

import org.apache.seatunnel.engine.server.checkpoint.handover.FinalCheckpointRecord;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.FinalCheckpointStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import com.hazelcast.map.IMap;
import lombok.RequiredArgsConstructor;

import java.util.function.BooleanSupplier;

/** Hazelcast conditional updates for the final checkpoint of each live pipeline. */
@RequiredArgsConstructor
public final class HazelcastFinalCheckpointStateStore implements FinalCheckpointStateStore {
    private final IMap<PipelineLocation, FinalCheckpointRecord> checkpoints;

    @Override
    public FinalCheckpointRecord get(PipelineLocation pipeline) {
        return checkpoints.get(pipeline);
    }

    @Override
    public boolean create(PipelineLocation pipeline, FinalCheckpointRecord initial) {
        return publish(pipeline, initial, () -> checkpoints.putIfAbsent(pipeline, initial) == null);
    }

    @Override
    public boolean replace(
            PipelineLocation pipeline, FinalCheckpointRecord expected, FinalCheckpointRecord next) {
        return publish(pipeline, next, () -> checkpoints.replace(pipeline, expected, next));
    }

    /** A lost reply counts as success only if this exact revision reached the map. */
    private boolean publish(
            PipelineLocation pipeline, FinalCheckpointRecord next, BooleanSupplier write) {
        try {
            return write.getAsBoolean();
        } catch (RuntimeException failure) {
            try {
                FinalCheckpointRecord stored = get(pipeline);
                if (stored != null && next.getRevision().equals(stored.getRevision())) {
                    return true;
                }
            } catch (RuntimeException readFailure) {
                if (readFailure != failure) {
                    failure.addSuppressed(readFailure);
                }
            }
            throw failure;
        }
    }

    @Override
    public void removeIfOwned(PipelineLocation pipeline, long initializationTimestamp) {
        FinalCheckpointRecord current = get(pipeline);
        while (current != null && current.getInitializationTimestamp() == initializationTimestamp) {
            if (checkpoints.remove(pipeline, current)) {
                return;
            }
            current = get(pipeline);
        }
    }

    @Override
    public boolean acceptsBarrier(TaskGroupLocation group, long executionId, long timestamp) {
        PipelineLocation pipeline = group.getPipelineLocation();
        FinalCheckpointRecord current = get(pipeline);
        return current != null
                && current.acceptsBarrier(group.getTaskGroupId(), executionId, timestamp);
    }
}
