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

package org.apache.seatunnel.engine.e2e.partialack;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Real local-file checkpoint storage that decodes every persisted checkpoint payload and records
 * the {@link PartialAckWriterState}s it contains.
 *
 * <p>The coordinator persists a pending checkpoint only through {@code storeCheckPoint} after the
 * checkpoint completed, so this ledger is the authoritative answer to "was the partially
 * acknowledged checkpoint published": while one writer of the parallel pipeline is still missing
 * its acknowledgement, the ledger must stay empty, and after the release it must hold exactly one
 * entry that carries every writer's state.
 */
public class PartialAckProbeStorage extends LocalFileStorage {

    private static final ProtoStuffSerializer SERIALIZER = new ProtoStuffSerializer();

    /** Checkpoint id -> writer states the coordinator persisted for it, in store order. */
    private static final Map<Long, List<PartialAckWriterState>> STORED_STATES =
            new ConcurrentHashMap<>();

    /** Checkpoint ids in store order; one entry per successful {@code storeCheckPoint} call. */
    private static final List<Long> STORE_ORDER = new CopyOnWriteArrayList<>();

    public PartialAckProbeStorage(Map<String, String> configuration)
            throws CheckpointStorageException {
        super(configuration);
    }

    /** Clears the static bookkeeping before a test starts. */
    public static void reset() {
        STORED_STATES.clear();
        STORE_ORDER.clear();
    }

    /** Returns how often the given checkpoint id was handed to storage. */
    public static int storeCount(long checkpointId) {
        return (int) STORE_ORDER.stream().filter(id -> id == checkpointId).count();
    }

    /** Returns all persisted checkpoint ids in store order. */
    public static List<Long> storedIds() {
        return new CopyOnWriteArrayList<>(STORE_ORDER);
    }

    /** Returns the writer states the coordinator persisted for the given checkpoint id. */
    public static List<PartialAckWriterState> storedWriterStates(long checkpointId) {
        return STORED_STATES.getOrDefault(checkpointId, new CopyOnWriteArrayList<>());
    }

    @Override
    public String storeCheckPoint(PipelineState pipelineState) throws CheckpointStorageException {
        try {
            org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint completed =
                    SERIALIZER.deserialize(
                            pipelineState.getStates(),
                            org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint
                                    .class);
            List<PartialAckWriterState> states = new CopyOnWriteArrayList<>();
            completed
                    .getTaskStates()
                    .values()
                    .forEach(
                            actionState ->
                                    actionState
                                            .getSubtaskStates()
                                            .forEach(
                                                    subtaskState -> {
                                                        if (subtaskState == null) {
                                                            return;
                                                        }
                                                        for (byte[] payload :
                                                                subtaskState.getState()) {
                                                            try {
                                                                states.add(
                                                                        new PartialAckWriterStateSerializer()
                                                                                .deserialize(
                                                                                        payload));
                                                            } catch (Exception ignored) {
                                                                // Not a writer state of this
                                                                // fixture (e.g. source splits).
                                                            }
                                                        }
                                                    }));
            STORED_STATES.put(completed.getCheckpointId(), states);
            STORE_ORDER.add(completed.getCheckpointId());
        } catch (Exception e) {
            throw new CheckpointStorageException(
                    "Failed to decode the persisted checkpoint payload for observation", e);
        }
        super.storeCheckPoint(pipelineState);
        return String.valueOf(pipelineState.getCheckpointId());
    }
}
