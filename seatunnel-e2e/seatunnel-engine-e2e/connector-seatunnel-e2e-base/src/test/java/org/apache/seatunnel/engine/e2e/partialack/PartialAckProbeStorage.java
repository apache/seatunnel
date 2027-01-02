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
 * <p>The probe keeps two separate ledgers. The attempt ledger records a payload as soon as the
 * coordinator hands it to {@code storeCheckPoint}, before the real write runs: while one writer of
 * the parallel pipeline is still missing its acknowledgement it must stay empty, because an entry
 * there means a partially acknowledged checkpoint reached storage. The completed ledger only
 * records an id after the write returned successfully, so it is the ledger that describes
 * checkpoints that were actually persisted; after the release both ledgers must hold exactly one
 * entry that carries every writer's state.
 */
public class PartialAckProbeStorage extends LocalFileStorage {

    private static final ProtoStuffSerializer SERIALIZER = new ProtoStuffSerializer();

    /** Checkpoint id -> writer states of the payloads handed to storage, in attempt order. */
    private static final Map<Long, List<PartialAckWriterState>> STORED_STATES =
            new ConcurrentHashMap<>();

    /** Checkpoint ids in attempt order; one entry per {@code storeCheckPoint} invocation. */
    private static final List<Long> STORE_ORDER = new CopyOnWriteArrayList<>();

    /** Checkpoint ids whose {@code storeCheckPoint} write completed successfully, in order. */
    private static final List<Long> COMPLETED_STORE_ORDER = new CopyOnWriteArrayList<>();

    public PartialAckProbeStorage(Map<String, String> configuration)
            throws CheckpointStorageException {
        super(configuration);
    }

    /** Clears the static bookkeeping before a test starts. */
    public static void reset() {
        STORED_STATES.clear();
        STORE_ORDER.clear();
        COMPLETED_STORE_ORDER.clear();
    }

    /** Returns how often the given checkpoint id was handed to storage. */
    public static int storeCount(long checkpointId) {
        return (int) STORE_ORDER.stream().filter(id -> id == checkpointId).count();
    }

    /** Returns how often the write of the given checkpoint id completed successfully. */
    public static int completedStoreCount(long checkpointId) {
        return (int) COMPLETED_STORE_ORDER.stream().filter(id -> id == checkpointId).count();
    }

    /** Returns all checkpoint ids handed to storage, completed or not, in attempt order. */
    public static List<Long> storedIds() {
        return new CopyOnWriteArrayList<>(STORE_ORDER);
    }

    /** Returns all checkpoint ids whose write completed successfully, in completion order. */
    public static List<Long> completedIds() {
        return new CopyOnWriteArrayList<>(COMPLETED_STORE_ORDER);
    }

    /** Returns the writer states of the payloads handed to storage for the given checkpoint id. */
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
        // Recorded only after the real write returned, so an id here means the payload was
        // actually persisted; the attempt ledgers above already caught the hand-off itself.
        COMPLETED_STORE_ORDER.add(pipelineState.getCheckpointId());
        return String.valueOf(pipelineState.getCheckpointId());
    }
}
