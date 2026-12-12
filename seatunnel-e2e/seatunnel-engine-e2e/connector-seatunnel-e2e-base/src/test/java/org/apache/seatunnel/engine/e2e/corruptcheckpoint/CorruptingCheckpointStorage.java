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

package org.apache.seatunnel.engine.e2e.corruptcheckpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Local-file checkpoint storage that writes a truncated {@code CompletedCheckpoint} payload for a
 * configurable range of a single job's checkpoints.
 *
 * <p>The {@link PipelineState} envelope, its file name and the checkpoint id stay intact, so the
 * storage still lists the checkpoint as a candidate; only the serialized {@code
 * CompletedCheckpoint} payload inside it is truncated. That is exactly the corruption mode a
 * partially written or interrupted checkpoint upload leaves behind, and it is the mode that makes
 * the engine's per-candidate restore selection fail when it deserializes every candidate up front.
 *
 * <p>The injection is scoped to one job id so that the restored job, which writes its own
 * checkpoints under a new job id, is never corrupted. Tests stop the injection before restoring.
 */
public class CorruptingCheckpointStorage extends LocalFileStorage {

    /** A truncated protobuf payload: protostuff fails deterministically while decoding it. */
    private static final byte[] CORRUPTED_STATES = new byte[] {0x0A, (byte) 0xFF};

    private static final AtomicReference<String> CORRUPTED_JOB_ID = new AtomicReference<>();

    private static final AtomicLong CORRUPT_FROM_CHECKPOINT_ID = new AtomicLong(Long.MAX_VALUE);

    private static final List<Long> CORRUPTED_CHECKPOINT_IDS = new CopyOnWriteArrayList<>();

    public CorruptingCheckpointStorage(Map<String, String> configuration) {
        super(configuration);
    }

    /**
     * Corrupts every checkpoint of {@code jobId} whose id is greater than or equal to the bound.
     */
    public static void corruptCheckpointsOf(long jobId, long fromCheckpointId) {
        CORRUPTED_JOB_ID.set(String.valueOf(jobId));
        CORRUPT_FROM_CHECKPOINT_ID.set(fromCheckpointId);
    }

    /** Stops corrupting new writes; already corrupted files stay corrupted on disk. */
    public static void stopCorrupting() {
        CORRUPTED_JOB_ID.set(null);
        CORRUPT_FROM_CHECKPOINT_ID.set(Long.MAX_VALUE);
    }

    /** Clears the injection and the observation ledger before a test starts. */
    public static void reset() {
        stopCorrupting();
        CORRUPTED_CHECKPOINT_IDS.clear();
    }

    /** Checkpoint ids whose payload this storage truncated, in write order. */
    public static List<Long> corruptedCheckpointIds() {
        return CORRUPTED_CHECKPOINT_IDS;
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        if (shouldCorrupt(state)) {
            CORRUPTED_CHECKPOINT_IDS.add(state.getCheckpointId());
            PipelineState corruptedState =
                    PipelineState.builder()
                            .jobId(state.getJobId())
                            .pipelineId(state.getPipelineId())
                            .checkpointId(state.getCheckpointId())
                            .states(CORRUPTED_STATES.clone())
                            .build();
            return super.storeCheckPoint(corruptedState);
        }
        return super.storeCheckPoint(state);
    }

    private static boolean shouldCorrupt(PipelineState state) {
        String corruptedJobId = CORRUPTED_JOB_ID.get();
        return corruptedJobId != null
                && corruptedJobId.equals(state.getJobId())
                && state.getCheckpointId() >= CORRUPT_FROM_CHECKPOINT_ID.get();
    }
}
