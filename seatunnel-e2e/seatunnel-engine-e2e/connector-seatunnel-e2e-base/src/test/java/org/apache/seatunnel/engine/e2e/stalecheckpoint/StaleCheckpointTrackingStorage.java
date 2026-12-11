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

package org.apache.seatunnel.engine.e2e.stalecheckpoint;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
import org.apache.seatunnel.engine.checkpoint.storage.state.V1CheckpointFile;

import java.util.Map;

/**
 * Real local-file checkpoint storage that records every durable checkpoint write and every takeover
 * read, without changing what the delegate selects.
 *
 * <p>The engine under test keeps writing into the same per-job directory across savepoint restores
 * and reuses the checkpoint ids of the restored lineage, so the store holds several different
 * states under one {@code job/pipeline/checkpoint id} triple. The probe therefore records the write
 * order, the returned location and a fingerprint of the exact serialized state, and separately
 * records the state the real selection returns when a recovering master takes over. That is what
 * lets the test assert which lineage the recovery point belongs to instead of only comparing
 * checkpoint ids.
 */
public class StaleCheckpointTrackingStorage extends LocalFileStorage {

    /** Identity of this storage instance, so writes and reads can be attributed to a member. */
    private final long storageInstance = StaleCheckpointStorageProbe.newStorageInstance();

    public StaleCheckpointTrackingStorage(Map<String, String> configuration) {
        super(configuration);
    }

    @Override
    public String storeCheckPoint(PipelineState state) throws CheckpointStorageException {
        String location = super.storeCheckPoint(state);
        // Record only after the write succeeded: the probe must describe durable state. The probe
        // may hold this call at its publication boundary while the test fixes the expected write.
        StaleCheckpointStorageProbe.recordStore(storageInstance, state, location);
        return location;
    }

    @Override
    public PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException {
        // Keep the real selection; only record which state it returned.
        PipelineState state = super.getLatestCheckpointByJobIdAndPipelineId(jobId, pipelineId);
        StaleCheckpointStorageProbe.recordTakeoverRead(storageInstance, jobId, pipelineId, state);
        return state;
    }

    /**
     * The engine selects the recovery point of a chunk-capable storage through this strict read
     * instead of the getter above: it reads only the newest-written v1 candidate and restores it,
     * or fails the restore if it is corrupt. On a master takeover this read is therefore the
     * selected state, which is what the probe needs; a candidate that cannot be read is not
     * recorded.
     */
    @Override
    public PipelineState readV1Checkpoint(V1CheckpointFile file) throws CheckpointStorageException {
        PipelineState state = super.readV1Checkpoint(file);
        StaleCheckpointStorageProbe.recordTakeoverRead(
                storageInstance, file.getJobId(), file.getPipelineId(), state);
        return state;
    }
}
