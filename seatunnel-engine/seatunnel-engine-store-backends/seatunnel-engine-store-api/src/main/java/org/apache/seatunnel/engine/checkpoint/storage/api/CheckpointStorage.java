/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.api;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import java.util.List;

/**
 * Persists the state of individual pipeline checkpoints and savepoints. The coordinator supplies
 * the job, pipeline and checkpoint identifiers. Implementations must be able to read state
 * previously written in their storage format. Restore selects a checkpoint within its pipeline.
 * Different pipelines in the same job can have different latest checkpoints.
 */
public interface CheckpointStorage {

    /**
     * Persists a pipeline checkpoint before returning its storage identifier.
     *
     * @throws CheckpointStorageException if the state cannot be written
     */
    String storeCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * Submits a checkpoint write for asynchronous execution. Returning from this call does not
     * acknowledge durable storage. Use {@link #storeCheckPoint} when completion must be observed.
     */
    void asyncStoreCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * Reads retained checkpoints for all pipelines in the job.
     *
     * @return the retained states, or an empty list when the job has no entries
     * @throws CheckpointStorageException if the stored checkpoints cannot be read
     */
    List<PipelineState> getAllCheckpoints(String jobId) throws CheckpointStorageException;

    /**
     * Selects the latest checkpoint independently for each pipeline. A backend that skips an
     * unreadable latest entry may omit that pipeline from the result.
     */
    List<PipelineState> getLatestCheckpoint(String jobId) throws CheckpointStorageException;

    /**
     * Reads the latest stored state for one pipeline.
     *
     * @return the pipeline state, or null when no checkpoint exists for that pipeline
     * @throws CheckpointStorageException if the selected state cannot be read
     */
    PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * Reads the retained checkpoints belonging to one pipeline.
     *
     * @return the matching pipeline states
     * @throws CheckpointStorageException if the storage backend cannot read the requested
     *     checkpoints
     */
    List<PipelineState> getCheckpointsByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /** Removes the checkpoint data stored for all pipelines of the specified job. */
    void deleteCheckpoint(String jobId);

    /**
     * Reads the checkpoint identified by the job, pipeline and checkpoint IDs.
     *
     * @return the stored state, or null when the job has no stored entries
     * @throws CheckpointStorageException if the requested checkpoint cannot be retrieved
     */
    PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /** Removes one checkpoint from the specified job and pipeline. */
    void deleteCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /**
     * Deletes the selected checkpoint IDs from one job and pipeline. Other pipelines and retained
     * checkpoints keep their state.
     */
    void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException;
}
