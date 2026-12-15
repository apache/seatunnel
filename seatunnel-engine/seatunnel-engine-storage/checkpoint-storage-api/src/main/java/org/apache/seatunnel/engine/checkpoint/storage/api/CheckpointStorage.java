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

public interface CheckpointStorage {

    /**
     * save checkpoint to storage
     *
     * @param state PipelineState
     * @return the storage name of the stored checkpoint, for example the path or the file name it
     *     was written to. The caller records it and hands it back to {@link
     *     #deleteCheckpointByStorageNames(String, String, List)} when the checkpoint is pruned, so
     *     the value must identify the written checkpoint for this implementation.
     * @throws CheckpointStorageException if save checkpoint failed
     */
    String storeCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * async save checkpoint to storage
     *
     * @param state PipelineState
     * @throws CheckpointStorageException if save checkpoint failed
     */
    void asyncStoreCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * get all checkpoint from storage if no data found, return empty list
     *
     * @param jobId job id
     * @return All job's checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed
     */
    List<PipelineState> getAllCheckpoints(String jobId) throws CheckpointStorageException;

    /**
     * get latest checkpoint of all pipelines If an exception occurs on an individual pipeline, it
     * will be ignored. If all pipeline checkpoint data fails, an exception is throw
     *
     * @param jobId job id
     * @return latest checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed
     */
    List<PipelineState> getLatestCheckpoint(String jobId) throws CheckpointStorageException;

    /**
     * get latest checkpoint from storage if no data found, return empty list
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @return checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed or no checkpoint found
     */
    PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * get checkpoint by pipeline id from storage
     *
     * <p>if no data found, return empty list
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @return checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed or no checkpoint found
     */
    List<PipelineState> getCheckpointsByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * Delete all checkpoint data under the job
     *
     * @param jobId job id
     * @throws CheckpointStorageException if delete checkpoint failed
     */
    void deleteCheckpoint(String jobId);

    /**
     * get checkpoint state
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param checkpointId checkpoint id
     * @return checkpoint state
     * @throws CheckpointStorageException get checkpoint failed
     */
    PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /**
     * Delete the checkpoint data.
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param checkpointId checkpoint id
     */
    void deleteCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /**
     * Delete the checkpoint data of the given checkpoint ids.
     *
     * <p>The call may only return normally when every requested file is absent afterwards. An
     * implementation that cannot delete one of the requested files has to throw instead of logging
     * and returning, so the caller can keep that id and retry it in the next cycle. A requested
     * file that is already absent counts as deleted, so a retry after a partially successful cycle
     * stays idempotent.
     *
     * <p>Implementations usually resolve the ids against the files of the job namespace, for
     * example by enumerating its directory. Callers that hold the storage names {@code
     * storeCheckPoint} returned should prefer {@link #deleteCheckpointByStorageNames(String,
     * String, List)}, which lets an implementation delete the files directly without that
     * translation.
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param checkpointIdList the checkpoint ids to delete
     * @throws CheckpointStorageException if one of the requested files could not be deleted
     */
    void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException;

    /**
     * Delete the checkpoint data of the given storage names.
     *
     * <p>The names are the values {@link #storeCheckPoint(PipelineState)} returned when the
     * checkpoints were written, so this implementation knows the file behind every name and can
     * delete it directly. The work of one call is therefore linear in the size of the request: a
     * caller that already holds the recorded names does not make the implementation enumerate the
     * whole job namespace to translate checkpoint ids into files.
     *
     * <p>The contract is the one of {@link #deleteCheckpoint(String, String, List)}: the call may
     * only return normally when every requested file is absent afterwards. An implementation that
     * cannot delete one of the requested files has to throw instead of logging and returning, so
     * the caller can keep that checkpoint and retry it in the next cycle. A requested file that is
     * already absent counts as deleted, so a retry after a partially successful cycle stays
     * idempotent.
     *
     * <p>The default implementation falls back to {@link #deleteCheckpoint(String, String, List)}
     * with the storage names, which keeps an implementation whose {@code storeCheckPoint} already
     * returns the checkpoint id working unchanged. An implementation whose storage names are not
     * checkpoint ids has to override this method, otherwise its id-based delete receives names it
     * cannot match.
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param storageNames the storage names returned by {@code storeCheckPoint} for the checkpoints
     *     to delete
     * @throws CheckpointStorageException if one of the requested files could not be deleted
     */
    default void deleteCheckpointByStorageNames(
            String jobId, String pipelineId, List<String> storageNames)
            throws CheckpointStorageException {
        deleteCheckpoint(jobId, pipelineId, storageNames);
    }
}
