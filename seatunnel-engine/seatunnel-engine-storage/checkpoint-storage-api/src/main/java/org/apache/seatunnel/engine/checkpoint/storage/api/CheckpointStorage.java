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
     * Visit all the stored checkpoints of a job one entry at a time instead of returning the whole
     * history, so that a caller can inspect a long saved history with bounded memory.
     *
     * <p>Storage plugins that can list and read their entries incrementally must override this
     * method; the default implementation only exists so that storage plugins written before it was
     * added keep working. The default implementation delegates to {@link
     * #getAllCheckpoints(String)} and therefore holds the whole history in memory while visiting
     * it.
     *
     * <p>The visit is best effort and is not an inventory of the job: an entry that cannot be read
     * or decoded is logged and skipped (or aborts the visit), so an entry that is not visited may
     * still exist in the storage. A caller must never conclude from this method that the visited
     * entries are all the stored entries of the job, and never delete the job's data as a whole
     * based on it.
     *
     * <p>A {@link PipelineState} handed to the consumer is only guaranteed to be valid for the
     * duration of the call; the implementation is expected to keep at most one state payload in
     * memory while the visit runs.
     *
     * @param jobId job id
     * @param consumer consumer invoked once per readable entry
     * @throws CheckpointStorageException if the entries cannot be listed or the consumer fails
     */
    default void forEachCheckpoint(String jobId, CheckpointEntryConsumer consumer)
            throws CheckpointStorageException {
        for (PipelineState pipelineState : getAllCheckpoints(jobId)) {
            consumer.accept(pipelineState);
        }
    }

    /**
     * Deletes the job's own directory when it no longer holds any entry, so a terminal cleanup that
     * deleted every classified entry does not leave an empty directory behind.
     *
     * <p>The directory is only removed when it holds no entry at all: an entry that remains, for
     * example one that the cleanup could not read or classify, may be an operator-managed savepoint
     * and keeps the directory alive. Storage plugins that cannot support this keep the directory.
     *
     * @param jobId job id whose directory should be removed
     * @return true if the directory was removed, false if it stayed (or never existed)
     */
    default boolean deleteJobDirectoryIfEmpty(String jobId) {
        return false;
    }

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

    void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException;

    /**
     * Deletes the listed checkpoint ids of one pipeline, re-reading every candidate file right
     * before it is removed and letting the caller decide from its current payload whether that file
     * is still the entry it classified earlier.
     *
     * <p>The deletion lists the storage again, so a file written under a reused checkpoint id after
     * the caller's classification pass can match an id from the list without ever having been
     * classified. The classifier decides from the payload that is on disk at deletion time: an
     * entry whose payload is gone, unreadable, or no longer a deletable automatic checkpoint must
     * be kept, because keeping a periodic checkpoint is always safe while deleting a reused
     * savepoint loses the operator's recovery point.
     *
     * <p>The default implementation keeps the pre-classifier behavior and deletes by id without
     * re-reading the payloads, so plugins written before this method was added keep working.
     *
     * @param jobId job id whose checkpoint data should be deleted
     * @param pipelineId pipeline id whose checkpoint data should be deleted
     * @param checkpointIdList checkpoint ids to delete
     * @param payloadClassifier decides from the current file payload whether the file may be
     *     deleted; returns false to keep the file
     * @throws CheckpointStorageException if the files cannot be listed
     */
    default void deleteCheckpoint(
            String jobId,
            String pipelineId,
            List<String> checkpointIdList,
            CheckpointPayloadClassifier payloadClassifier)
            throws CheckpointStorageException {
        deleteCheckpoint(jobId, pipelineId, checkpointIdList);
    }
}
