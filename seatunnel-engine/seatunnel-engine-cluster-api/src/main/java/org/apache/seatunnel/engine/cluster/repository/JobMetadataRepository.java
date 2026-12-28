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

package org.apache.seatunnel.engine.cluster.repository;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;

import java.util.Collection;
import java.util.Optional;

/**
 * Domain view of job, pipeline, checkpoint and slot metadata.
 *
 * <p>Writes are domain-level atomic transitions, not per-key map updates: one call becomes one
 * committed batch, so a logical change costs one consensus round and a crash cannot expose half of
 * it. Reads hit the coordinator's local, already-applied mirror and are not linearized; an
 * operation that must confirm leadership before an irreversible external side effect performs an
 * explicit quorum check instead.
 */
@Experimental
public interface JobMetadataRepository {

    /**
     * Makes an accepted submission authoritative.
     *
     * @param submission submitted job
     */
    void commitJobSubmission(JobSubmission submission);

    /**
     * Moves a job to a non-terminal state.
     *
     * @param jobId job identity
     * @param state new state
     * @param timestamp state change time in epoch millis
     */
    void commitJobStateChange(long jobId, JobLifecycleState state, long timestamp);

    /**
     * Records a pipeline state change.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity inside the job
     * @param state new pipeline state
     * @param timestamp state change time in epoch millis
     */
    void commitPipelineStateChange(long jobId, long pipelineId, String state, long timestamp);

    /**
     * Records a task-group state change.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity
     * @param taskGroupId task group identity
     * @param state new state
     * @param timestamp state change time in epoch millis
     */
    void commitTaskGroupStateChange(
            long jobId, long pipelineId, long taskGroupId, String state, long timestamp);

    /**
     * Commits the terminal job state, its summary blobs, and all slot releases in one batch.
     *
     * <p>The call is idempotent for a job that is already finished.
     *
     * @param terminalState terminal summary and slots still held by the job
     */
    void commitJobTerminalState(JobTerminalState terminalState);

    /**
     * Removes a terminal job from the active mirror.
     *
     * @param jobId job identity
     */
    void removeJob(long jobId);

    /**
     * Records a checkpoint that reached a quorum and may unblock sink commits.
     *
     * @param jobId job identity
     * @param pipelineId pipeline identity
     * @param checkpointId checkpoint id
     * @param completionTime completion time in epoch millis
     */
    void recordCheckpointCompleted(
            long jobId, long pipelineId, long checkpointId, long completionTime);

    /**
     * Assigns a slot to a job pipeline.
     *
     * @param slotId slot identity
     * @param jobId owner job
     * @param pipelineId owner pipeline
     */
    void assignSlot(String slotId, long jobId, long pipelineId);

    /**
     * Releases a slot owned by the given job.
     *
     * @param slotId slot identity
     * @param jobId expected owner
     */
    void releaseSlot(String slotId, long jobId);

    /**
     * @param jobId job identity
     * @return the active job entry when present
     */
    Optional<MetadataSnapshot.JobEntry> job(long jobId);

    /** @return jobs that are not in a terminal state */
    Collection<MetadataSnapshot.JobEntry> runningJobs();

    /**
     * @param jobId job identity
     * @param pipelineId pipeline identity
     * @return last completed checkpoint id when one was recorded
     */
    Optional<Long> lastCompletedCheckpoint(long jobId, long pipelineId);

    /**
     * @param slotId slot identity
     * @return current owner when the slot is assigned
     */
    Optional<MetadataSnapshot.SlotAssignment> slot(String slotId);
}
