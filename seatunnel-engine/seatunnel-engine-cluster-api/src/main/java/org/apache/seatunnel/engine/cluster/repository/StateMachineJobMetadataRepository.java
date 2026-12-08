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
import org.apache.seatunnel.engine.cluster.committer.MetadataCommitter;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataInvariantException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecord;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecordType;
import org.apache.seatunnel.engine.cluster.metadata.MetadataRecords;
import org.apache.seatunnel.engine.cluster.metadata.MetadataSnapshot;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Repository over a local metadata mirror plus a {@link MetadataCommitter}.
 *
 * <p>The same class serves local mode (in-memory committer) and the quorum control plane (Raft
 * committer). Reads always use the mirror on the local coordinator; writes build the record batch
 * for one domain transition and commit it atomically.
 */
@Experimental
public final class StateMachineJobMetadataRepository implements JobMetadataRepository {

    private final MetadataStateMachine view;
    private final MetadataCommitter committer;

    /**
     * @param view local metadata mirror, kept up to date by the control plane
     * @param committer durable batch committer
     */
    public StateMachineJobMetadataRepository(
            MetadataStateMachine view, MetadataCommitter committer) {
        this.view = Objects.requireNonNull(view, "view");
        this.committer = Objects.requireNonNull(committer, "committer");
    }

    @Override
    public void commitJobSubmission(JobSubmission submission) {
        Objects.requireNonNull(submission, "submission");
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.JobSubmitted(
                                submission.getJobId(),
                                submission.getJobName(),
                                submission.getSubmitTime(),
                                submission.getInitialState(),
                                submission.getJobInformationDigest())));
    }

    @Override
    public void commitJobStateChange(long jobId, JobLifecycleState state, long timestamp) {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.JobStateChanged(jobId, state, timestamp)));
    }

    @Override
    public void commitPipelineStateChange(
            long jobId, long pipelineId, String state, long timestamp) {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.PipelineStateChanged(
                                jobId, pipelineId, state, timestamp)));
    }

    @Override
    public void commitTaskGroupStateChange(
            long jobId, long pipelineId, long taskGroupId, String state, long timestamp) {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.TaskGroupStateChanged(
                                jobId, pipelineId, taskGroupId, state, timestamp)));
    }

    @Override
    public void commitJobTerminalState(JobTerminalState terminalState) {
        Objects.requireNonNull(terminalState, "terminalState");
        long jobId = terminalState.getJobId();
        MetadataSnapshot snapshot = view.snapshot();
        MetadataSnapshot.JobEntry job = snapshot.getJobs().get(jobId);
        if (job == null) {
            throw new MetadataInvariantException(
                    MetadataRecordType.JOB_STATE_CHANGED, "job " + jobId + " is unknown");
        }
        if (snapshot.getFinishedJobs().containsKey(jobId)) {
            return;
        }
        if (job.getState().isTerminal() && job.getState() != terminalState.getFinalState()) {
            throw new MetadataInvariantException(
                    MetadataRecordType.JOB_FINISHED,
                    "job "
                            + jobId
                            + " is already terminal as "
                            + job.getState()
                            + ", not "
                            + terminalState.getFinalState());
        }

        List<MetadataRecord> batch = new ArrayList<>();
        if (!job.getState().isTerminal()) {
            batch.add(
                    new MetadataRecords.JobStateChanged(
                            jobId, terminalState.getFinalState(), terminalState.getFinishTime()));
        }
        batch.add(
                new MetadataRecords.JobFinished(
                        jobId,
                        terminalState.getFinalState(),
                        terminalState.getFinishTime(),
                        terminalState.getVertexInformationDigest(),
                        terminalState.getMetricsDigest()));
        for (String slotId : terminalState.getSlotsToRelease()) {
            batch.add(new MetadataRecords.SlotReleased(slotId, jobId));
        }
        committer.commit(batch);
    }

    @Override
    public void removeJob(long jobId) {
        committer.commit(Collections.singletonList(new MetadataRecords.JobRemoved(jobId)));
    }

    @Override
    public void recordCheckpointCompleted(
            long jobId, long pipelineId, long checkpointId, long completionTime) {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.CheckpointCompleted(
                                jobId, pipelineId, checkpointId, completionTime)));
    }

    @Override
    public void assignSlot(String slotId, long jobId, long pipelineId) {
        committer.commit(
                Collections.singletonList(
                        new MetadataRecords.SlotAssigned(slotId, jobId, pipelineId)));
    }

    @Override
    public void releaseSlot(String slotId, long jobId) {
        committer.commit(
                Collections.singletonList(new MetadataRecords.SlotReleased(slotId, jobId)));
    }

    @Override
    public Optional<MetadataSnapshot.JobEntry> job(long jobId) {
        return view.job(jobId);
    }

    @Override
    public Collection<MetadataSnapshot.JobEntry> runningJobs() {
        List<MetadataSnapshot.JobEntry> running = new ArrayList<>();
        for (MetadataSnapshot.JobEntry job : view.snapshot().getJobs().values()) {
            if (!job.getState().isTerminal()) {
                running.add(job);
            }
        }
        return Collections.unmodifiableList(running);
    }

    @Override
    public Optional<Long> lastCompletedCheckpoint(long jobId, long pipelineId) {
        return view.job(jobId)
                .map(job -> job.getLastCheckpoints().get(pipelineId))
                .filter(Objects::nonNull);
    }

    @Override
    public Optional<MetadataSnapshot.SlotAssignment> slot(String slotId) {
        return view.slot(slotId);
    }
}
