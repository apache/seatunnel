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

import org.apache.seatunnel.engine.cluster.committer.InMemoryMetadataCommitter;
import org.apache.seatunnel.engine.cluster.metadata.JobLifecycleState;
import org.apache.seatunnel.engine.cluster.metadata.MetadataInvariantException;
import org.apache.seatunnel.engine.cluster.metadata.MetadataStateMachine;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StateMachineJobMetadataRepositoryTest {

    private final MetadataStateMachine state = new MetadataStateMachine();
    private final StateMachineJobMetadataRepository repository =
            new StateMachineJobMetadataRepository(state, new InMemoryMetadataCommitter(state));

    private void submit(long jobId) {
        repository.commitJobSubmission(
                new JobSubmission(jobId, "job-" + jobId, 100, JobLifecycleState.CREATED, "digest"));
    }

    @Test
    void commitsSubmissionsAndStateChanges() {
        submit(1);
        repository.commitJobStateChange(1, JobLifecycleState.RUNNING, 200);
        repository.commitPipelineStateChange(1, 0, "RUNNING", 210);
        repository.commitTaskGroupStateChange(1, 0, 3, "RUNNING", 220);

        assertEquals(JobLifecycleState.RUNNING, repository.job(1).get().getState());
        assertEquals("RUNNING", repository.job(1).get().getPipelineStates().get(0L));
        assertEquals("RUNNING", repository.job(1).get().getTaskGroupStates().get("0/3"));
        assertEquals(1, repository.runningJobs().size());
    }

    @Test
    void commitsTerminalStateAndSlotReleaseAtomically() {
        submit(1);
        repository.assignSlot("slot-a", 1, 0);
        repository.assignSlot("slot-b", 1, 0);

        repository.commitJobTerminalState(
                new JobTerminalState(
                        1,
                        JobLifecycleState.FINISHED,
                        300,
                        "vertex-digest",
                        "metrics-digest",
                        java.util.Arrays.asList("slot-a", "slot-b")));

        assertEquals(JobLifecycleState.FINISHED, repository.job(1).get().getState());
        assertEquals(1, state.finishedJobs().size());
        assertFalse(repository.slot("slot-a").isPresent());
        assertFalse(repository.slot("slot-b").isPresent());
        assertTrue(repository.runningJobs().isEmpty());
    }

    @Test
    void terminalCommitIsIdempotent() {
        submit(1);
        JobTerminalState terminal =
                new JobTerminalState(
                        1, JobLifecycleState.FINISHED, 300, "v", "m", Collections.emptyList());
        repository.commitJobTerminalState(terminal);
        repository.commitJobTerminalState(terminal);

        assertEquals(1, state.finishedJobs().size());
    }

    @Test
    void aFailedSlotReleaseRollsBackTheWholeTerminalCommit() {
        submit(1);
        submit(2);
        repository.assignSlot("slot-a", 1, 0);

        assertThrows(
                MetadataInvariantException.class,
                () ->
                        repository.commitJobTerminalState(
                                new JobTerminalState(
                                        2,
                                        JobLifecycleState.FINISHED,
                                        300,
                                        "v",
                                        "m",
                                        Collections.singletonList("slot-a"))));

        assertEquals(JobLifecycleState.CREATED, repository.job(2).get().getState());
        assertTrue(state.finishedJobs().isEmpty());
        assertEquals(1, repository.slot("slot-a").get().getJobId());
    }

    @Test
    void recordsAndReadsCheckpoints() {
        submit(1);
        repository.recordCheckpointCompleted(1, 0, 4, 400);

        assertEquals(4L, repository.lastCompletedCheckpoint(1, 0).get());
        assertFalse(repository.lastCompletedCheckpoint(1, 1).isPresent());
    }

    @Test
    void removesATerminalJob() {
        submit(1);
        repository.commitJobStateChange(1, JobLifecycleState.CANCELED, 200);
        repository.removeJob(1);

        assertFalse(repository.job(1).isPresent());
    }
}
