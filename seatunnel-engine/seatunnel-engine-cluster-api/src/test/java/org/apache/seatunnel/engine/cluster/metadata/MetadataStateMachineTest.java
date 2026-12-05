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

package org.apache.seatunnel.engine.cluster.metadata;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetadataStateMachineTest {

    private final MetadataStateMachine machine = new MetadataStateMachine();

    private void submit(long jobId) {
        machine.apply(
                new MetadataRecords.JobSubmitted(
                        jobId, "job-" + jobId, 100, JobLifecycleState.CREATED, "sha256:" + jobId));
    }

    @Test
    void appliesJobLifecycleAndRejectsChangesAfterTerminalState() {
        submit(1);
        machine.apply(new MetadataRecords.JobStateChanged(1, JobLifecycleState.RUNNING, 200));
        machine.apply(new MetadataRecords.JobStateChanged(1, JobLifecycleState.FINISHED, 300));

        assertTrue(machine.job(1).get().getState().isTerminal());
        assertEquals(JobLifecycleState.FINISHED, machine.job(1).get().getState());
        assertTrue(machine.runningJobIds().isEmpty());

        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.JobStateChanged(
                                        1, JobLifecycleState.FAILED, 400)));
        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.PipelineStateChanged(1, 0, "RUNNING", 400)));
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.CheckpointCompleted(1, 0, 1, 400)));
    }

    @Test
    void appliesABatchAtomically() {
        submit(1);

        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.applyBatch(
                                Arrays.asList(
                                        new MetadataRecords.JobStateChanged(
                                                1, JobLifecycleState.RUNNING, 200),
                                        new MetadataRecords.JobRemoved(1))));

        assertEquals(JobLifecycleState.CREATED, machine.job(1).get().getState());
        assertEquals(1, machine.snapshot().getJobs().size());
    }

    @Test
    void keepsSlotOwnershipExclusive() {
        submit(1);
        submit(2);
        machine.apply(new MetadataRecords.SlotAssigned("slot-a", 1, 0));

        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.SlotAssigned("slot-a", 2, 0)));
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.SlotReleased("slot-a", 2)));

        machine.apply(new MetadataRecords.SlotAssigned("slot-a", 1, 0));
        machine.apply(new MetadataRecords.SlotReleased("slot-a", 1));
        assertFalse(machine.slot("slot-a").isPresent());
    }

    @Test
    void requiresMonotonicCheckpoints() {
        submit(1);
        machine.apply(new MetadataRecords.CheckpointCompleted(1, 0, 5, 500));

        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.CheckpointCompleted(1, 0, 5, 600)));
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.CheckpointCompleted(1, 0, 4, 600)));

        machine.apply(new MetadataRecords.CheckpointCompleted(1, 0, 6, 700));
        assertEquals(Long.valueOf(6), machine.job(1).get().getLastCheckpoints().get(0L));
    }

    @Test
    void fencesWorkersAndAcceptsANewProcessInstance() {
        machine.apply(new MetadataRecords.WorkerRegistered("w1", "process-1", 5, "host-a:5801"));
        machine.apply(new MetadataRecords.WorkerRegistered("w1", "process-1", 5, "host-a:5801"));

        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.WorkerRegistered(
                                        "w1", "process-2", 5, "host-a:5801")));

        machine.apply(new MetadataRecords.WorkerFenced("w1", 5, "lease expired"));
        assertTrue(machine.worker("w1").get().isFenced());
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.WorkerFenced("w1", 5, "again")));
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.WorkerFenced("w1", 4, "older")));

        machine.apply(new MetadataRecords.WorkerRegistered("w1", "process-2", 6, "host-a:5801"));
        assertFalse(machine.worker("w1").get().isFenced());
        assertEquals("process-2", machine.worker("w1").get().getProcessInstanceId());

        machine.apply(new MetadataRecords.WorkerRemoved("w1"));
        assertFalse(machine.worker("w1").isPresent());
    }

    @Test
    void allocatesNonOverlappingIdBlocks() {
        machine.apply(new MetadataRecords.IdBlockAllocated(1, 100));
        assertEquals(101, machine.nextIdBlockStart());

        machine.apply(new MetadataRecords.IdBlockAllocated(101, 50));
        assertEquals(151, machine.nextIdBlockStart());

        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.IdBlockAllocated(150, 10)));
    }

    @Test
    void keepsFeatureLevelAndControllerSetMonotonic() {
        machine.apply(new MetadataRecords.FeatureLevelChanged(1));
        machine.apply(new MetadataRecords.FeatureLevelChanged(2));
        assertThrows(
                MetadataInvariantException.class,
                () -> machine.apply(new MetadataRecords.FeatureLevelChanged(2)));

        machine.apply(new MetadataRecords.ControllerSetChanged(Arrays.asList("c1", "c2")));
        assertEquals(Arrays.asList("c1", "c2"), machine.controllerIds());
        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.ControllerSetChanged(
                                        Arrays.asList("c1", "c1"))));
        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.ControllerSetChanged(Collections.emptyList())));
    }

    @Test
    void purgesOnlyFinishedJobsWithNoSlotsOrPendingCleanup() {
        submit(1);
        machine.apply(new MetadataRecords.JobStateChanged(1, JobLifecycleState.FINISHED, 200));
        machine.apply(
                new MetadataRecords.JobFinished(1, JobLifecycleState.FINISHED, 200, "v", "m"));
        machine.apply(new MetadataRecords.SlotAssigned("slot-a", 1, 0));

        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.PurgeFinishedJobs(
                                        Collections.singletonList(1L))));

        machine.apply(new MetadataRecords.SlotReleased("slot-a", 1));
        machine.apply(new MetadataRecords.CleanupPending(1, "pipeline"));
        assertThrows(
                MetadataInvariantException.class,
                () ->
                        machine.apply(
                                new MetadataRecords.PurgeFinishedJobs(
                                        Collections.singletonList(1L))));

        machine.apply(new MetadataRecords.CleanupDone(1, "pipeline"));
        machine.apply(new MetadataRecords.PurgeFinishedJobs(Collections.singletonList(1L)));

        assertFalse(machine.job(1).isPresent());
        assertTrue(machine.finishedJobs().isEmpty());
    }

    @Test
    void replaysIdenticallyOnEveryReplica() {
        List<MetadataRecord> log =
                Arrays.asList(
                        new MetadataRecords.JobSubmitted(
                                1, "job", 100, JobLifecycleState.CREATED, "digest"),
                        new MetadataRecords.JobStateChanged(1, JobLifecycleState.RUNNING, 200),
                        new MetadataRecords.SlotAssigned("slot-a", 1, 0),
                        new MetadataRecords.CheckpointCompleted(1, 0, 1, 300),
                        new MetadataRecords.PipelineStateChanged(1, 0, "RUNNING", 310),
                        new MetadataRecords.WorkerRegistered("w1", "p1", 1, "host:1"),
                        new MetadataRecords.WorkerFenced("w1", 1, "timeout"),
                        new MetadataRecords.IdBlockAllocated(1000, 100),
                        new MetadataRecords.FeatureLevelChanged(1),
                        new MetadataRecords.ControllerSetChanged(Arrays.asList("c1", "c2")),
                        new MetadataRecords.ConnectorJarRefChanged("jar", 1),
                        new MetadataRecords.ErrorHandlerCounterChanged(1, "errors", 3),
                        new MetadataRecords.JobStateChanged(1, JobLifecycleState.FINISHED, 400),
                        new MetadataRecords.JobFinished(
                                1, JobLifecycleState.FINISHED, 400, "vertex", "metrics"));

        MetadataStateMachine first = new MetadataStateMachine();
        MetadataStateMachine second = new MetadataStateMachine();
        first.applyBatch(log);
        second.applyBatch(log);

        assertArrayEquals(
                MetadataCodec.encodeSnapshot(first.snapshot()),
                MetadataCodec.encodeSnapshot(second.snapshot()));
    }
}
