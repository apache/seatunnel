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

package org.apache.seatunnel.engine.server.observability.cdc;

import org.apache.seatunnel.api.cdc.CdcEnumeratorProgressReport;
import org.apache.seatunnel.api.cdc.CdcProgressAccuracy;
import org.apache.seatunnel.api.cdc.CdcProgressLifecycle;
import org.apache.seatunnel.api.cdc.CdcProgressValue;
import org.apache.seatunnel.api.cdc.CdcReaderProgressReport;
import org.apache.seatunnel.api.cdc.CdcSnapshotAssignmentStatus;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.hazelcast.cluster.Address;

import java.util.Arrays;
import java.util.Collections;
import java.util.stream.Stream;

class CdcProgressServiceTest {

    @Test
    void removedPipelineCannotBeResurrectedByLateReports() {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));
        CdcProgressEnvelope<CdcReaderProgressReport> report =
                readerEnvelope(taskLocation(1L, 2, 0), 10L, 100L, 1L, "late");
        service.updateReports(Collections.singletonList(report));
        Assertions.assertEquals(1, service.getReaderReports(1L, 2, 10L).size());
        service.removePipeline(new PipelineLocation(1L, 2));
        service.updateReports(Collections.singletonList(report));
        Assertions.assertTrue(service.getReaderReports(1L, 2, 10L).isEmpty());
    }

    @Test
    void testEnvelopeRejectsMismatchedOwnerAndPayload() {
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () ->
                        new CdcProgressEnvelope<>(
                                CdcProgressOwner.ENUMERATOR,
                                taskLocation(1L, 2, 0),
                                10L,
                                100L,
                                1L,
                                1_000L,
                                readerReport("split")));
    }

    @Test
    void testRejectsStaleSequenceAndPreviousExecutionAttempt() {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));
        TaskLocation taskLocation = taskLocation(1L, 2, 0);

        service.updateReports(
                Arrays.asList(
                        readerEnvelope(taskLocation, 10L, 100L, 2L, "newer-sequence"),
                        readerEnvelope(taskLocation, 10L, 100L, 1L, "stale-sequence")));
        CdcProgressEnvelope<CdcReaderProgressReport> stored =
                service.getReaderReports(1L, 2, 10L).get(0);
        Assertions.assertEquals(2L, stored.getReportSequence());
        Assertions.assertEquals("newer-sequence", stored.getReport().getActiveSplitId());

        service.updateReports(
                Collections.singletonList(
                        readerEnvelope(taskLocation, 10L, 100L, 2L, "duplicate-sequence")));
        stored = service.getReaderReports(1L, 2, 10L).get(0);
        Assertions.assertEquals(2L, stored.getReportSequence());
        Assertions.assertEquals("newer-sequence", stored.getReport().getActiveSplitId());

        service.updateReports(
                Collections.singletonList(
                        readerEnvelope(taskLocation, 10L, 100L, 3L, "next-sequence")));
        stored = service.getReaderReports(1L, 2, 10L).get(0);
        Assertions.assertEquals(3L, stored.getReportSequence());
        Assertions.assertEquals("next-sequence", stored.getReport().getActiveSplitId());

        service.updateReports(
                Collections.singletonList(
                        readerEnvelope(taskLocation, 10L, 101L, 1L, "new-attempt")));
        stored = service.getReaderReports(1L, 2, 10L).get(0);
        Assertions.assertEquals(101L, stored.getExecutionAttemptId());
        Assertions.assertEquals(1L, stored.getReportSequence());
        Assertions.assertEquals("new-attempt", stored.getReport().getActiveSplitId());

        service.updateReports(
                Collections.singletonList(
                        readerEnvelope(taskLocation, 10L, 100L, 3L, "old-attempt")));
        stored = service.getReaderReports(1L, 2, 10L).get(0);
        Assertions.assertEquals(101L, stored.getExecutionAttemptId());
        Assertions.assertEquals(1L, stored.getReportSequence());
        Assertions.assertEquals("new-attempt", stored.getReport().getActiveSplitId());
    }

    @Test
    void testKeepsSourceVerticesAndReaderIndexesSeparate() {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));

        service.updateReports(
                Arrays.asList(
                        readerEnvelope(taskLocation(1L, 2, 0), 10L, 100L, 1L, "source-10-0"),
                        readerEnvelope(taskLocation(1L, 2, 1), 10L, 100L, 1L, "source-10-1"),
                        readerEnvelope(taskLocation(1L, 2, 0), 11L, 100L, 1L, "source-11-0")));

        Assertions.assertEquals(2, service.getReaderReports(1L, 2, 10L).size());
        Assertions.assertEquals(1, service.getReaderReports(1L, 2, 11L).size());
    }

    @Test
    void testRejectsStaleEnumeratorReports() {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));
        TaskLocation taskLocation = taskLocation(1L, 2, 0);

        service.updateReports(
                Arrays.asList(
                        enumeratorEnvelope(taskLocation, 10L, 100L, 2L, 1_000L),
                        enumeratorEnvelope(taskLocation, 10L, 100L, 1L, 2_000L)));
        CdcProgressEnvelope<CdcEnumeratorProgressReport> stored =
                service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(2L, stored.getReportSequence());
        Assertions.assertEquals(1_000L, stored.getObservedAt());

        service.updateReports(
                Collections.singletonList(enumeratorEnvelope(taskLocation, 10L, 100L, 2L, 3_000L)));
        stored = service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(2L, stored.getReportSequence());
        Assertions.assertEquals(1_000L, stored.getObservedAt());

        service.updateReports(
                Collections.singletonList(enumeratorEnvelope(taskLocation, 10L, 100L, 3L, 500L)));
        stored = service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(3L, stored.getReportSequence());
        Assertions.assertEquals(500L, stored.getObservedAt());

        service.updateReports(
                Collections.singletonList(enumeratorEnvelope(taskLocation, 10L, 101L, 1L, 1_000L)));
        stored = service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(101L, stored.getExecutionAttemptId());
        Assertions.assertEquals(1L, stored.getReportSequence());
        Assertions.assertEquals(1_000L, stored.getObservedAt());

        service.updateReports(
                Collections.singletonList(enumeratorEnvelope(taskLocation, 10L, 100L, 3L, 3_000L)));
        stored = service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(101L, stored.getExecutionAttemptId());
        Assertions.assertEquals(1L, stored.getReportSequence());
        Assertions.assertEquals(1_000L, stored.getObservedAt());
    }

    @Test
    void testPipelineCleanupRemovesOnlyMatchingReports() {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));
        service.registerPipeline(new PipelineLocation(1L, 3));
        service.updateReports(
                Arrays.asList(
                        readerEnvelope(taskLocation(1L, 2, 0), 10L, 100L, 1L, "removed"),
                        readerEnvelope(taskLocation(1L, 3, 0), 10L, 100L, 1L, "retained")));
        service.updateReports(
                Arrays.asList(
                        enumeratorEnvelope(taskLocation(1L, 2, 0), 10L, 100L, 1L, 1_000L),
                        enumeratorEnvelope(taskLocation(1L, 3, 0), 10L, 100L, 1L, 1_000L)));

        service.removePipeline(new PipelineLocation(1L, 2));

        Assertions.assertTrue(service.getReaderReports(1L, 2, 10L).isEmpty());
        Assertions.assertEquals(1, service.getReaderReports(1L, 3, 10L).size());
        Assertions.assertNull(service.getEnumeratorReport(1L, 2, 10L));
        Assertions.assertNotNull(service.getEnumeratorReport(1L, 3, 10L));
    }

    @ParameterizedTest
    @MethodSource("newerNonExactReports")
    void testReportOrderingDoesNotPreferExactValues(
            long executionAttemptId, long sequence, CdcProgressValue<Integer> value) {
        CdcProgressService service = new CdcProgressService();
        service.registerPipeline(new PipelineLocation(1L, 2));
        TaskLocation taskLocation = taskLocation(1L, 2, 0);
        CdcProgressEnvelope<CdcEnumeratorProgressReport> older =
                enumeratorEnvelope(taskLocation, 10L, 100L, 2L, 1_000L, CdcProgressValue.exact(9));
        service.updateReports(Collections.singletonList(older));
        Assertions.assertEquals(
                CdcProgressAccuracy.EXACT,
                service.getEnumeratorReport(1L, 2, 10L)
                        .getReport()
                        .getRemainingUnchunkedTableCount()
                        .getAccuracy());

        service.updateReports(
                Collections.singletonList(
                        enumeratorEnvelope(
                                taskLocation, 10L, executionAttemptId, sequence, 2_000L, value)));
        CdcProgressEnvelope<CdcEnumeratorProgressReport> stored =
                service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(executionAttemptId, stored.getExecutionAttemptId());
        Assertions.assertEquals(sequence, stored.getReportSequence());
        Assertions.assertEquals(2_000L, stored.getObservedAt());
        Assertions.assertEquals(
                value.getAccuracy(),
                stored.getReport().getRemainingUnchunkedTableCount().getAccuracy());
        Assertions.assertEquals(
                value.getValue(), stored.getReport().getRemainingUnchunkedTableCount().getValue());

        // Neither a later observation time nor exact quality can override ordering identity.
        service.updateReports(
                Collections.singletonList(
                        enumeratorEnvelope(
                                taskLocation, 10L, 100L, 2L, 3_000L, CdcProgressValue.exact(9))));
        stored = service.getEnumeratorReport(1L, 2, 10L);
        Assertions.assertEquals(executionAttemptId, stored.getExecutionAttemptId());
        Assertions.assertEquals(sequence, stored.getReportSequence());
        Assertions.assertEquals(2_000L, stored.getObservedAt());
        Assertions.assertEquals(
                value.getAccuracy(),
                stored.getReport().getRemainingUnchunkedTableCount().getAccuracy());
        Assertions.assertEquals(
                value.getValue(), stored.getReport().getRemainingUnchunkedTableCount().getValue());
        Assertions.assertEquals(
                CdcProgressAccuracy.EXACT,
                older.getReport().getRemainingUnchunkedTableCount().getAccuracy());
    }

    @Test
    void masterCleanupRejectsLateReportsUntilPipelineIsRegisteredAgain() {
        CdcProgressService service = new CdcProgressService();
        PipelineLocation pipeline = new PipelineLocation(1L, 2);
        CdcProgressEnvelope<CdcReaderProgressReport> report =
                readerEnvelope(taskLocation(1L, 2, 0), 10L, 100L, 1L, "old");
        service.updateReports(Collections.singletonList(report));
        Assertions.assertTrue(service.getReaderReports(1L, 2, 10L).isEmpty());
        service.registerPipeline(pipeline);
        service.updateReports(Collections.singletonList(report));
        Assertions.assertEquals(1, service.getReaderReports(1L, 2, 10L).size());
        service.clear();
        service.updateReports(Collections.singletonList(report));
        Assertions.assertTrue(service.getReaderReports(1L, 2, 10L).isEmpty());
        service.activate();
        service.registerPipeline(pipeline);
        service.updateReports(
                Collections.singletonList(
                        readerEnvelope(taskLocation(1L, 2, 0), 10L, 101L, 1L, "restored")));
        Assertions.assertEquals(
                "restored",
                service.getReaderReports(1L, 2, 10L).get(0).getReport().getActiveSplitId());
    }

    private static Stream<Arguments> newerNonExactReports() {
        return Stream.of(
                Arguments.of(100L, 3L, CdcProgressValue.bestEffort(7)),
                Arguments.of(100L, 3L, CdcProgressValue.unsupported()),
                Arguments.of(101L, 1L, CdcProgressValue.bestEffort(7)),
                Arguments.of(101L, 1L, CdcProgressValue.unsupported()));
    }

    @Test
    void acceptsOnlyAssignedWorkerTaskRoleAndAttemptAcrossReplacement() throws Exception {
        CdcProgressService store = new CdcProgressService();
        CdcProgressService.Generation generation = store.getGeneration();
        CdcProgressService.Owner owner = store.newOwner();
        PipelineLocation pipeline = new PipelineLocation(1L, 2);
        TaskLocation task = taskLocation(1L, 2, 0);
        Address worker = new Address("127.0.0.1", 5801);
        store.registerPipeline(generation, pipeline, owner);
        store.bindTask(generation, owner, task, CdcProgressOwner.READER, 41L, worker, 7L);
        CdcProgressEnvelope<CdcReaderProgressReport> sample =
                readerEnvelope(task, 41L, 7L, 1L, "sample");
        store.acceptReports(
                generation,
                new Address("127.0.0.1", 5802),
                CdcProgressOwner.READER,
                Collections.singletonList(sample));
        store.acceptReports(
                generation, worker, CdcProgressOwner.ENUMERATOR, Collections.singletonList(sample));
        store.acceptReports(
                generation,
                worker,
                CdcProgressOwner.READER,
                Arrays.asList(
                        readerEnvelope(task, 41L, 8L, 1L, "unknown-attempt"),
                        readerEnvelope(taskLocation(1L, 2, 1), 41L, 7L, 1L, "unknown-task"),
                        readerEnvelope(
                                new TaskLocation(task.getTaskGroupLocation(), 2L, 0),
                                41L,
                                7L,
                                1L,
                                "other-id"),
                        readerEnvelope(task, 42L, 7L, 1L, "unknown-source")));
        Assertions.assertTrue(store.getReaderReports(1L, 2, 41L).isEmpty());
        Assertions.assertTrue(store.getReaderReports(1L, 2, 42L).isEmpty());
        store.acceptReports(
                generation, worker, CdcProgressOwner.READER, Collections.singletonList(sample));
        Assertions.assertSame(sample, store.getReaderReports(1L, 2, 41L).get(0));
        store.registerPipeline(generation, pipeline, store.newOwner());
        store.bindTask(generation, owner, task, CdcProgressOwner.READER, 41L, worker, 7L);
        store.acceptReports(
                generation, worker, CdcProgressOwner.READER, Collections.singletonList(sample));
        Assertions.assertTrue(store.getReaderReports(1L, 2, 41L).isEmpty());
    }

    private CdcProgressEnvelope<CdcReaderProgressReport> readerEnvelope(
            TaskLocation taskLocation,
            long sourceVertexId,
            long executionAttemptId,
            long sequence,
            String splitId) {
        CdcReaderProgressReport report = readerReport(splitId);
        return new CdcProgressEnvelope<>(
                CdcProgressOwner.READER,
                taskLocation,
                sourceVertexId,
                executionAttemptId,
                sequence,
                1000L,
                report);
    }

    private CdcReaderProgressReport readerReport(String splitId) {
        return new CdcReaderProgressReport(
                "MySQL-CDC",
                CdcProgressLifecycle.INCREMENTAL,
                splitId,
                CdcProgressValue.unavailable(),
                CdcProgressValue.unsupported(),
                CdcProgressValue.unsupported(),
                0L,
                null);
    }

    private CdcProgressEnvelope<CdcEnumeratorProgressReport> enumeratorEnvelope(
            TaskLocation taskLocation,
            long sourceVertexId,
            long executionAttemptId,
            long sequence,
            long observedAt) {
        return enumeratorEnvelope(
                taskLocation,
                sourceVertexId,
                executionAttemptId,
                sequence,
                observedAt,
                CdcProgressValue.exact(0));
    }

    private CdcProgressEnvelope<CdcEnumeratorProgressReport> enumeratorEnvelope(
            TaskLocation taskLocation,
            long sourceVertexId,
            long executionAttemptId,
            long sequence,
            long observedAt,
            CdcProgressValue<Integer> remainingUnchunkedTableCount) {
        CdcEnumeratorProgressReport report =
                new CdcEnumeratorProgressReport(
                        "MySQL-CDC",
                        CdcSnapshotAssignmentStatus.ASSIGNING,
                        CdcProgressValue.exact(0),
                        CdcProgressValue.exact(0),
                        CdcProgressValue.exact(0),
                        CdcProgressValue.exact(0),
                        remainingUnchunkedTableCount,
                        Collections.emptyList());
        return new CdcProgressEnvelope<>(
                CdcProgressOwner.ENUMERATOR,
                taskLocation,
                sourceVertexId,
                executionAttemptId,
                sequence,
                observedAt,
                report);
    }

    private TaskLocation taskLocation(long jobId, int pipelineId, int taskIndex) {
        return new TaskLocation(new TaskGroupLocation(jobId, pipelineId, 1L), 1L, taskIndex);
    }
}
