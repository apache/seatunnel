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

package org.apache.seatunnel.engine.server.metrics.archive;

import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.nio.charset.StandardCharsets;
import java.util.Collections;

/**
 * Serialization round-trip tests verifying all new {@code IdentifiedDataSerializable} records,
 * entry processors, and extended RPC/identity messages under Hazelcast's serialization service.
 */
public class MetricsArchiveSerializationTest {

    @Test
    public void testAllPhaseOneObjectsRoundTripThroughHazelcastSerialization() {
        InternalSerializationService serializationService =
                new DefaultSerializationServiceBuilder().build();

        TaskGroupLocation location = new TaskGroupLocation(1001L, 2, 3);
        byte[] blob = "metrics-blob-987".getBytes(StandardCharsets.UTF_8);
        String fingerprint =
                TerminalMetricsSnapshotBuilder.computeFingerprint(
                        "run-x:1001:2:3:1:101", MetricsQuality.PARTIAL, "truncated", true, 5, blob);
        TerminalMetricsSummary summary =
                new TerminalMetricsSummary(
                        TerminalMetricsSummary.CURRENT_SCHEMA_VERSION,
                        "run-x:1001:2:3:1:101",
                        fingerprint,
                        9999L,
                        7L,
                        MetricsQuality.PARTIAL,
                        "truncated",
                        true,
                        5,
                        blob);

        TerminalMetricsSummary summaryRt = roundTrip(serializationService, summary);
        Assertions.assertEquals(summary.getSampleId(), summaryRt.getSampleId());
        Assertions.assertEquals(summary.getContentFingerprint(), summaryRt.getContentFingerprint());
        Assertions.assertEquals(summary.getQuality(), summaryRt.getQuality());
        Assertions.assertEquals(summary.getDegradationReason(), summaryRt.getDegradationReason());
        Assertions.assertTrue(summaryRt.isTruncated());
        Assertions.assertEquals(5, summaryRt.getOmittedMeasurementCount());
        Assertions.assertArrayEquals(blob, summaryRt.getCompressedMetricsBlob());

        TaskStatusAckResponse ack =
                new TaskStatusAckResponse(
                        TaskStatusStateAck.STALE_EXECUTION,
                        TaskStatusSampleAck.ACCEPTED,
                        "accepted_for_old_run");
        TaskStatusAckResponse ackRt = roundTrip(serializationService, ack);
        Assertions.assertEquals(TaskStatusStateAck.STALE_EXECUTION, ackRt.getStateAck());
        Assertions.assertEquals(TaskStatusSampleAck.ACCEPTED, ackRt.getSampleAck());
        Assertions.assertEquals("accepted_for_old_run", ackRt.getDetail());

        ExecutionReceiptKey receiptKey = new ExecutionReceiptKey("run-x", location, 2);
        ExecutionReceiptKey receiptKeyRt = roundTrip(serializationService, receiptKey);
        Assertions.assertEquals(receiptKey, receiptKeyRt);
        Assertions.assertEquals(receiptKey.hashCode(), receiptKeyRt.hashCode());

        ExecutionReceiptRecord receiptRecord =
                new ExecutionReceiptRecord(101L, "member-1", 50_000L)
                        .withAcceptedSample(summary)
                        .withDecision(summary, MetricsQuality.PARTIAL, 51_000L, "decided");
        ExecutionReceiptRecord receiptRecordRt = roundTrip(serializationService, receiptRecord);
        Assertions.assertEquals(101L, receiptRecordRt.getExecutionId());
        Assertions.assertEquals("member-1", receiptRecordRt.getMemberUuid());
        Assertions.assertEquals(ExecutionReceiptRecord.Phase.DECIDED, receiptRecordRt.getPhase());
        Assertions.assertEquals(MetricsQuality.PARTIAL, receiptRecordRt.getDecidedQuality());
        Assertions.assertEquals(
                summary.getContentFingerprint(), receiptRecordRt.getAcceptedFingerprint());

        InitExecutionReceiptEntryProcessor initProc =
                new InitExecutionReceiptEntryProcessor(101L, "member-1", 50_000L, 40_000L);
        Assertions.assertNotNull(roundTrip(serializationService, initProc));

        AcceptTerminalSampleEntryProcessor acceptProc =
                new AcceptTerminalSampleEntryProcessor(101L, summary);
        Assertions.assertNotNull(roundTrip(serializationService, acceptProc));

        SealExecutionReceiptEntryProcessor sealProc =
                new SealExecutionReceiptEntryProcessor(101L, summary, 52_000L, "note");
        Assertions.assertNotNull(roundTrip(serializationService, sealProc));

        DeleteExecutionReceiptEntryProcessor deleteProc =
                new DeleteExecutionReceiptEntryProcessor(101L, 3L, false, 60_000L, 5_000L);
        Assertions.assertNotNull(roundTrip(serializationService, deleteProc));

        TaskGroupImmutableInformation deployInfo =
                new TaskGroupImmutableInformation(
                        1001L,
                        101L,
                        TaskGroupType.DEFAULT,
                        location,
                        "group-1",
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        "run-x",
                        2,
                        "member-1",
                        50_000L);
        TaskGroupImmutableInformation deployInfoRt = roundTrip(serializationService, deployInfo);
        Assertions.assertEquals("run-x", deployInfoRt.getJobRunId());
        Assertions.assertEquals(2, deployInfoRt.getAttemptSeq());
        Assertions.assertEquals("member-1", deployInfoRt.getTargetMemberUuid());
        Assertions.assertEquals(50_000L, deployInfoRt.getInitDeadlineMs());

        TaskExecutionState state =
                new TaskExecutionState(
                        location,
                        ExecutionState.FINISHED,
                        (String) null,
                        "run-x",
                        2,
                        101L,
                        "member-1",
                        summary);
        NotifyTaskStatusOperation op = new NotifyTaskStatusOperation(location, state, false, true);
        NotifyTaskStatusOperation opRt = roundTrip(serializationService, op);
        Assertions.assertNotNull(opRt);

        JobInfo jobInfo =
                new JobInfo(123456L, serializationService.toData("dummy-payload"), "run-x");
        JobInfo jobInfoRt = roundTrip(serializationService, jobInfo);
        Assertions.assertEquals("run-x", jobInfoRt.getJobRunId());
        Assertions.assertEquals(123456L, jobInfoRt.getInitializationTimestamp());

        // Run, group, pipeline, and savepoint archive records & entry processors (classIds 38..50)
        RunArchiveRecord runRec =
                new RunArchiveRecord("run-x", 1001L, Collections.singletonList(1), 1L, "sp-1");
        RunArchiveRecord runRecRt = roundTrip(serializationService, runRec);
        Assertions.assertEquals("run-x", runRecRt.getJobRunId());
        Assertions.assertEquals("sp-1", runRecRt.getSavepointId());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        RunArchiveEntryProcessor.markTerminal(
                                "FINISHED", 100L, 200L, 300L, 400L, 100L, "sp-1")));

        GroupStateKey gKey = new GroupStateKey("run-x", location);
        Assertions.assertEquals(gKey, roundTrip(serializationService, gKey));

        GroupStateRecord gRec = new GroupStateRecord(1L, 1, 101L, "member-1", 50_000L);
        GroupStateRecord gRecRt = roundTrip(serializationService, gRec);
        Assertions.assertEquals(101L, gRecRt.getCurrentExecutionId());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        GroupStateEntryProcessor.registerReplaceIntent(
                                2L, 1, 101L, 2, 102L, "member-2", 60_000L)));

        PipelineWorkKey wKey = new PipelineWorkKey("run-x", 2);
        Assertions.assertEquals(wKey, roundTrip(serializationService, wKey));

        PipelineHistoryKey hKey = new PipelineHistoryKey("run-x", 2);
        Assertions.assertEquals(hKey, roundTrip(serializationService, hKey));

        PipelineWorkRecord wRec =
                new PipelineWorkRecord(
                        "run-x", 1001L, 2, 1L, Collections.singleton(location), true, false);
        PipelineWorkRecord wRecRt = roundTrip(serializationService, wRec);
        Assertions.assertEquals(2, wRecRt.getPipelineId());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineWorkEntryProcessor.advanceReclaimCursor(location, 1, 2)));

        PipelineHistoryRecord hRec = new PipelineHistoryRecord("run-x", 1001L, 2, 1L);
        PipelineHistoryRecord hRecRt = roundTrip(serializationService, hRec);
        Assertions.assertEquals(PipelineHistoryRecord.Status.PENDING, hRecRt.getStatus());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineHistoryEntryProcessor.publishReady(
                                1L,
                                "commit-p2",
                                MetricsQuality.COMPLETE,
                                null,
                                false,
                                0,
                                blob,
                                fingerprint,
                                9999L,
                                10000L,
                                50000L)));

        SavepointBaselineRecord spRec =
                new SavepointBaselineRecord(
                        "1001:sp-1",
                        1001L,
                        "run-x",
                        "sp-1",
                        blob,
                        MetricsQuality.COMPLETE,
                        null,
                        1000L,
                        99999L);
        SavepointBaselineRecord spRecRt = roundTrip(serializationService, spRec);
        Assertions.assertEquals("sp-1", spRecRt.getSavepointId());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        SavepointBaselineEntryProcessor.claimInheritance("run-y", 2000L)));
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(InternalSerializationService service, T obj) {
        Data data = service.toData(obj);
        return (T) service.toObject(data);
    }
}
