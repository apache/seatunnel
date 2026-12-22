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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

/**
 * Serialization round-trip tests verifying all {@code IdentifiedDataSerializable} archive records,
 * entry processors, and extended RPC/identity messages under Hazelcast's real serialization
 * service.
 */
public class MetricsArchiveSerializationTest {

    @Test
    public void testAllMetricsArchiveObjectsRoundTripThroughHazelcastSerialization() {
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
                        TaskStatusAckResponse.StateAck.STALE_EXECUTION,
                        TaskStatusAckResponse.SampleAck.ACCEPTED,
                        "accepted_for_old_run");
        TaskStatusAckResponse ackRt = roundTrip(serializationService, ack);
        Assertions.assertEquals(
                TaskStatusAckResponse.StateAck.STALE_EXECUTION, ackRt.getStateAck());
        Assertions.assertEquals(TaskStatusAckResponse.SampleAck.ACCEPTED, ackRt.getSampleAck());
        Assertions.assertEquals("accepted_for_old_run", ackRt.getDetail());

        ExecutionReceiptRecord.Key receiptKey =
                new ExecutionReceiptRecord.Key("run-x", location, 2);
        ExecutionReceiptRecord.Key receiptKeyRt = roundTrip(serializationService, receiptKey);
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

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        ExecutionReceiptEntryProcessor.init(101L, "member-1", 50_000L, 40_000L)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        ExecutionReceiptEntryProcessor.acceptSample(101L, summary)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        ExecutionReceiptEntryProcessor.seal(101L, summary, 52_000L, "note")));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        ExecutionReceiptEntryProcessor.delete(101L, 3L, false, 60_000L, 5_000L)));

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
        Assertions.assertNotNull(roundTrip(serializationService, op));

        CleanTaskGroupContextOperation cleanOp =
                new CleanTaskGroupContextOperation(location, "run-x", 2, 101L, true);
        Assertions.assertNotNull(roundTrip(serializationService, cleanOp));

        JobInfo jobInfo =
                new JobInfo(123456L, serializationService.toData("dummy-payload"), "run-x");
        JobInfo jobInfoRt = roundTrip(serializationService, jobInfo);
        Assertions.assertEquals("run-x", jobInfoRt.getJobRunId());
        Assertions.assertEquals(123456L, jobInfoRt.getInitializationTimestamp());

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
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        RunArchiveEntryProcessor.markExpiredCleanupDone(500L)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        RunArchiveEntryProcessor.deleteIfExpired(900L, 100L)));

        GroupStateRecord.Key gKey = new GroupStateRecord.Key("run-x", location);
        Assertions.assertEquals(gKey, roundTrip(serializationService, gKey));

        GroupStateRecord gRec = new GroupStateRecord(1L, 1, 101L, "member-1", 50_000L);
        GroupStateRecord gRecRt = roundTrip(serializationService, gRec);
        Assertions.assertEquals(101L, gRecRt.getCurrentExecutionId());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        GroupStateEntryProcessor.registerReplaceIntent(
                                2L, 1, 101L, 2, 102L, "member-2", 60_000L)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        GroupStateEntryProcessor.updateBackup(1, 101L, 5L, summary)));

        PipelineWorkRecord.Key wKey = new PipelineWorkRecord.Key("run-x", 2);
        Assertions.assertEquals(wKey, roundTrip(serializationService, wKey));

        PipelineHistoryRecord.Key hKey = new PipelineHistoryRecord.Key("run-x", 2);
        Assertions.assertEquals(hKey, roundTrip(serializationService, hKey));

        PipelineWorkRecord wRec =
                new PipelineWorkRecord(
                        "run-x", 1001L, 2, 1L, Collections.singleton(location), true, false);
        wRec.recordAuthorizedAttempt(location, 1, 101L, 50_000L, "member-1");
        PipelineWorkRecord wRecRt = roundTrip(serializationService, wRec);
        Assertions.assertEquals(2, wRecRt.getPipelineId());
        Assertions.assertEquals(1, wRecRt.getWorkerCleanTargets().size());

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineWorkEntryProcessor.advanceReclaimCursor(location, 1, 2)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineWorkEntryProcessor.setWaitDeadlineIfAbsent(77_000L)));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineWorkEntryProcessor.markSavepointRequired("sp-1")));
        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        PipelineWorkEntryProcessor.setInheritedBaseline(
                                blob, MetricsQuality.COMPLETE, null)));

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
        Assertions.assertNotNull(
                roundTrip(serializationService, PipelineHistoryEntryProcessor.deleteIfExpired()));

        SavepointBaselineRecord spRec =
                new SavepointBaselineRecord(
                        SavepointBaselineRecord.buildKey(1001L, "sp-1", 2),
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

        Assertions.assertNotNull(
                roundTrip(
                        serializationService,
                        new JobHistoryService.MetricsHistoryEntryProcessor(
                                JobMetrics.empty(), false)));
    }

    /** Decodes the actual two-field layout emitted by the release JobInfo writer. */
    @Test
    public void testLegacyJobInfoAndRestoreBudgetKeepTheirWireIds() {
        InternalSerializationService service = new DefaultSerializationServiceBuilder().build();
        Data payload = service.toData("previous-release");
        JobInfo legacy =
                new JobInfo() {
                    @Override
                    public int getClassId() {
                        return 4;
                    }

                    @Override
                    public void writeData(ObjectDataOutput out) throws IOException {
                        out.writeLong(1234L);
                        IOUtil.writeData(out, payload);
                    }
                };
        JobInfo decoded = service.toObject(service.toData(legacy));
        Assertions.assertEquals(1234L, decoded.getInitializationTimestamp());
        Assertions.assertEquals(payload, decoded.getJobImmutableInformation());
        Assertions.assertNull(decoded.getJobRunId());
        Assertions.assertEquals(JobDataSerializerHook.JOB_INFO, decoded.getClassId());
        Assertions.assertTrue(
                new TaskDataSerializerHook().createFactory().create(28)
                        instanceof ReportMetricsOperation);
        Assertions.assertTrue(
                new TaskDataSerializerHook()
                                .createFactory()
                                .create(TaskDataSerializerHook.TASK_STATUS_ACK_RESPONSE)
                        instanceof TaskStatusAckResponse);
    }

    @SuppressWarnings("unchecked")
    private static <T> T roundTrip(InternalSerializationService service, T obj) {
        Data data = service.toData(obj);
        return (T) service.toObject(data);
    }
}
