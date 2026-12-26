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

package org.apache.seatunnel.engine.server.task.operation;

import org.apache.seatunnel.api.source.MetricAccuracy;
import org.apache.seatunnel.api.source.MetricValue;
import org.apache.seatunnel.api.source.SourceEnumeratorMetrics;
import org.apache.seatunnel.api.source.SourcePosition;
import org.apache.seatunnel.api.source.SourceReaderMetrics;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressEnvelope;
import org.apache.seatunnel.engine.server.observability.cdc.CdcProgressOwner;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.BufferObjectDataOutput;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class ReportCdcProgressOperationSerializationTest {

    private final InternalSerializationService serializationService =
            (InternalSerializationService) new DefaultSerializationServiceBuilder().build();

    @AfterEach
    void tearDown() {
        serializationService.dispose();
    }

    @Test
    void preservesLegacyAndDeploymentAwareLivenessProbes() {
        TaskGroupLocation group = new TaskGroupLocation(1L, 2, 3L);
        CheckTaskGroupIsExecutingOperation legacy = new CheckTaskGroupIsExecutingOperation(group);
        CheckTaskGroupIsExecutingOperation progress =
                new CheckTaskGroupIsExecutingOperation(group, true);
        Assertions.assertNotEquals(legacy.getClassId(), progress.getClassId());
        for (CheckTaskGroupIsExecutingOperation probe : Arrays.asList(legacy, progress)) {
            CheckTaskGroupIsExecutingOperation restored =
                    serializationService.toObject(serializationService.toData(probe));
            Assertions.assertEquals(probe.getClassId(), restored.getClassId());
        }
    }

    @Test
    void readerFieldsAndAccuracySurviveTransport() {
        for (MetricAccuracy accuracy : MetricAccuracy.values()) {
            SourcePosition position =
                    new SourcePosition(
                            "MYSQL_BINLOG", 1, Collections.singletonMap("file", "binlog.000001"));
            MetricValue<SourcePosition> value;
            switch (accuracy) {
                case EXACT:
                    value = MetricValue.exact(position);
                    break;
                case BEST_EFFORT:
                    value = MetricValue.bestEffort(position);
                    break;
                case UNAVAILABLE:
                    value = MetricValue.unavailable();
                    break;
                case UNSUPPORTED:
                    value = MetricValue.unsupported();
                    break;
                default:
                    throw new AssertionError(accuracy);
            }
            SourceReaderMetrics metrics =
                    new SourceReaderMetrics(
                            "CATCH_UP",
                            "split-甲",
                            value,
                            123L,
                            90L,
                            Collections.singletonMap("connector", "MySQL-CDC"));
            CdcProgressEnvelope<?> result =
                    roundTrip(
                            new CdcProgressEnvelope<>(
                                    CdcProgressOwner.READER,
                                    taskLocation(),
                                    5L,
                                    6L,
                                    7L,
                                    8L,
                                    metrics));
            Assertions.assertEquals(CdcProgressOwner.READER, result.getOwner());
            Assertions.assertEquals(taskLocation(), result.getTaskLocation());
            Assertions.assertEquals(5L, result.getSourceVertexId());
            Assertions.assertEquals(6L, result.getExecutionAttemptId());
            Assertions.assertEquals(7L, result.getReportSequence());
            Assertions.assertEquals(8L, result.getObservedAt());
            SourceReaderMetrics restored = (SourceReaderMetrics) result.getReport();
            Assertions.assertEquals(metrics.getPhase(), restored.getPhase());
            Assertions.assertEquals(metrics.getActiveSplitId(), restored.getActiveSplitId());
            Assertions.assertEquals(value, restored.getPosition());
            Assertions.assertEquals(123L, restored.getLastPositionChangeAt());
            Assertions.assertEquals(90L, restored.getLastSourceEventAt());
            Assertions.assertEquals(metrics.getDetails(), restored.getDetails());
        }
    }

    @Test
    void enumeratorCountsPreserveOrderAndQuality() {
        SourceEnumeratorMetrics metrics =
                new SourceEnumeratorMetrics(
                        "ASSIGNING",
                        MetricValue.exact(7),
                        MetricValue.exact(5),
                        MetricValue.exact(3),
                        MetricValue.exact(2),
                        MetricValue.bestEffort(1),
                        Collections.emptyMap());
        CdcProgressEnvelope<?> result =
                roundTrip(
                        new CdcProgressEnvelope<>(
                                CdcProgressOwner.ENUMERATOR,
                                taskLocation(),
                                5L,
                                6L,
                                7L,
                                8L,
                                metrics));
        SourceEnumeratorMetrics restored = (SourceEnumeratorMetrics) result.getReport();
        Assertions.assertEquals(metrics.getPhase(), restored.getPhase());
        Assertions.assertEquals(metrics.getAssignedSplitCount(), restored.getAssignedSplitCount());
        Assertions.assertEquals(metrics.getPendingSplitCount(), restored.getPendingSplitCount());
        Assertions.assertEquals(metrics.getInFlightSplitCount(), restored.getInFlightSplitCount());
        Assertions.assertEquals(
                metrics.getCompletedSplitCount(), restored.getCompletedSplitCount());
        Assertions.assertEquals(metrics.getUnsplitUnitCount(), restored.getUnsplitUnitCount());
    }

    @Test
    void rejectsUnknownOwnerAndOversizedFieldsBeforeAllocation() throws IOException {
        for (int length : new int[] {-1, 1, 33, Integer.MAX_VALUE}) {
            BufferObjectDataOutput output = serializationService.createObjectDataOutput();
            output.writeInt(length);
            output.writeChar('x');
            BufferObjectDataInput input =
                    serializationService.createObjectDataInput(output.toByteArray());
            Assertions.assertThrows(
                    IOException.class, () -> CdcProgressReportSerializer.readEnvelope(input));
        }
        SourceReaderMetrics oversized =
                new SourceReaderMetrics(
                        "READING",
                        "split",
                        MetricValue.exact(
                                new SourcePosition(
                                        "TEST",
                                        1,
                                        Collections.singletonMap("offset", "x".repeat(65537)))),
                        1L,
                        null,
                        Collections.emptyMap());
        SourceReaderMetrics other =
                new SourceReaderMetrics(
                        "READING",
                        "other",
                        MetricValue.exact(
                                new SourcePosition(
                                        "TEST", 1, Collections.singletonMap("offset", "123"))),
                        1L,
                        null,
                        Collections.emptyMap());
        ReportCdcProgressOperation batch =
                new ReportCdcProgressOperation(
                        Arrays.asList(
                                new CdcProgressEnvelope<>(
                                        CdcProgressOwner.READER,
                                        taskLocation(),
                                        1,
                                        2,
                                        3,
                                        4,
                                        oversized),
                                new CdcProgressEnvelope<>(
                                        CdcProgressOwner.READER,
                                        taskLocation(),
                                        2,
                                        2,
                                        3,
                                        4,
                                        other)));
        ReportCdcProgressOperation restored =
                serializationService.toObject(serializationService.toData(batch));
        List<?> decoded = reports(restored);
        Assertions.assertEquals(2, decoded.size());
        SourceReaderMetrics first =
                (SourceReaderMetrics) ((CdcProgressEnvelope<?>) decoded.get(0)).getReport();
        SourceReaderMetrics second =
                (SourceReaderMetrics) ((CdcProgressEnvelope<?>) decoded.get(1)).getReport();
        Assertions.assertEquals(MetricAccuracy.UNAVAILABLE, first.getPosition().getAccuracy());
        Assertions.assertEquals("READING", first.getPhase());
        Assertions.assertEquals(other.getPosition(), second.getPosition());
    }

    @Test
    void testEmptyReportListsArePreservedAfterSerialization() {
        ReportCdcProgressOperation original =
                new ReportCdcProgressOperation(Collections.emptyList());

        Data data = serializationService.toData(original);
        ReportCdcProgressOperation restored = serializationService.toObject(data);

        Assertions.assertTrue(reports(restored).isEmpty());
    }

    @Test
    void testEmptyReportBatchIsPreservedAfterSerialization() {
        CdcProgressReportBatch original = new CdcProgressReportBatch(Collections.emptyList());

        Data data = serializationService.toData(original);
        CdcProgressReportBatch restored = serializationService.toObject(data);

        Assertions.assertTrue(restored.getReports().isEmpty());
    }

    @Test
    void testEnumeratorCollectionRequestIsPreservedAfterSerialization() {
        List<TaskGroupLocation> locations =
                Arrays.asList(new TaskGroupLocation(1L, 2, 3L), new TaskGroupLocation(4L, 5, 6L));
        CollectCdcEnumeratorProgressOperation original =
                new CollectCdcEnumeratorProgressOperation(locations);

        Data data = serializationService.toData(original);
        CollectCdcEnumeratorProgressOperation restored = serializationService.toObject(data);

        List<?> taskGroupLocations =
                ReflectionUtils.getField(restored, "taskGroupLocations")
                        .map(field -> (List<?>) field)
                        .orElseThrow(() -> new AssertionError("Missing taskGroupLocations field"));
        Assertions.assertEquals(locations, taskGroupLocations);
    }

    @Test
    void testEmptyEnumeratorCollectionRequestIsPreservedAfterSerialization() {
        CollectCdcEnumeratorProgressOperation original =
                new CollectCdcEnumeratorProgressOperation(Collections.emptyList());
        CollectCdcEnumeratorProgressOperation restored =
                serializationService.toObject(serializationService.toData(original));

        Assertions.assertEquals(
                Collections.emptyList(),
                ReflectionUtils.getField(restored, "taskGroupLocations")
                        .orElseThrow(() -> new AssertionError("Missing taskGroupLocations field")));
    }

    @Test
    void testEnumeratorCollectionRequestRejectsTruncatedGroup() throws IOException {
        BufferObjectDataOutput output = serializationService.createObjectDataOutput();
        output.writeInt(1);
        output.writeLong(1L);
        BufferObjectDataInput input =
                serializationService.createObjectDataInput(output.toByteArray());

        Assertions.assertThrows(
                IOException.class,
                () -> new CollectCdcEnumeratorProgressOperation().readInternal(input));
    }

    @Test
    void testRejectsNegativeCollectionSize() throws IOException {
        BufferObjectDataOutput output = serializationService.createObjectDataOutput();
        output.writeInt(-1);
        BufferObjectDataInput input =
                serializationService.createObjectDataInput(output.toByteArray());

        IOException exception =
                Assertions.assertThrows(
                        IOException.class,
                        () -> CdcProgressReportSerializer.readSize(input, "report"));

        Assertions.assertEquals("Invalid CDC progress report count: -1", exception.getMessage());
    }

    private CdcProgressEnvelope<?> roundTrip(CdcProgressEnvelope<?> envelope) {
        ReportCdcProgressOperation operation =
                new ReportCdcProgressOperation(Collections.singletonList(envelope));
        ReportCdcProgressOperation restored =
                serializationService.toObject(serializationService.toData(operation));
        return (CdcProgressEnvelope<?>) reports(restored).get(0);
    }

    private TaskLocation taskLocation() {
        return new TaskLocation(new TaskGroupLocation(1L, 2, 3L), 4L, 0);
    }

    @SuppressWarnings("unchecked")
    private List<?> reports(ReportCdcProgressOperation operation) {
        return ReflectionUtils.getField(operation, "reports")
                .map(field -> (List<Object>) field)
                .orElseThrow(() -> new AssertionError("Missing reports field"));
    }
}
