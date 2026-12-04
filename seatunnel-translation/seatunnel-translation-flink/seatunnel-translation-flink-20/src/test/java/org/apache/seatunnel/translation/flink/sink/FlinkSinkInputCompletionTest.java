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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Collections;
import java.util.Optional;

@Timeout(60)
class FlinkSinkInputCompletionTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void checkpointAndCleanupDoNotCompleteInput(boolean dirtyEnabled) throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer, dirtyEnabled)) {
            harness.prepareSnapshotPreBarrier(1L);
            harness.snapshot(1L, 0L);
            Mockito.verify(writer, Mockito.never()).finish();
        }
        Mockito.verify(writer, Mockito.never()).finish();
        Mockito.verify(writer).close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void realEndOfInputFinishesBeforePrepare(boolean dirtyEnabled) throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer, dirtyEnabled)) {
            harness.endInput();
            org.mockito.InOrder order = Mockito.inOrder(writer);
            order.verify(writer).finish();
            order.verify(writer).prepareCommit(1L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void incompleteInputFailsOperatorWithoutPreparingCommit(boolean dirtyEnabled) throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        IOException failure = new IOException("incomplete input");
        Mockito.doThrow(failure).when(writer).finish();
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer, dirtyEnabled)) {
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IOException.class, harness::endInput));
            Mockito.verify(writer, Mockito.never()).prepareCommit(Mockito.anyLong());
        }
        Mockito.verify(writer).close();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void restoredWriterWaitsForRealEndOfInput(boolean localCommitter, boolean dirtyEnabled)
            throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                recoverableSink(writer, localCommitter);
        OperatorSubtaskState snapshot = checkpoint(sink, dirtyEnabled);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                restored = open(sink, snapshot, dirtyEnabled)) {
            Mockito.verify(sink)
                    .restoreWriter(Mockito.any(), Mockito.eq(Collections.singletonList("pending")));
            Mockito.verify(writer, Mockito.never()).finish();
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {1L});
            restored.processElement(new StreamRecord<>(row));
            restored.prepareSnapshotPreBarrier(2L);
            restored.snapshot(2L, 0L);
            Mockito.verify(writer, Mockito.never()).finish();
            restored.endInput();
            org.mockito.InOrder order = Mockito.inOrder(writer);
            order.verify(writer).write(row);
            order.verify(writer).prepareCommit(2L);
            order.verify(writer).snapshotState(2L);
            order.verify(writer).finish();
            order.verify(writer).prepareCommit(3L);
        }
        Mockito.verify(writer).close();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void restoredWriterCleanupDoesNotCompleteInput(boolean localCommitter, boolean dirtyEnabled)
            throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                recoverableSink(writer, localCommitter);
        OperatorSubtaskState snapshot = checkpoint(sink, dirtyEnabled);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                restored = open(sink, snapshot, dirtyEnabled)) {
            Mockito.verify(sink)
                    .restoreWriter(Mockito.any(), Mockito.eq(Collections.singletonList("pending")));
            restored.prepareSnapshotPreBarrier(2L);
            restored.snapshot(2L, 0L);
        }
        Mockito.verify(writer, Mockito.never()).finish();
        Mockito.verify(writer).close();
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void restoredIncompleteInputFailsWithoutPreparingCommit(
            boolean localCommitter, boolean dirtyEnabled) throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        IOException failure = new IOException("incomplete restored input");
        Mockito.doThrow(failure).when(writer).finish();
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                recoverableSink(writer, localCommitter);
        OperatorSubtaskState snapshot = checkpoint(sink, dirtyEnabled);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                restored = open(sink, snapshot, dirtyEnabled)) {
            Mockito.verify(sink)
                    .restoreWriter(Mockito.any(), Mockito.eq(Collections.singletonList("pending")));
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IOException.class, restored::endInput));
            Mockito.verify(writer, Mockito.never()).prepareCommit(Mockito.anyLong());
            Mockito.verify(writer, Mockito.never()).snapshotState(Mockito.anyLong());
        }
        Mockito.verify(writer).close();
    }

    private SeaTunnelSink<SeaTunnelRow, String, String, String> recoverableSink(
            SinkWriter<SeaTunnelRow, String, String> restoredWriter, boolean localCommitter)
            throws IOException {
        SinkWriter<SeaTunnelRow, String, String> originalWriter = Mockito.mock(SinkWriter.class);
        Mockito.when(originalWriter.snapshotState(1L))
                .thenReturn(Collections.singletonList("pending"));
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink = sink(originalWriter);
        Mockito.when(sink.restoreWriter(Mockito.any(), Mockito.anyList()))
                .thenReturn(restoredWriter);
        Mockito.when(sink.createAggregatedCommitter())
                .thenReturn(Optional.of(Mockito.mock(SinkAggregatedCommitter.class)));
        if (localCommitter) {
            Mockito.when(sink.createCommitter())
                    .thenReturn(Optional.of(Mockito.mock(SinkCommitter.class)));
        }
        Mockito.when(sink.getCommitInfoSerializer())
                .thenReturn(Optional.of(new DefaultSerializer<>()));
        Mockito.when(sink.getAggregatedCommitInfoSerializer())
                .thenReturn(Optional.of(new DefaultSerializer<>()));
        return sink;
    }

    private OperatorSubtaskState checkpoint(
            SeaTunnelSink<SeaTunnelRow, String, String, String> sink, boolean dirtyEnabled)
            throws Exception {
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(sink, null, dirtyEnabled)) {
            harness.processElement(new StreamRecord<>(new SeaTunnelRow(new Object[] {0L})));
            harness.prepareSnapshotPreBarrier(1L);
            return harness.snapshot(1L, 0L);
        }
    }

    private OneInputStreamOperatorTestHarness<
                    SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
            open(SinkWriter<SeaTunnelRow, String, String> writer, boolean dirtyEnabled)
                    throws Exception {
        return open(sink(writer), null, dirtyEnabled);
    }

    private SeaTunnelSink<SeaTunnelRow, String, String, String> sink(
            SinkWriter<SeaTunnelRow, String, String> writer) throws IOException {
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                Mockito.mock(SeaTunnelSink.class);
        Mockito.when(sink.createWriter(Mockito.any())).thenReturn(writer);
        Mockito.when(sink.getWriterStateSerializer())
                .thenReturn(Optional.of(new DefaultSerializer<>()));
        return sink;
    }

    private OneInputStreamOperatorTestHarness<
                    SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
            open(
                    SeaTunnelSink<SeaTunnelRow, String, String, String> sink,
                    OperatorSubtaskState state,
                    boolean dirtyEnabled)
                    throws Exception {
        DirtyRecordCollector collector =
                dirtyEnabled
                        ? Mockito.mock(DirtyRecordCollector.class)
                        : NoOpDirtyRecordCollector.INSTANCE;
        FlinkSink<String, String, String> adapter =
                new FlinkSink<>(sink, Collections.emptyList(), 1, collector);
        OneInputStreamOperatorTestHarness<SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness =
                        new OneInputStreamOperatorTestHarness<>(
                                new SinkWriterOperatorFactory<>(adapter));
        try {
            harness.setup();
            harness.initializeState(state);
            harness.open();
            if (state == null) {
                Mockito.verify(sink)
                        .createWriter(
                                Mockito.argThat(
                                        context -> context.getDirtyRecordCollector() == collector));
            } else {
                Mockito.verify(sink)
                        .restoreWriter(
                                Mockito.argThat(
                                        context -> context.getDirtyRecordCollector() == collector),
                                Mockito.eq(Collections.singletonList("pending")));
            }
            return harness;
        } catch (Exception | Error failure) {
            try {
                harness.close();
            } catch (Exception closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }
}
