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
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.transformations.SinkV1Adapter;
import org.apache.flink.streaming.runtime.operators.sink.SinkWriterOperatorFactory;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.Collections;
import java.util.Optional;

class FlinkSinkInputCompletionTest {
    @Test
    void checkpointAndCleanupDoNotCompleteInput() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer)) {
            harness.prepareSnapshotPreBarrier(1L);
            harness.snapshot(1L, 0L);
            Mockito.verify(writer, Mockito.never()).finish();
        }
        Mockito.verify(writer, Mockito.never()).finish();
        Mockito.verify(writer).close();
    }

    @Test
    void realEndOfInputFinishesBeforePrepare() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer)) {
            harness.endInput();
            org.mockito.InOrder order = Mockito.inOrder(writer);
            order.verify(writer).finish();
            order.verify(writer).prepareCommit(1L);
        }
    }

    @Test
    void incompleteInputFailsOperatorWithoutPreparingCommit() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> writer = Mockito.mock(SinkWriter.class);
        IOException failure = new IOException("incomplete input");
        Mockito.doThrow(failure).when(writer).finish();
        try (OneInputStreamOperatorTestHarness<
                        SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness = open(writer)) {
            Assertions.assertSame(
                    failure, Assertions.assertThrows(IOException.class, harness::endInput));
            Mockito.verify(writer, Mockito.never()).prepareCommit(Mockito.anyLong());
        }
        Mockito.verify(writer).close();
    }

    private OneInputStreamOperatorTestHarness<
                    SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
            open(SinkWriter<SeaTunnelRow, String, String> writer) throws Exception {
        SeaTunnelSink<SeaTunnelRow, String, String, String> sink =
                Mockito.mock(SeaTunnelSink.class);
        Mockito.when(sink.createWriter(Mockito.any())).thenReturn(writer);
        Mockito.when(sink.getWriterStateSerializer())
                .thenReturn(Optional.of(new DefaultSerializer<>()));
        FlinkSink<SeaTunnelRow, String, String, String> legacy =
                new FlinkSink<>(sink, Collections.emptyList(), 1);
        OneInputStreamOperatorTestHarness<SeaTunnelRow, CommittableMessage<CommitWrapper<String>>>
                harness =
                        new OneInputStreamOperatorTestHarness<>(
                                new SinkWriterOperatorFactory<>(SinkV1Adapter.wrap(legacy)));
        harness.setup();
        harness.initializeState((org.apache.flink.runtime.checkpoint.OperatorSubtaskState) null);
        harness.open();
        return harness;
    }
}
