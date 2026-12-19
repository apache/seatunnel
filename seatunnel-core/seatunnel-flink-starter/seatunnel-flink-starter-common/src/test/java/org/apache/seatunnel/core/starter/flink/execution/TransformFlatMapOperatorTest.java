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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;

import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** The operator releases held rows before a checkpoint barrier and at the end of the input. */
class TransformFlatMapOperatorTest {

    @Test
    void releasesHeldRowsBeforeTheBarrierAndAtEndOfInput() throws Exception {
        BatchingTransform transform = new BatchingTransform(3);
        try (OneInputStreamOperatorTestHarness<SeaTunnelRow, SeaTunnelRow> harness =
                harness(transform)) {
            harness.open();
            harness.processElement(new StreamRecord<>(row(1)));
            harness.processElement(new StreamRecord<>(row(2)));
            Assertions.assertTrue(harness.extractOutputValues().isEmpty());

            harness.prepareSnapshotPreBarrier(1L);
            Assertions.assertEquals(Arrays.asList(1, 2), values(harness.extractOutputValues()));
            Assertions.assertTrue(transform.held.isEmpty());

            harness.processElement(new StreamRecord<>(row(3)));
            harness.processElement(new StreamRecord<>(row(4)));
            harness.processElement(new StreamRecord<>(row(5)));
            Assertions.assertEquals(
                    Arrays.asList(1, 2, 3, 4, 5), values(harness.extractOutputValues()));

            harness.processElement(new StreamRecord<>(row(6)));
            harness.endInput();
            Assertions.assertEquals(
                    Arrays.asList(1, 2, 3, 4, 5, 6), values(harness.extractOutputValues()));
            Assertions.assertEquals(1, transform.openCount);
        }
        Assertions.assertEquals(1, transform.closeCount);
    }

    @Test
    void bufferedRowsUseTheTriggerTimestampOnlyForFullBatches() throws Exception {
        try (OneInputStreamOperatorTestHarness<SeaTunnelRow, SeaTunnelRow> harness =
                harness(new BatchingTransform(2))) {
            harness.open();
            harness.processElement(new StreamRecord<>(row(1), 10L));
            harness.processElement(new StreamRecord<>(row(2), 20L));
            harness.processElement(new StreamRecord<>(row(3), 30L));
            harness.prepareSnapshotPreBarrier(1L);
            harness.processElement(new StreamRecord<>(row(4), 40L));
            harness.endInput();

            var output = harness.extractOutputStreamRecords();
            Assertions.assertEquals(4, output.size());
            Assertions.assertEquals(20L, output.get(0).getTimestamp());
            Assertions.assertEquals(20L, output.get(1).getTimestamp());
            Assertions.assertFalse(output.get(2).hasTimestamp());
            Assertions.assertFalse(output.get(3).hasTimestamp());
        }
    }

    @Test
    void transformWithoutHeldRowsIsUnchangedByFlushes() throws Exception {
        BatchingTransform transform = new BatchingTransform(1);
        try (OneInputStreamOperatorTestHarness<SeaTunnelRow, SeaTunnelRow> harness =
                harness(transform)) {
            harness.open();
            harness.processElement(new StreamRecord<>(row(1)));
            harness.prepareSnapshotPreBarrier(1L);
            harness.endInput();
            Assertions.assertEquals(
                    Collections.singletonList(1), values(harness.extractOutputValues()));
        }
    }

    private static OneInputStreamOperatorTestHarness<SeaTunnelRow, SeaTunnelRow> harness(
            SeaTunnelFlatMapTransform<SeaTunnelRow> transform) throws Exception {
        return new OneInputStreamOperatorTestHarness<>(
                new TransformFlatMapOperator(
                        new TransformExecuteProcessor.ArrayFlatMap(transform)));
    }

    private static SeaTunnelRow row(int value) {
        return new SeaTunnelRow(new Object[] {value});
    }

    private static List<Object> values(List<SeaTunnelRow> rows) {
        List<Object> values = new ArrayList<>(rows.size());
        for (SeaTunnelRow row : rows) {
            values.add(row.getField(0));
        }
        return values;
    }

    private static class BatchingTransform implements SeaTunnelFlatMapTransform<SeaTunnelRow> {
        private final int batchSize;
        private final List<SeaTunnelRow> held = new ArrayList<>();
        private int openCount;
        private int closeCount;

        private BatchingTransform(int batchSize) {
            this.batchSize = batchSize;
        }

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            held.add(row);
            return held.size() < batchSize ? Collections.emptyList() : flush();
        }

        @Override
        public List<SeaTunnelRow> flush() {
            List<SeaTunnelRow> released = new ArrayList<>(held);
            held.clear();
            return released;
        }

        @Override
        public void open() {
            openCount++;
        }

        @Override
        public void close() {
            closeCount++;
        }

        @Override
        public String getPluginName() {
            return "batching";
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }
    }
}
