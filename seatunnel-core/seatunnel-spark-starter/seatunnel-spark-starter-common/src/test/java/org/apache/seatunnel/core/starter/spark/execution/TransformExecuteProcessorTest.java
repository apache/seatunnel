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

package org.apache.seatunnel.core.starter.spark.execution;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;

import org.apache.spark.TaskContext;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.expressions.GenericRow;
import org.apache.spark.util.TaskCompletionListener;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class TransformExecuteProcessorTest {

    @Test
    void opensOnceAndClosesOnceOnTaskCompletion() {
        LifecycleTracker tracker = new LifecycleTracker();
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        function.initialize(taskContext);
        function.initialize(taskContext);

        Assertions.assertEquals(1, tracker.openCount);
        verify(taskContext, times(1)).addTaskCompletionListener(listener.capture());

        listener.getValue().onTaskCompletion(taskContext);
        listener.getValue().onTaskCompletion(taskContext);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void completionListenerSuppressesCloseFailure() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnClose = true;
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        function.initialize(taskContext);
        verify(taskContext).addTaskCompletionListener(listener.capture());

        Assertions.assertDoesNotThrow(() -> listener.getValue().onTaskCompletion(taskContext));
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void registersCleanupBeforeOpeningTransform() {
        LifecycleTracker tracker = new LifecycleTracker();
        tracker.failOnOpen = true;
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                createFunction(new TrackingMapTransform(tracker));
        TaskContext taskContext = mock(TaskContext.class);
        ArgumentCaptor<TaskCompletionListener> listener = registerCompletionListener(taskContext);

        Assertions.assertThrows(RuntimeException.class, () -> function.initialize(taskContext));
        verify(taskContext).addTaskCompletionListener(listener.capture());

        listener.getValue().onTaskCompletion(taskContext);
        Assertions.assertEquals(1, tracker.openCount);
        Assertions.assertEquals(1, tracker.closeCount);
    }

    @Test
    void releasesHeldRowsWhenThePartitionIsExhausted() throws Exception {
        CatalogTable table = intTable();
        MultiTableManager manager = new MultiTableManager(new CatalogTable[] {table});
        BatchingFlatMapTransform transform = new BatchingFlatMapTransform(2, table);
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                new TransformExecuteProcessor.TransformMapPartitionsFunction(
                        transform, manager, manager);
        TaskContext taskContext = mock(TaskContext.class);
        registerCompletionListener(taskContext);
        function.initialize(taskContext);

        Iterator<Row> output = function.call(rows(manager, 1, 2, 3).iterator());

        List<Object> ids = new ArrayList<>();
        // rows 1 and 2 leave as a full batch; row 3 is held and leaves through flush() once the
        // input is exhausted
        Assertions.assertTrue(output.hasNext());
        ids.add(id(manager, output.next()));
        ids.add(id(manager, output.next()));
        Assertions.assertEquals(0, transform.flushCount);
        Assertions.assertTrue(output.hasNext());
        Assertions.assertEquals(1, transform.flushCount);
        ids.add(id(manager, output.next()));
        Assertions.assertFalse(output.hasNext());
        Assertions.assertEquals(1, transform.flushCount);
        Assertions.assertEquals(Arrays.asList(1, 2, 3), ids);
        Assertions.assertTrue(transform.held.isEmpty());
    }

    @Test
    void mapTransformRowsPassThroughThePartition() throws Exception {
        CatalogTable table = intTable();
        MultiTableManager manager = new MultiTableManager(new CatalogTable[] {table});
        TransformExecuteProcessor.TransformMapPartitionsFunction function =
                new TransformExecuteProcessor.TransformMapPartitionsFunction(
                        new TrackingMapTransform(new LifecycleTracker()), manager, manager);
        TaskContext taskContext = mock(TaskContext.class);
        registerCompletionListener(taskContext);
        function.initialize(taskContext);

        Iterator<Row> output = function.call(rows(manager, 1, 2).iterator());
        List<Object> ids = new ArrayList<>();
        while (output.hasNext()) {
            ids.add(id(manager, output.next()));
        }
        Assertions.assertEquals(Arrays.asList(1, 2), ids);
        Assertions.assertFalse(function.call(Collections.<Row>emptyList().iterator()).hasNext());
    }

    private static CatalogTable intTable() {
        return CatalogTable.of(
                TableIdentifier.of("catalog", TablePath.of("db", "t")),
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, true, null, null))
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private static List<Row> rows(MultiTableManager manager, int... ids) throws Exception {
        List<Row> rows = new ArrayList<>();
        for (int id : ids) {
            rows.add(manager.convert(new SeaTunnelRow(new Object[] {id})));
        }
        return rows;
    }

    private static Object id(MultiTableManager manager, Row row) throws Exception {
        return manager.reconvert((GenericRow) row).getField(0);
    }

    /** Holds rows until {@code batchSize} are pending, like a transform batching model requests. */
    private static class BatchingFlatMapTransform
            implements SeaTunnelFlatMapTransform<SeaTunnelRow> {
        private final int batchSize;
        private final CatalogTable table;
        private final List<SeaTunnelRow> held = new ArrayList<>();
        private int flushCount;

        private BatchingFlatMapTransform(int batchSize, CatalogTable table) {
            this.batchSize = batchSize;
            this.table = table;
        }

        @Override
        public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
            held.add(row);
            return held.size() < batchSize ? Collections.emptyList() : release();
        }

        @Override
        public List<SeaTunnelRow> flush() {
            flushCount++;
            return release();
        }

        private List<SeaTunnelRow> release() {
            List<SeaTunnelRow> released = new ArrayList<>(held);
            held.clear();
            return released;
        }

        @Override
        public String getPluginName() {
            return "batching";
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return table;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.singletonList(table);
        }
    }

    private static TransformExecuteProcessor.TransformMapPartitionsFunction createFunction(
            SeaTunnelMapTransform<SeaTunnelRow> transform) {
        return new TransformExecuteProcessor.TransformMapPartitionsFunction(transform, null, null);
    }

    private static ArgumentCaptor<TaskCompletionListener> registerCompletionListener(
            TaskContext taskContext) {
        ArgumentCaptor<TaskCompletionListener> listener =
                ArgumentCaptor.forClass(TaskCompletionListener.class);
        doReturn(taskContext).when(taskContext).addTaskCompletionListener(listener.capture());
        return listener;
    }

    private static class LifecycleTracker {
        private int openCount;
        private int closeCount;
        private boolean failOnOpen;
        private boolean failOnClose;
    }

    private static class TrackingMapTransform implements SeaTunnelMapTransform<SeaTunnelRow> {
        private final LifecycleTracker tracker;

        private TrackingMapTransform(LifecycleTracker tracker) {
            this.tracker = tracker;
        }

        @Override
        public String getPluginName() {
            return "lifecycle-test";
        }

        @Override
        public void open() {
            tracker.openCount++;
            if (tracker.failOnOpen) {
                throw new RuntimeException("expected open failure");
            }
        }

        @Override
        public SeaTunnelRow map(SeaTunnelRow row) {
            return row;
        }

        @Override
        public CatalogTable getProducedCatalogTable() {
            return null;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.emptyList();
        }

        @Override
        public void close() {
            tracker.closeCount++;
            if (tracker.failOnClose) {
                throw new RuntimeException("expected close failure");
            }
        }
    }
}
