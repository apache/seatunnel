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

package org.apache.seatunnel.engine.server.task.flow;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.ThreadSafeCounter;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.signal.FlushSignal;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.Record;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.Collector;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.core.starter.flowcontrol.FlowControlStrategy;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.actions.TransformChainAction;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.execution.TaskExecutionContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.task.SeaTunnelSourceCollector;
import org.apache.seatunnel.engine.server.task.SeaTunnelTask;
import org.apache.seatunnel.engine.server.trace.StainTraceConstants;
import org.apache.seatunnel.engine.server.trace.StainTracePayload;
import org.apache.seatunnel.engine.server.trace.StainTraceStage;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * A transform that holds rows back must release them before a checkpoint barrier, a flush signal or
 * a schema change event passes the transform stage; see {@link SeaTunnelFlatMapTransform#flush()}.
 */
class TransformFlowLifeCycleFlushTest {

    @Test
    void barrierReleasesHeldRowsBeforeItIsForwarded() {
        BatchingTransform batching = new BatchingTransform(3);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);

        flow.received(new Record<>(row(1)));
        flow.received(new Record<>(row(2)));
        Assertions.assertTrue(outputs.isEmpty(), "rows are held until the batch is full");

        CheckpointBarrier barrier = new CheckpointBarrier(7L, 0L, CheckpointType.CHECKPOINT_TYPE);
        flow.received(new Record<>(barrier));

        Assertions.assertEquals(Arrays.asList(1, 2), values(outputs.subList(0, 2)));
        Assertions.assertSame(barrier, outputs.get(2).getData());
        Assertions.assertEquals(3, outputs.size());
        Assertions.assertEquals(0, batching.held.size());
    }

    @Test
    void flushSignalReleasesHeldRowsBeforeItIsForwarded() {
        BatchingTransform batching = new BatchingTransform(3);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);

        flow.received(new Record<>(row(1)));
        FlushSignal signal = FlushSignal.of(1L, 1L);
        flow.received(new Record<>(signal));

        Assertions.assertEquals(Collections.singletonList(1), values(outputs.subList(0, 1)));
        Assertions.assertSame(signal, outputs.get(1).getData());
        Assertions.assertEquals(2, outputs.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedTimerFlushFailsSourceAndPreventsCheckpointAcknowledgement() throws Exception {
        IllegalStateException flushFailure = new IllegalStateException("batch inference failed");
        BatchingTransform batching =
                new BatchingTransform(3) {
                    private boolean fail = true;

                    @Override
                    public List<SeaTunnelRow> flush() {
                        List<SeaTunnelRow> released = super.flush();
                        if (fail) {
                            fail = false;
                            throw flushFailure;
                        }
                        return released;
                    }
                };
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> transform = flow(outputs, batching);

        TaskLocation location = new TaskLocation(new TaskGroupLocation(1, 1, 1), 0, 0);
        SeaTunnelTask task = Mockito.mock(SeaTunnelTask.class);
        TaskExecutionContext executionContext = Mockito.mock(TaskExecutionContext.class);
        TaskExecutionService executionService = Mockito.mock(TaskExecutionService.class);
        Mockito.when(task.getExecutionContext()).thenReturn(executionContext);
        Mockito.when(task.getTaskLocation()).thenReturn(location);
        Mockito.when(executionContext.getTaskExecutionService()).thenReturn(executionService);
        MetricsContext metrics = Mockito.mock(MetricsContext.class);
        SourceAction<SeaTunnelRow, SourceSplit, ?> action = Mockito.mock(SourceAction.class);
        SourceReader<SeaTunnelRow, SourceSplit> reader = Mockito.mock(SourceReader.class);
        SourceFlowLifeCycle<SeaTunnelRow, SourceSplit> source =
                new SourceFlowLifeCycle<>(
                        action, 0, location, task, location, new CompletableFuture<>(), metrics, 1);
        setField(source, "reader", reader);
        setField(source, "splitSerializer", Mockito.mock(Serializer.class));
        source.setCollector(
                new SeaTunnelSourceCollector<>(
                        new Object(),
                        Collections.singletonList(transform),
                        metrics,
                        FlowControlStrategy.builder().build(),
                        null,
                        Collections.emptyList(),
                        task,
                        new EngineConfig()));
        source.hook();
        ArgumentCaptor<Runnable> tick = ArgumentCaptor.forClass(Runnable.class);
        Mockito.verify(executionService)
                .registerTimerFlushTask(Mockito.eq(location), tick.capture(), Mockito.eq(1L));

        transform.received(new Record<>(row(1)));
        tick.getValue().run();
        CheckpointBarrier barrier = new CheckpointBarrier(7L, 0L, CheckpointType.CHECKPOINT_TYPE);
        IllegalStateException barrierFailure =
                Assertions.assertThrows(
                        IllegalStateException.class, () -> source.triggerBarrier(barrier));
        IllegalStateException readerFailure =
                Assertions.assertThrows(IllegalStateException.class, source::collect);
        Assertions.assertAll(
                () ->
                        Assertions.assertTrue(
                                barrierFailure
                                        .getMessage()
                                        .contains(
                                                "Timer flush failed for source task " + location)),
                () ->
                        Assertions.assertEquals(
                                barrierFailure.getMessage(), readerFailure.getMessage()),
                () -> Assertions.assertSame(flushFailure, barrierFailure.getCause()),
                () -> Assertions.assertSame(flushFailure, readerFailure.getCause()),
                () -> Mockito.verify(task, Mockito.never()).ack(barrier),
                () -> Assertions.assertTrue(outputs.isEmpty()));
    }

    @Test
    void schemaChangeEventReleasesHeldRowsBeforeItIsApplied() {
        BatchingTransform batching = new BatchingTransform(3);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);

        flow.received(new Record<>(row(1)));
        SchemaChangeEvent event = Mockito.mock(SchemaChangeEvent.class);
        flow.received(new Record<>(event));

        Assertions.assertEquals(Collections.singletonList(1), values(outputs.subList(0, 1)));
        Assertions.assertSame(event, outputs.get(1).getData());
        Assertions.assertEquals(2, outputs.size());
    }

    @Test
    void fullBatchIsReleasedFromFlatMapAndNothingIsLeftForTheBarrier() {
        BatchingTransform batching = new BatchingTransform(2);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);

        flow.received(new Record<>(row(1)));
        flow.received(new Record<>(row(2)));
        Assertions.assertEquals(Arrays.asList(1, 2), values(outputs));

        flow.received(new Record<>(row(3)));
        flow.received(new Record<>(new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE)));
        Assertions.assertEquals(Arrays.asList(1, 2, 3), values(outputs.subList(0, 3)));
        Assertions.assertEquals(4, outputs.size());
    }

    @Test
    @SuppressWarnings("unchecked")
    void flushedRowsRunThroughTheTransformsAfterTheBatchingOne() {
        BatchingTransform batching = new BatchingTransform(3);
        SeaTunnelMapTransform<SeaTunnelRow> downstream = Mockito.mock(SeaTunnelMapTransform.class);
        Mockito.when(downstream.map(Mockito.any()))
                .thenAnswer(
                        invocation -> {
                            SeaTunnelRow in = invocation.getArgument(0);
                            return row((Integer) in.getField(0) * 10);
                        });
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching, downstream);

        flow.received(new Record<>(row(1)));
        flow.received(new Record<>(row(2)));
        Assertions.assertTrue(outputs.isEmpty());
        flow.received(new Record<>(new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE)));

        Assertions.assertEquals(Arrays.asList(10, 20), values(outputs.subList(0, 2)));
        Assertions.assertEquals(3, outputs.size());
    }

    @Test
    void chainedBatchingTransformsReleaseEveryRowOnce() {
        BatchingTransform first = new BatchingTransform(2);
        BatchingTransform second = new BatchingTransform(3);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, first, second);

        for (int i = 1; i <= 5; i++) {
            flow.received(new Record<>(row(i)));
        }
        // first released 1,2 then 3,4 into second; second released 1,2,3 and holds 4; first holds
        // 5.
        Assertions.assertEquals(Arrays.asList(1, 2, 3), values(outputs));
        flow.received(new Record<>(new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE)));
        Assertions.assertEquals(Arrays.asList(1, 2, 3, 4, 5), values(outputs.subList(0, 5)));
        Assertions.assertEquals(6, outputs.size());
        Assertions.assertTrue(first.held.isEmpty());
        Assertions.assertTrue(second.held.isEmpty());
    }

    @Test
    void releasedRowsKeepTheirOwnTracePayload() throws Exception {
        BatchingTransform batching = new BatchingTransform(2);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);
        setField(flow, "stainTraceMaxEntriesPerTrace", 32);
        setField(flow, "stainTraceEntriesTruncatedTotal", new ThreadSafeCounter("c"));
        setField(flow, "stainTracePropagateToAllSplits", Boolean.FALSE);

        SeaTunnelRow first = traced(row(1), 11L);
        SeaTunnelRow second = traced(row(2), 22L);
        SeaTunnelRow third = traced(row(3), 33L);
        flow.received(new Record<>(first));
        flow.received(new Record<>(second));
        flow.received(new Record<>(third));
        flow.received(new Record<>(new CheckpointBarrier(1L, 0L, CheckpointType.CHECKPOINT_TYPE)));

        Assertions.assertEquals(Arrays.asList(1, 2, 3), values(outputs.subList(0, 3)));
        Assertions.assertEquals(11L, traceId((SeaTunnelRow) outputs.get(0).getData()));
        Assertions.assertEquals(22L, traceId((SeaTunnelRow) outputs.get(1).getData()));
        Assertions.assertEquals(33L, traceId((SeaTunnelRow) outputs.get(2).getData()));
    }

    @Test
    void releasedUnstainedRowDoesNotTakeTheTriggeringRowsTrace() throws Exception {
        BatchingTransform batching = new BatchingTransform(2);
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, batching);
        setField(flow, "stainTraceMaxEntriesPerTrace", 32);
        setField(flow, "stainTraceEntriesTruncatedTotal", new ThreadSafeCounter("c"));
        setField(flow, "stainTracePropagateToAllSplits", Boolean.FALSE);

        flow.received(new Record<>(row(1)));
        flow.received(new Record<>(traced(row(2), 22L)));

        Assertions.assertEquals(Arrays.asList(1, 2), values(outputs));
        SeaTunnelRow released = (SeaTunnelRow) outputs.get(0).getData();
        Assertions.assertNull(released.getOptionsOrNull());
        Assertions.assertEquals(22L, traceId((SeaTunnelRow) outputs.get(1).getData()));
    }

    @Test
    void freshRowsOfAnOrdinaryFlatMapStillInheritTheTrace() throws Exception {
        SeaTunnelFlatMapTransform<SeaTunnelRow> explode =
                new BatchingTransform(1) {
                    @Override
                    public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
                        return Arrays.asList(row(10), row(20));
                    }
                };
        List<Record<?>> outputs = new ArrayList<>();
        TransformFlowLifeCycle<SeaTunnelRow> flow = flow(outputs, explode);
        setField(flow, "stainTraceMaxEntriesPerTrace", 32);
        setField(flow, "stainTraceEntriesTruncatedTotal", new ThreadSafeCounter("c"));
        setField(flow, "stainTracePropagateToAllSplits", Boolean.FALSE);

        flow.received(new Record<>(traced(row(1), 11L)));

        Assertions.assertEquals(Arrays.asList(10, 20), values(outputs));
        Assertions.assertEquals(11L, traceId((SeaTunnelRow) outputs.get(0).getData()));
        Assertions.assertNull(((SeaTunnelRow) outputs.get(1).getData()).getOptionsOrNull());
    }

    @SafeVarargs
    private static TransformFlowLifeCycle<SeaTunnelRow> flow(
            List<Record<?>> outputs, SeaTunnelTransform<SeaTunnelRow>... transforms) {
        TransformChainAction<SeaTunnelRow> action =
                new TransformChainAction<>(
                        1L,
                        "flush-test",
                        Collections.emptySet(),
                        Collections.emptySet(),
                        new ArrayList<>(Arrays.asList(transforms)));
        Collector<Record<?>> collector =
                new Collector<Record<?>>() {
                    @Override
                    public void collect(Record<?> record) {
                        outputs.add(record);
                    }

                    @Override
                    public void close() {}
                };
        SeaTunnelTask runningTask = Mockito.mock(SeaTunnelTask.class);
        Mockito.when(runningTask.getTaskID()).thenReturn(100L);
        return new TransformFlowLifeCycle<>(
                action, runningTask, collector, new CompletableFuture<>());
    }

    private static SeaTunnelRow row(int value) {
        return new SeaTunnelRow(new Object[] {value});
    }

    private static SeaTunnelRow traced(SeaTunnelRow row, long traceId) {
        byte[] payload = StainTracePayload.init(traceId, 1L);
        payload =
                StainTracePayload.append(payload, StainTraceStage.SOURCE_EMIT, 1L, 2L, 32)
                        .getPayload();
        row.getOptions().put(StainTraceConstants.TRACE_PAYLOAD_OPTION_KEY, payload);
        return row;
    }

    private static long traceId(SeaTunnelRow row) {
        byte[] payload =
                (byte[]) row.getOptionsOrNull().get(StainTraceConstants.TRACE_PAYLOAD_OPTION_KEY);
        Assertions.assertNotNull(payload);
        return StainTracePayload.readTraceId(payload);
    }

    private static List<Object> values(List<Record<?>> records) {
        List<Object> values = new ArrayList<>();
        for (Record<?> record : records) {
            Assertions.assertTrue(record.getData() instanceof SeaTunnelRow, record.toString());
            values.add(((SeaTunnelRow) record.getData()).getField(0));
        }
        return values;
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    /** Holds rows until {@code batchSize} are pending, like a transform batching model requests. */
    private static class BatchingTransform implements SeaTunnelFlatMapTransform<SeaTunnelRow> {
        private final int batchSize;
        private final List<SeaTunnelRow> held = new ArrayList<>();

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
