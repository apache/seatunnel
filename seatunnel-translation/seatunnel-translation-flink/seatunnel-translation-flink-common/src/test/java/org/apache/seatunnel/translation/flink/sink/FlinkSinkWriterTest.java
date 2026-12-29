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

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.DirtyDataAwareSinkWriter;
import org.apache.seatunnel.api.sink.DirtyDataValidator;
import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.DirtyRecordThresholdExceededException;
import org.apache.seatunnel.api.sink.LogDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.sink.ValidatingDirtyRecordCollector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;
import org.apache.seatunnel.api.table.schema.event.AlterColumnCommentEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableCommentEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.exception.SchemaChangePolicyException;
import org.apache.seatunnel.api.table.schema.exception.SinkWriterSchemaException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.translation.flink.schema.SchemaEvolutionControlMessage;

import org.apache.flink.api.connector.sink.Sink;
import org.apache.flink.runtime.execution.SuppressRestartsException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Protects Flink sink coordination acknowledgements, policy failure, and writer compatibility.
 *
 * <p>The real coordinator observes both successful metadata drops and deterministic negative
 * acknowledgements without sink mutation.
 */
class FlinkSinkWriterTest {

    @Test
    void inputCompletionPrecedesFinalCommitAndIsNotCalledByCleanup() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        Mockito.when(delegate.prepareCommit(Mockito.anyLong())).thenReturn(Optional.empty());
        Mockito.when(delegate.snapshotState(Mockito.anyLong())).thenReturn(Collections.emptyList());
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(delegate, 1L, new RecordingContext());
        writer.prepareCommit(false);
        Mockito.verify(delegate, Mockito.never()).finish();
        Mockito.clearInvocations(delegate);
        writer.prepareCommit(true);
        org.mockito.InOrder order = Mockito.inOrder(delegate);
        order.verify(delegate).finish();
        order.verify(delegate).prepareCommit(Mockito.anyLong());
        Mockito.clearInvocations(delegate);
        writer.close();
        Mockito.verify(delegate, Mockito.never()).finish();
        Mockito.verify(delegate).close();
    }

    @Test
    void incompleteInputFailsBeforeFinalCommit() throws Exception {
        SinkWriter<SeaTunnelRow, String, String> delegate = Mockito.mock(SinkWriter.class);
        IOException failure = new IOException("incomplete input");
        Mockito.doThrow(failure).when(delegate).finish();
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(delegate, 1L, new RecordingContext());
        Assertions.assertSame(
                failure,
                Assertions.assertThrows(IOException.class, () -> writer.prepareCommit(true)));
        Mockito.verify(delegate, Mockito.never()).prepareCommit(Mockito.anyLong());
        writer.close();
        Mockito.verify(delegate).close();
    }

    @Test
    void testPrepareCommitSnapshotsStateAndAdvancesCheckpoint() throws Exception {
        RecordingSinkWriter delegate = new RecordingSinkWriter();
        RecordingContext context = new RecordingContext();

        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 1L, context);

        // first checkpoint
        List<CommitWrapper<String>> commits = flinkSinkWriter.prepareCommit(false);
        List<FlinkWriterState<String>> states = flinkSinkWriter.snapshotState();

        // prepareCommit should call delegate.prepareCommit with checkpointId 1
        Assertions.assertEquals(Collections.singletonList(1L), delegate.prepareCommitCalls);
        Assertions.assertEquals("commit-1", commits.get(0).getCommit());

        // snapshotState should have been called exactly once for checkpointId 1
        Assertions.assertEquals(Collections.singletonList(1L), delegate.snapshotCalls);
        Assertions.assertEquals(1, states.size());
        Assertions.assertEquals(1L, states.get(0).getCheckpointId());
        Assertions.assertEquals("state-1", states.get(0).getState());

        // internal checkpointId should have advanced to 2 for next round
        commits = flinkSinkWriter.prepareCommit(false);
        states = flinkSinkWriter.snapshotState();

        Assertions.assertEquals(2, delegate.prepareCommitCalls.size());
        Assertions.assertEquals(2, delegate.snapshotCalls.size());
        Assertions.assertEquals("commit-2", commits.get(0).getCommit());
        Assertions.assertEquals(2L, states.get(0).getCheckpointId());
        Assertions.assertEquals("state-2", states.get(0).getState());
    }

    @Test
    void testSnapshotStateWithoutPrepareCommitFallsBack() throws Exception {
        RecordingSinkWriter delegate = new RecordingSinkWriter();
        RecordingContext context = new RecordingContext();

        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 3L, context);

        // Direct snapshotState should call delegate.snapshotState with checkpointId 3
        List<FlinkWriterState<String>> states = flinkSinkWriter.snapshotState();

        Assertions.assertEquals(Collections.singletonList(3L), delegate.snapshotCalls);
        Assertions.assertEquals(1, states.size());
        Assertions.assertEquals(3L, states.get(0).getCheckpointId());
        Assertions.assertEquals("state-3", states.get(0).getState());
    }

    @Test
    void testSchemaChangeEventDoesNotForceCommit() throws Exception {
        SchemaAwareRecordingSinkWriter delegate = new SchemaAwareRecordingSinkWriter();
        RecordingContext context = new RecordingContext();

        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 7L, context);

        AlterTableAddColumnEvent event =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "database", "table"),
                        PhysicalColumn.of(
                                "added_col", BasicType.STRING_TYPE, 64L, true, null, null));
        event.setJobId("job-under-test");
        SeaTunnelRow schemaEvent = new SeaTunnelRow(0);
        Map<String, Object> options = new LinkedHashMap<>();
        options.put(SchemaEvolutionControlMessage.SCHEMA_CHANGE_EVENT, event);
        schemaEvent.setOptions(options);
        flinkSinkWriter.write(schemaEvent, null);

        SeaTunnelRow row = new SeaTunnelRow(1);
        row.setField(0, "value");
        flinkSinkWriter.write(row, null);

        // Schema change should apply without forcing commit - commits happen via normal Flink
        // lifecycle
        Assertions.assertEquals(1, delegate.writtenRows.size());
        Assertions.assertEquals(Collections.emptyList(), delegate.prepareCommitCalls);
        Assertions.assertEquals(1, delegate.appliedSchemaChanges.size());
        Assertions.assertEquals(event, delegate.appliedSchemaChanges.get(0));
    }

    @Test
    void testInheritedNoOpWriterDropsSchemaChangeDuringCompatibilityWindow() throws Exception {
        RecordingSinkWriter delegate = new RecordingSinkWriter();
        RecordingContext context = new RecordingContext();
        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 7L, context);

        flinkSinkWriter.write(createSchemaChangeRow(createAddColumnEvent()), null);

        Assertions.assertTrue(delegate.writtenRows.isEmpty());
    }

    @Test
    void testDirtyWrappedInheritedNoOpWriterStillDropsSchemaChange() throws Exception {
        RecordingSinkWriter delegate = new RecordingSinkWriter();
        RecordingContext context = new RecordingContext();
        LogDirtyRecordCollector logCollector = new LogDirtyRecordCollector();
        logCollector.init(ConfigFactory.empty());
        CatalogTable initialTable =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "database", "table"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 4L, false, null, null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "test");
        List<CatalogTable> observedTables = new ArrayList<>();
        DirtyDataValidator validator =
                (row, table) -> {
                    observedTables.add(table);
                    return DirtyDataValidator.ValidationResult.clean();
                };
        SinkWriter<SeaTunnelRow, String, String> wrapped =
                DirtyDataAwareSinkWriter.wrap(
                        delegate,
                        new ValidatingDirtyRecordCollector(logCollector, validator),
                        0,
                        initialTable,
                        context);
        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(wrapped, 7L, context);

        flinkSinkWriter.write(createSchemaChangeRow(createAddColumnEvent()), null);
        flinkSinkWriter.write(new SeaTunnelRow(new Object[] {1}), null);

        Assertions.assertEquals(1, delegate.writtenRows.size());
        Assertions.assertEquals(Collections.singletonList(initialTable), observedTables);
    }

    @Test
    void testDirtyRejectedRowsExcludeWriteMetricsAndSuppressThresholdRestarts() throws Exception {
        RecordingSinkWriter delegate = new RecordingSinkWriter();
        NoopMetricsContext metrics = new NoopMetricsContext();
        RecordingContext context =
                new RecordingContext() {
                    @Override
                    public MetricsContext getMetricsContext() {
                        return metrics;
                    }
                };
        LogDirtyRecordCollector logCollector = new LogDirtyRecordCollector();
        logCollector.init(
                ConfigFactory.parseString("log_level=ERROR\nthreshold=2\nfail_on_threshold=true"));
        DirtyDataValidator validator =
                (row, table) -> {
                    if (((Integer) row.getField(0)) < 0) {
                        return DirtyDataValidator.ValidationResult.dirty("negative id");
                    }
                    return DirtyDataValidator.ValidationResult.clean();
                };
        SinkWriter<SeaTunnelRow, String, String> wrapped =
                DirtyDataAwareSinkWriter.wrap(
                        delegate,
                        new ValidatingDirtyRecordCollector(logCollector, validator),
                        0,
                        null,
                        context);
        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(wrapped, 1L, context);

        flinkSinkWriter.write(new SeaTunnelRow(new Object[] {-1}), null);
        Assertions.assertTrue(delegate.writtenRows.isEmpty());
        Assertions.assertEquals(0L, metrics.counter(MetricNames.SINK_WRITE_COUNT).getCount());
        Assertions.assertEquals(
                1L, metrics.counter(MetricNames.SINK_DIRTY_RECORD_COUNT).getCount());

        flinkSinkWriter.write(new SeaTunnelRow(new Object[] {10}), null);
        Assertions.assertEquals(1, delegate.writtenRows.size());
        Assertions.assertEquals(1L, metrics.counter(MetricNames.SINK_WRITE_COUNT).getCount());
        Assertions.assertEquals(
                1L, metrics.counter(MetricNames.SINK_DIRTY_RECORD_COUNT).getCount());

        SuppressRestartsException failure =
                Assertions.assertThrows(
                        SuppressRestartsException.class,
                        () -> flinkSinkWriter.write(new SeaTunnelRow(new Object[] {-2}), null));
        Assertions.assertInstanceOf(
                DirtyRecordThresholdExceededException.class, failure.getCause());
    }

    @Test
    void testPlainWriterDoesNotRegisterDirtyMetricAndFactoryFailureClosesCollector() {
        NoopMetricsContext metrics = new NoopMetricsContext();
        RecordingContext context =
                new RecordingContext() {
                    @Override
                    public MetricsContext getMetricsContext() {
                        return metrics;
                    }
                };
        new FlinkSinkWriter<>(new RecordingSinkWriter(), 1L, context);
        Assertions.assertFalse(metrics.counters.containsKey(MetricNames.SINK_DIRTY_RECORD_COUNT));

        FactoryCloseTrackingCollector.CLOSE_COUNT.set(0);
        SeaTunnelSink<SeaTunnelRow, String, String, String> failingSink =
                new SeaTunnelSink<SeaTunnelRow, String, String, String>() {
                    @Override
                    public String getPluginName() {
                        return "FailingCreateSink";
                    }

                    @Override
                    public SinkWriter<SeaTunnelRow, String, String> createWriter(
                            SinkWriter.Context writerContext) throws IOException {
                        throw new IOException("create-writer-failed");
                    }
                };
        FlinkSink<SeaTunnelRow, String, String, String> flinkSink =
                new FlinkSink<>(
                        failingSink,
                        Collections.emptyList(),
                        1,
                        new FactoryCloseTrackingCollector());
        Sink.InitContext initContext = Mockito.mock(Sink.InitContext.class);
        IOException failure =
                Assertions.assertThrows(
                        IOException.class,
                        () -> flinkSink.createWriter(initContext, Collections.emptyList()));
        Assertions.assertEquals("create-writer-failed", failure.getMessage());
        Assertions.assertEquals(1, FactoryCloseTrackingCollector.CLOSE_COUNT.get());
    }

    private static final class FactoryCloseTrackingCollector implements DirtyRecordCollector {
        private static final long serialVersionUID = 1L;
        private static final AtomicInteger CLOSE_COUNT = new AtomicInteger();

        @Override
        public void collect(
                int subTaskIndex,
                Object dirtyRecord,
                Throwable exception,
                String errorMessage,
                CatalogTable catalogTable) {}

        @Override
        public void close() {
            CLOSE_COUNT.incrementAndGet();
        }
    }

    @Test
    void testExplicitDeprecatedSchemaChangeOverrideRemainsSupported() throws Exception {
        LegacySchemaChangeWriter delegate = new LegacySchemaChangeWriter();
        RecordingContext context = new RecordingContext();
        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 7L, context);

        flinkSinkWriter.write(createSchemaChangeRow(createAddColumnEvent()), null);

        Assertions.assertEquals(1, delegate.appliedSchemaChanges.size());
    }

    @Test
    void testSchemaChangeEventFailsWhenSinkApplyFails() {
        FailingSchemaAwareSinkWriter delegate = new FailingSchemaAwareSinkWriter();
        RecordingContext context = new RecordingContext();
        FlinkSinkWriter<SeaTunnelRow, String, String> flinkSinkWriter =
                new FlinkSinkWriter<>(delegate, 7L, context);

        SinkWriterSchemaException error =
                Assertions.assertThrows(
                        SinkWriterSchemaException.class,
                        () ->
                                flinkSinkWriter.write(
                                        createSchemaChangeRow(createAddColumnEvent()), null));

        Assertions.assertTrue(error.getMessage().contains("Failed to apply schema change"));
        Assertions.assertTrue(delegate.writtenRows.isEmpty());
    }

    @Test
    void testUnsupportedCommentDroppedWithoutSinkMutation() throws Exception {
        SchemaAwareRecordingSinkWriter delegate = new SchemaAwareRecordingSinkWriter();
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(
                        delegate,
                        7L,
                        new RecordingContext(),
                        Collections.singletonList(SchemaChangeType.DROP_COLUMN));
        TableIdentifier table = TableIdentifier.of("catalog", "database", "table");
        SchemaChangeEvent[] events = {
            AlterTableCommentEvent.of(table, "old", "new"),
            new AlterTableColumnsEvent(
                    table,
                    Collections.singletonList(
                            AlterColumnCommentEvent.of(table, "id", "old", "new")))
        };
        for (SchemaChangeEvent event : events) {
            event.setJobId(UUID.randomUUID().toString());
            writer.write(createSchemaChangeRow(event), null);
            Assertions.assertTrue(delegate.appliedSchemaChanges.isEmpty());
            Assertions.assertTrue(delegate.writtenRows.isEmpty());
        }
    }

    @Test
    void testSchemaChangeEventFailsWithoutRestart() {
        SchemaAwareRecordingSinkWriter delegate = new SchemaAwareRecordingSinkWriter();
        FlinkSinkWriter<SeaTunnelRow, String, String> writer =
                new FlinkSinkWriter<>(
                        delegate,
                        7L,
                        new RecordingContext(),
                        Collections.singletonList(SchemaChangeType.DROP_COLUMN));
        SuppressRestartsException error =
                Assertions.assertThrows(
                        SuppressRestartsException.class,
                        () -> writer.write(createSchemaChangeRow(createAddColumnEvent()), null));
        Assertions.assertInstanceOf(SchemaChangePolicyException.class, error.getCause());
        Assertions.assertTrue(error.getCause().getMessage().contains("not supported end to end"));
        Assertions.assertTrue(delegate.writtenRows.isEmpty());
        Assertions.assertTrue(delegate.appliedSchemaChanges.isEmpty());
    }

    private static AlterTableAddColumnEvent createAddColumnEvent() {
        AlterTableAddColumnEvent event =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("catalog", "database", "table"),
                        PhysicalColumn.of(
                                "added_col", BasicType.STRING_TYPE, 64L, true, null, null));
        event.setJobId("job-under-test");
        return event;
    }

    private static SeaTunnelRow createSchemaChangeRow(SchemaChangeEvent event) {
        SeaTunnelRow schemaEvent = new SeaTunnelRow(0);
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("schema_change_event", event);
        options.put("schema_subtask_id", 0L);
        schemaEvent.setOptions(options);
        return schemaEvent;
    }

    private static class RecordingSinkWriter implements SinkWriter<SeaTunnelRow, String, String> {

        protected final List<Long> prepareCommitCalls = new ArrayList<>();
        protected final List<Long> snapshotCalls = new ArrayList<>();
        protected final List<SeaTunnelRow> writtenRows = new ArrayList<>();

        @Override
        public void write(SeaTunnelRow element) throws IOException {
            writtenRows.add(element);
        }

        @Override
        public Optional<String> prepareCommit() {
            // not used in these tests
            return Optional.empty();
        }

        @Override
        public Optional<String> prepareCommit(long checkpointId) {
            prepareCommitCalls.add(checkpointId);
            return Optional.of("commit-" + checkpointId);
        }

        @Override
        public List<String> snapshotState(long checkpointId) {
            snapshotCalls.add(checkpointId);
            return Collections.singletonList("state-" + checkpointId);
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() throws IOException {}
    }

    private static class SchemaAwareRecordingSinkWriter extends RecordingSinkWriter
            implements SupportSchemaEvolutionSinkWriter {

        private final List<SchemaChangeEvent> appliedSchemaChanges = new ArrayList<>();

        @Override
        public void applySchemaChange(SchemaChangeEvent event) {
            appliedSchemaChanges.add(event);
        }
    }

    private static class LegacySchemaChangeWriter extends RecordingSinkWriter {
        private final List<SchemaChangeEvent> appliedSchemaChanges = new ArrayList<>();

        @Override
        public void applySchemaChange(SchemaChangeEvent event) {
            appliedSchemaChanges.add(event);
        }
    }

    private static class FailingSchemaAwareSinkWriter extends RecordingSinkWriter
            implements SupportSchemaEvolutionSinkWriter {

        @Override
        public void applySchemaChange(SchemaChangeEvent event) throws IOException {
            throw new IOException("apply failed");
        }
    }

    private static class RecordingContext implements SinkWriter.Context {

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public MetricsContext getMetricsContext() {
            return new NoopMetricsContext();
        }

        @Override
        public EventListener getEventListener() {
            return event -> {};
        }
    }

    private static class NoopMetricsContext implements MetricsContext {

        private final Map<String, Counter> counters = new ConcurrentHashMap<>();

        @Override
        public Counter counter(String name) {
            return counters.computeIfAbsent(
                    name,
                    key ->
                            new Counter() {
                                private final AtomicLong value = new AtomicLong();

                                @Override
                                public void inc() {
                                    value.incrementAndGet();
                                }

                                @Override
                                public void inc(long n) {
                                    value.addAndGet(n);
                                }

                                @Override
                                public void dec() {
                                    value.decrementAndGet();
                                }

                                @Override
                                public void dec(long n) {
                                    value.addAndGet(-n);
                                }

                                @Override
                                public void set(long n) {
                                    value.set(n);
                                }

                                @Override
                                public long getCount() {
                                    return value.get();
                                }

                                @Override
                                public String name() {
                                    return key;
                                }

                                @Override
                                public Unit unit() {
                                    return Unit.COUNT;
                                }
                            });
        }

        @Override
        public <C extends Counter> C counter(String name, C counter) {
            return counter;
        }

        @Override
        public Meter meter(String name) {
            return new Meter() {
                @Override
                public void markEvent() {}

                @Override
                public void markEvent(long n) {}

                @Override
                public double getRate() {
                    return 0;
                }

                @Override
                public long getCount() {
                    return 0;
                }

                @Override
                public String name() {
                    return name;
                }

                @Override
                public Unit unit() {
                    return Unit.COUNT;
                }
            };
        }

        @Override
        public <M extends Meter> M meter(String name, M meter) {
            return meter;
        }
    }
}
