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

package org.apache.seatunnel.connectors.cdc.base.source.reader;

import org.apache.seatunnel.api.cdc.CdcProgressAccuracy;
import org.apache.seatunnel.api.cdc.CdcProgressLifecycle;
import org.apache.seatunnel.api.cdc.CdcReaderProgressReport;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SupportCdcProgress;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.MultipleRowType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.IncrementalSource;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsAckEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotSplitsReportEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.progress.CdcReaderProgressTracker;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsBySplits;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitsChange;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.TableId;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IncrementalSourceReaderTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void realEmitterAndReaderReportSnapshotCatchUpAndIncrementalProgress(boolean metadataBoundary)
            throws Exception {
        SourceReader.Context context =
                Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        OffsetFactory offsets = Mockito.mock(OffsetFactory.class);
        Mockito.when(offsets.specific(Mockito.anyMap()))
                .thenAnswer(
                        invocation ->
                                new ProgressOffset(
                                        Long.parseLong(
                                                ((Map<String, String>) invocation.getArgument(0))
                                                        .get("pos"))));
        ProgressSource source = Mockito.mock(ProgressSource.class, Mockito.CALLS_REAL_METHODS);
        source.configure(schema, offsets);
        Mockito.when(source.driverName()).thenReturn(Optional.empty());
        Mockito.when(source.getPluginName()).thenReturn("MySQL-CDC");
        Assertions.assertTrue(source instanceof SupportCdcProgress);
        IncrementalSourceReader<Object, SourceConfig> reader =
                (IncrementalSourceReader<Object, SourceConfig>) source.createReader(context);
        IncrementalSourceRecordEmitter<Object> emitter = source.emitter;
        Collector<Object> collector = Mockito.mock(Collector.class);
        try {
            Assertions.assertEquals(
                    CdcProgressLifecycle.UNKNOWN, reader.getCdcProgress().getLifecycle());
            SourceSplitStateBase snapshot =
                    reader.initializedState(
                            new SnapshotSplit(
                                    "snapshot", KEPT_TABLE, null, null, null, null, null));
            emitter.emitRecord(
                    SourceRecords.fromSingleRecord(progressRecord(5)), collector, snapshot);
            Assertions.assertEquals(
                    CdcProgressLifecycle.SNAPSHOT, reader.getCdcProgress().getLifecycle());
            Assertions.assertEquals(
                    CdcProgressAccuracy.UNAVAILABLE,
                    reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());

            CompletedSnapshotSplitInfo completed =
                    new CompletedSnapshotSplitInfo(
                            "snapshot",
                            KEPT_TABLE,
                            null,
                            null,
                            null,
                            new SnapshotSplitWatermark(
                                    "snapshot", new ProgressOffset(5), new ProgressOffset(15)));
            SourceSplitStateBase catchUp =
                    reader.initializedState(
                            new IncrementalSplit(
                                    "incremental",
                                    Collections.singletonList(KEPT_TABLE),
                                    new ProgressOffset(5),
                                    null,
                                    new ArrayList<>(Collections.singletonList(completed))));
            CdcReaderProgressReport initial = reader.getCdcProgress();
            Assertions.assertEquals(CdcProgressLifecycle.CATCH_UP, initial.getLifecycle());
            Assertions.assertEquals(
                    CdcProgressAccuracy.BEST_EFFORT,
                    initial.getCurrentConsumedPosition().getAccuracy());
            Assertions.assertEquals(0L, initial.getLastPositionChangeAt());

            emitter.emitRecord(
                    SourceRecords.fromSingleRecord(progressRecord(10)), collector, catchUp);
            CdcReaderProgressReport caughtUp = reader.getCdcProgress();
            Assertions.assertEquals(CdcProgressLifecycle.CATCH_UP, caughtUp.getLifecycle());
            Assertions.assertEquals(
                    CdcProgressAccuracy.EXACT, caughtUp.getCurrentConsumedPosition().getAccuracy());
            Assertions.assertEquals(
                    "10", caughtUp.getCurrentConsumedPosition().getValue().getValues().get("pos"));
            Assertions.assertEquals(
                    "MYSQL_BINLOG", caughtUp.getCurrentConsumedPosition().getValue().getType());
            Assertions.assertTrue(caughtUp.getLastPositionChangeAt() > 0);

            Schema signal = SchemaBuilder.struct().name("transaction.Metadata").build();
            SourceRecord boundary =
                    new SourceRecord(
                            Collections.emptyMap(),
                            Collections.singletonMap("pos", 19L),
                            "transaction",
                            null,
                            null,
                            signal,
                            new Struct(signal));
            emitter.emitRecord(
                    SourceRecords.fromSingleRecord(
                            metadataBoundary ? boundary : progressRecord(15)),
                    collector,
                    catchUp);
            if (metadataBoundary) {
                Assertions.assertEquals(
                        caughtUp.getLastPositionChangeAt(),
                        reader.getCdcProgress().getLastPositionChangeAt());
                Assertions.assertEquals(
                        CdcProgressAccuracy.EXACT,
                        reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());
            }
            Assertions.assertEquals(
                    CdcProgressLifecycle.INCREMENTAL, reader.getCdcProgress().getLifecycle());
            Assertions.assertEquals(
                    metadataBoundary ? "10" : "15",
                    reader.getCdcProgress()
                            .getCurrentConsumedPosition()
                            .getValue()
                            .getValues()
                            .get("pos"));
            Mockito.verify(context)
                    .sendSourceEventToEnumerator(Mockito.any(CompletedSnapshotPhaseEvent.class));
            Assertions.assertEquals(
                    "10", caughtUp.getCurrentConsumedPosition().getValue().getValues().get("pos"));

            SourceSplitStateBase restored = reader.initializedState(catchUp.toSourceSplit());
            Assertions.assertEquals(
                    CdcProgressAccuracy.BEST_EFFORT,
                    reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());
            Assertions.assertEquals(0L, reader.getCdcProgress().getLastPositionChangeAt());
            emitter.emitRecord(SourceRecords.fromSingleRecord(boundary), collector, restored);
            Assertions.assertEquals(
                    CdcProgressAccuracy.BEST_EFFORT,
                    reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());
            Assertions.assertEquals(0L, reader.getCdcProgress().getLastPositionChangeAt());
            Mockito.doThrow(new IllegalStateException("downstream failed"))
                    .when(schema)
                    .deserialize(Mockito.any(), Mockito.any());
            Assertions.assertThrows(
                    IllegalStateException.class,
                    () ->
                            emitter.emitRecord(
                                    SourceRecords.fromSingleRecord(progressRecord(20)),
                                    collector,
                                    restored));
            Assertions.assertEquals(
                    CdcProgressAccuracy.BEST_EFFORT,
                    reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());
            Assertions.assertEquals(
                    metadataBoundary ? "10" : "15",
                    reader.getCdcProgress()
                            .getCurrentConsumedPosition()
                            .getValue()
                            .getValues()
                            .get("pos"));
        } finally {
            reader.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void boundedReaderReportsCompletedWhenItSignalsNoMoreElements() throws Exception {
        SourceReader.Context context =
                Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
        ProgressSource source = Mockito.mock(ProgressSource.class, Mockito.CALLS_REAL_METHODS);
        source.configure(
                Mockito.mock(DebeziumDeserializationSchema.class),
                Mockito.mock(OffsetFactory.class));
        Mockito.when(source.driverName()).thenReturn(Optional.empty());
        Mockito.when(source.getPluginName()).thenReturn("MySQL-CDC");
        IncrementalSourceReader<Object, SourceConfig> reader =
                (IncrementalSourceReader<Object, SourceConfig>) source.createReader(context);
        try {
            // snapshot-only: the enumerator hands out the last split, then says there are no more.
            reader.handleNoMoreSplits();
            Assertions.assertEquals(
                    CdcProgressLifecycle.UNKNOWN, reader.getCdcProgress().getLifecycle());

            reader.pollNext(Mockito.mock(Collector.class));

            Mockito.verify(context).signalNoMoreElement();
            Assertions.assertEquals(
                    CdcProgressLifecycle.COMPLETED, reader.getCdcProgress().getLifecycle());
            Assertions.assertEquals(
                    CdcProgressAccuracy.UNAVAILABLE,
                    reader.getCdcProgress().getCurrentConsumedPosition().getAccuracy());
        } finally {
            reader.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void boundedReaderReportsCompletionOnlyAfterFinalFetchIsDrainedAndSignalled(boolean signalFails)
            throws Exception {
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        Mockito.when(context.getBoundedness()).thenReturn(Boundedness.BOUNDED);
        ArrayBlockingQueue<RecordsWithSplitIds<SourceRecords>> queue = new ArrayBlockingQueue<>(2);
        // The reader is still busy on entry. The base reader drains the final empty fetch.
        queue.add(new RecordsBySplits<>(Collections.emptyMap(), Collections.emptySet()));
        try (IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(
                        Mockito.mock(DataSourceDialect.class),
                        Mockito.mock(SourceConfig.class),
                        context,
                        queue)) {
            reader.handleNoMoreSplits();
            if (signalFails) {
                RuntimeException failure = new RuntimeException("Unable to signal completion");
                Mockito.doThrow(failure).when(context).signalNoMoreElement();
                Assertions.assertSame(
                        failure,
                        Assertions.assertThrows(
                                RuntimeException.class,
                                () -> reader.pollNext(Mockito.mock(Collector.class))));
                Assertions.assertEquals(
                        CdcProgressLifecycle.UNKNOWN, reader.getCdcProgress().getLifecycle());
                return;
            }
            reader.pollNext(Mockito.mock(Collector.class));
            Mockito.verify(context).signalNoMoreElement();
            Assertions.assertEquals(
                    CdcProgressLifecycle.COMPLETED, reader.getCdcProgress().getLifecycle());
        }
    }

    private static SourceRecord progressRecord(long position) {
        Schema schema =
                SchemaBuilder.struct()
                        .name("progress.Envelope")
                        .field("op", Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.singletonMap("pos", position),
                "progress",
                null,
                null,
                schema,
                new Struct(schema).put("op", "c"));
    }

    private abstract static class ProgressSource extends IncrementalSource<Object, SourceConfig> {
        private IncrementalSourceRecordEmitter<Object> emitter;

        @SuppressWarnings("unchecked")
        void configure(DebeziumDeserializationSchema<Object> schema, OffsetFactory offsets) {
            readonlyConfig = ReadonlyConfig.fromMap(Collections.emptyMap());
            configFactory = index -> Mockito.mock(SourceConfig.class);
            dataSourceDialect = Mockito.mock(DataSourceDialect.class);
            deserializationSchema = schema;
            offsetFactory = offsets;
        }

        @Override
        protected String cdcProgressPositionType() {
            return "MYSQL_BINLOG";
        }

        @Override
        protected RecordEmitter<SourceRecords, Object, SourceSplitStateBase> createRecordEmitter(
                SourceConfig config, SourceReader.Context context) {
            emitter =
                    (IncrementalSourceRecordEmitter<Object>)
                            super.createRecordEmitter(config, context);
            return emitter;
        }
    }

    private static final class ProgressOffset extends Offset {
        private ProgressOffset(long position) {
            this.offset = Collections.singletonMap("pos", Long.toString(position));
        }

        @Override
        public int compareTo(Offset other) {
            return Long.compare(
                    Long.parseLong(offset.get("pos")),
                    Long.parseLong(other.getOffset().get("pos")));
        }
    }

    private static final TableId KEPT_TABLE =
            new TableId("alpha_online", null, "account_histories");
    private static final TableId REMOVED_TABLE =
            new TableId("alpha_online", null, "account_interests");

    private static SourceConfig incrementalSourceConfig() {
        SourceConfig sourceConfig = Mockito.mock(SourceConfig.class);
        Mockito.when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        return sourceConfig;
    }

    @Test
    @SuppressWarnings("unchecked")
    void initializedStateRestoresCheckpointAndRecordsProgress() {
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        CdcReaderProgressTracker progressTracker = Mockito.mock(CdcReaderProgressTracker.class);
        // The checkpoint schema is only restored when the job propagates schema changes.
        RelationalDatabaseConnectorConfig dbzConfig =
                Mockito.mock(RelationalDatabaseConnectorConfig.class);
        Mockito.when(dbzConfig.isSchemaChangesHistoryEnabled()).thenReturn(true);
        JdbcSourceConfig sourceConfig = Mockito.mock(JdbcSourceConfig.class);
        Mockito.when(sourceConfig.getDbzConnectorConfig()).thenReturn(dbzConfig);
        IncrementalSourceReader<Object, SourceConfig> reader =
                new IncrementalSourceReader<>(
                        Mockito.mock(DataSourceDialect.class),
                        new ArrayBlockingQueue<>(2),
                        () -> Mockito.mock(IncrementalSourceSplitReader.class),
                        Mockito.mock(RecordEmitter.class),
                        new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                        Mockito.mock(SourceReader.Context.class),
                        sourceConfig,
                        schema,
                        progressTracker);
        IncrementalSplit split = restoredIncrementalSplit();

        try {
            SourceSplitStateBase state = reader.initializedState(split);

            Mockito.verify(schema).restoreCheckpointProducedType(split.getCheckpointTables());
            Mockito.verify(schema)
                    .restoreCheckpointHistoryTableChanges(split.getHistoryTableChanges());
            Mockito.verify(progressTracker).recordSplitState(state);
        } finally {
            reader.close();
        }
    }

    @Test
    void testFetcherFailureBeforeHandoffRestoresUnemittedBatch() throws Exception {
        byte[] checkpoint;
        try (CheckpointHarness harness = new CheckpointHarness(false)) {
            harness.startAt(0);
            harness.awaitPublishedBatch();
            harness.failFetcher();

            // A successful snapshot after fetcher failure is safe if it still precedes A/B.
            checkpoint = harness.snapshot();
            assertEquals(0, checkpointPosition(checkpoint));
            assertTrue(harness.emitted.isEmpty());
            assertFetcherFailure(harness);
        }
        assertRestoredRecords(checkpoint, Arrays.asList(1, 2));
    }

    @Test
    void testFetcherFailureWithPartiallyEmittedFetchRestoresRemainingRecords() throws Exception {
        byte[] checkpoint;
        try (CheckpointHarness harness = new CheckpointHarness(true)) {
            harness.startAt(0);
            harness.awaitPublishedBatch();
            harness.reader.pollNext(harness.output);
            assertEquals(Collections.singletonList(1), harness.emitted);
            harness.failFetcher();

            checkpoint = harness.snapshot();
            assertEquals(1, checkpointPosition(checkpoint));

            // currentFetch can still be drained; its records have not become checkpointed early.
            harness.reader.pollNext(harness.output);
            assertEquals(Arrays.asList(1, 2), harness.emitted);
            assertFetcherFailure(harness);
        }
        assertRestoredRecords(checkpoint, Collections.singletonList(2));
    }

    @Test
    void testFetcherFailureDuringSnapshotRestoresOnlyEmittedPosition() throws Exception {
        byte[] checkpoint;
        try (CheckpointHarness harness = new CheckpointHarness(true)) {
            harness.startAt(0);
            harness.awaitPublishedBatch();
            harness.reader.pollNext(harness.output);
            // Metadata is captured after SourceReaderBase has copied the live split states.
            Mockito.when(harness.schema.getProducedType())
                    .thenAnswer(
                            invocation -> {
                                harness.failFetcher();
                                return Collections.emptyList();
                            });

            checkpoint = harness.snapshot();
            assertEquals(1, checkpointPosition(checkpoint));
            assertEquals(Collections.singletonList(1), harness.emitted);
        }
        assertRestoredRecords(checkpoint, Collections.singletonList(2));
    }

    @Test
    void testHealthySnapshotDoesNotCheckpointQueuedRecords() throws Exception {
        byte[] queuedCheckpoint;
        byte[] emittedCheckpoint;
        try (CheckpointHarness harness = new CheckpointHarness(false)) {
            harness.startAt(0);
            harness.awaitPublishedBatch();
            queuedCheckpoint = harness.snapshot();
            assertEquals(0, checkpointPosition(queuedCheckpoint));
            harness.reader.pollNext(harness.output);
            assertEquals(Arrays.asList(1, 2), harness.emitted);
            emittedCheckpoint = harness.snapshot();
            assertEquals(2, checkpointPosition(emittedCheckpoint));
            assertEquals(0, checkpointPosition(queuedCheckpoint));
        }
        assertRestoredRecords(queuedCheckpoint, Arrays.asList(1, 2));
        assertRestoredRecords(emittedCheckpoint, Collections.emptyList());
    }

    @Test
    void testCheckpointLockExcludesSnapshotDuringBatchHandoff() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch handoffStarted = new CountDownLatch(1);
        CountDownLatch finishHandoff = new CountDownLatch(1);
        CountDownLatch snapshotAttempted = new CountDownLatch(1);
        AtomicReference<Thread> pollingThread = new AtomicReference<>();
        AtomicReference<Thread> snapshotThread = new AtomicReference<>();
        byte[] checkpoint;
        try (CheckpointHarness harness = new CheckpointHarness(false)) {
            harness.startAt(0);
            harness.awaitPublishedBatch();
            Collector<Integer> blockingOutput =
                    new Collector<Integer>() {
                        @Override
                        public void collect(Integer record) {
                            if (record == 1) {
                                handoffStarted.countDown();
                                await(finishHandoff);
                            }
                            harness.output.collect(record);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return harness.output.getCheckpointLock();
                        }
                    };
            Future<?> poll =
                    executor.submit(
                            () -> {
                                pollingThread.set(Thread.currentThread());
                                harness.reader.pollNext(blockingOutput);
                                return null;
                            });
            await(handoffStarted);
            harness.failFetcher();
            Future<byte[]> snapshot =
                    executor.submit(
                            () -> {
                                snapshotThread.set(Thread.currentThread());
                                snapshotAttempted.countDown();
                                return harness.snapshot();
                            });
            await(snapshotAttempted);
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (true) {
                ThreadInfo info = threads.getThreadInfo(snapshotThread.get().getId());
                if (info != null
                        && info.getThreadState() == Thread.State.BLOCKED
                        && info.getLockOwnerId() == pollingThread.get().getId()
                        && info.getLockInfo().getIdentityHashCode()
                                == System.identityHashCode(harness.output.getCheckpointLock())) {
                    break;
                }
                assertTrue(
                        System.nanoTime() < deadline,
                        "Snapshot did not block on the collector checkpoint lock: " + info);
                assertFalse(Thread.currentThread().isInterrupted());
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            finishHandoff.countDown();
            poll.get(10, TimeUnit.SECONDS);
            checkpoint = snapshot.get(10, TimeUnit.SECONDS);
            assertEquals(Arrays.asList(1, 2), harness.emitted);
            assertEquals(2, checkpointPosition(checkpoint));
        } finally {
            finishHandoff.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
        assertRestoredRecords(checkpoint, Collections.emptyList());
    }

    private static void assertFetcherFailure(CheckpointHarness harness) {
        RuntimeException failure =
                assertThrows(RuntimeException.class, () -> harness.reader.pollNext(harness.output));
        assertEquals("One or more fetchers have encountered exception", failure.getMessage());
        Throwable cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertSame(harness.failure, cause);
    }

    private static int checkpointPosition(byte[] checkpoint) throws IOException {
        SourceSplitBase split = new DefaultSerializer<SourceSplitBase>().deserialize(checkpoint);
        return Integer.parseInt(
                split.asIncrementalSplit().getStartupOffset().getOffset().get("pos"));
    }

    private static void assertRestoredRecords(byte[] checkpoint, List<Integer> expected)
            throws Exception {
        try (CheckpointHarness restored = new CheckpointHarness(false)) {
            SourceSplitBase split =
                    new DefaultSerializer<SourceSplitBase>().deserialize(checkpoint);
            restored.reader.addSplits(Collections.singletonList(split));
            restored.awaitPublishedBatch();
            assertEquals(checkpointPosition(checkpoint), checkpointPosition(restored.snapshot()));
            restored.reader.pollNext(restored.output);
            assertEquals(expected, restored.emitted);
            assertEquals(2, checkpointPosition(restored.snapshot()));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(
                    latch.await(10, TimeUnit.SECONDS), "Timed out waiting for reader/fetcher gate");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted waiting for reader/fetcher gate", e);
        }
    }

    private static final class CheckpointHarness implements AutoCloseable {
        private static final String SPLIT_ID = "incremental-split-0";
        private final CountDownLatch publishedBatch = new CountDownLatch(1);
        private final CountDownLatch releaseFetcher = new CountDownLatch(1);
        private final CountDownLatch fetcherClosed = new CountDownLatch(1);
        private final AtomicInteger candidatePosition = new AtomicInteger();
        private final IOException failure = new IOException("injected fatal fetch failure");
        private volatile boolean failing;
        private final List<Integer> emitted = new ArrayList<>();
        private final Collector<Integer> output =
                new Collector<Integer>() {
                    @Override
                    public void collect(Integer record) {
                        assertTrue(Thread.holdsLock(getCheckpointLock()));
                        emitted.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return this;
                    }
                };
        private final DebeziumDeserializationSchema<Integer> schema;
        private final IncrementalSourceReader<Integer, SourceConfig> reader;

        @SuppressWarnings("unchecked")
        private CheckpointHarness(boolean separateRecordGroups) throws Exception {
            SourceReader.Context context =
                    Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
            schema = Mockito.mock(DebeziumDeserializationSchema.class);
            Mockito.doAnswer(
                            invocation -> {
                                SourceRecord record = invocation.getArgument(0);
                                Collector<Integer> collector = invocation.getArgument(1);
                                collector.collect(
                                        ((Number) record.sourceOffset().get("pos")).intValue());
                                return null;
                            })
                    .when(schema)
                    .deserialize(Mockito.any(), Mockito.any());
            OffsetFactory offsets = Mockito.mock(OffsetFactory.class);
            Mockito.when(offsets.specific(Mockito.anyMap()))
                    .thenAnswer(
                            invocation -> {
                                Map<String, String> offset = invocation.getArgument(0);
                                return new TestOffset(Integer.parseInt(offset.get("pos")));
                            });
            IncrementalSourceSplitReader<SourceConfig> splitReader =
                    Mockito.mock(IncrementalSourceSplitReader.class);
            Mockito.doAnswer(
                            invocation -> {
                                SplitsChange<SourceSplitBase> change = invocation.getArgument(0);
                                candidatePosition.set(
                                        Integer.parseInt(
                                                change.splits()
                                                        .iterator()
                                                        .next()
                                                        .asIncrementalSplit()
                                                        .getStartupOffset()
                                                        .getOffset()
                                                        .get("pos")));
                                return null;
                            })
                    .when(splitReader)
                    .handleSplitsChanges(Mockito.any());
            Mockito.when(splitReader.fetch())
                    .thenAnswer(
                            invocation -> {
                                List<SourceRecords> groups = new ArrayList<>();
                                List<SourceRecord> records = new ArrayList<>();
                                for (int position = candidatePosition.get() + 1;
                                        position <= 2;
                                        position++) {
                                    records.add(dataRecord(position));
                                    if (separateRecordGroups) {
                                        groups.add(new SourceRecords(new ArrayList<>(records)));
                                        records.clear();
                                    }
                                }
                                if (!separateRecordGroups) {
                                    groups.add(new SourceRecords(records));
                                }
                                candidatePosition.set(2);
                                return new RecordsBySplits<>(
                                        Collections.singletonMap(SPLIT_ID, groups),
                                        Collections.emptySet());
                            })
                    .thenAnswer(
                            invocation -> {
                                // FetchTask has enqueued the previous result before requesting the
                                // next batch.
                                publishedBatch.countDown();
                                await(releaseFetcher);
                                if (failing) {
                                    throw failure;
                                }
                                return new RecordsBySplits<>(
                                        Collections.emptyMap(), Collections.emptySet());
                            });
            Mockito.doAnswer(
                            invocation -> {
                                releaseFetcher.countDown();
                                return null;
                            })
                    .when(splitReader)
                    .wakeUp();
            Mockito.doAnswer(
                            invocation -> {
                                // SplitFetcher records its fatal error before closing the split
                                // reader.
                                fetcherClosed.countDown();
                                return null;
                            })
                    .when(splitReader)
                    .close();
            reader =
                    new IncrementalSourceReader<>(
                            Mockito.mock(DataSourceDialect.class),
                            new ArrayBlockingQueue<>(2),
                            () -> splitReader,
                            new IncrementalSourceRecordEmitter<>(schema, offsets, context),
                            new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                            context,
                            incrementalSourceConfig(),
                            schema);
        }

        private void startAt(int position) {
            reader.addSplits(
                    Collections.singletonList(
                            new IncrementalSplit(
                                    SPLIT_ID,
                                    Collections.singletonList(KEPT_TABLE),
                                    new TestOffset(position),
                                    null,
                                    Collections.emptyList())));
        }

        private void awaitPublishedBatch() {
            await(publishedBatch);
            assertEquals(2, candidatePosition.get());
        }

        private void failFetcher() {
            failing = true;
            releaseFetcher.countDown();
            await(fetcherClosed);
        }

        private byte[] snapshot() throws IOException {
            // Engine-style checkpoint exclusion; Flink also serializes poll/snapshot in its
            // mailbox.
            synchronized (output.getCheckpointLock()) {
                List<SourceSplitBase> splits = reader.snapshotState(1L);
                assertEquals(1, splits.size());
                return new DefaultSerializer<SourceSplitBase>().serialize(splits.get(0));
            }
        }

        @Override
        public void close() {
            reader.close();
            await(fetcherClosed);
        }
    }

    private static SourceRecord dataRecord(int position) {
        Schema valueSchema =
                SchemaBuilder.struct()
                        .name("test.Envelope")
                        .field("op", Schema.STRING_SCHEMA)
                        .build();
        return new SourceRecord(
                Collections.singletonMap("server", "test"),
                Collections.singletonMap("pos", position),
                "test",
                null,
                null,
                valueSchema,
                new Struct(valueSchema).put("op", "c"));
    }

    private static final class TestOffset extends Offset {
        private TestOffset(int position) {
            offset = Collections.singletonMap("pos", Integer.toString(position));
        }

        @Override
        public int compareTo(Offset other) {
            return Long.compare(
                    longOffsetValue(offset, "pos"), longOffsetValue(other.getOffset(), "pos"));
        }
    }

    @Test
    void testAddSplitsEnqueuesPrunedRestoredIncrementalSplit() {
        SourceConfig sourceConfig = incrementalSourceConfig();
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(dialect.discoverDataCollections(sourceConfig))
                .thenReturn(Collections.singletonList(KEPT_TABLE));
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(Collections.singletonList(restoredIncrementalSplit()));

            Assertions.assertEquals(1, reader.getNumberOfCurrentlyAssignedSplits());
            List<SourceSplitBase> state = reader.snapshotState(1L);
            Assertions.assertEquals(1, state.size());
            Assertions.assertEquals(
                    Collections.singletonList(KEPT_TABLE),
                    state.get(0).asIncrementalSplit().getTableIds());
        } finally {
            reader.close();
        }
    }

    @Test
    void testAddSplitsKeepsRestoredSplitWhenDiscoveryReturnsEmpty() {
        SourceConfig sourceConfig = incrementalSourceConfig();
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(dialect.discoverDataCollections(sourceConfig))
                .thenReturn(Collections.emptyList());
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(Collections.singletonList(restoredIncrementalSplit()));

            Assertions.assertEquals(1, reader.getNumberOfCurrentlyAssignedSplits());
            List<SourceSplitBase> state = reader.snapshotState(1L);
            Assertions.assertEquals(
                    Arrays.asList(KEPT_TABLE, REMOVED_TABLE),
                    state.get(0).asIncrementalSplit().getTableIds());
        } finally {
            reader.close();
        }
    }

    @Test
    void testAddSplitsKeepsRestoredSplitWhenDiscoveryFails() {
        SourceConfig sourceConfig = incrementalSourceConfig();
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(dialect.discoverDataCollections(sourceConfig))
                .thenThrow(new RuntimeException("database unavailable"));
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(Collections.singletonList(restoredIncrementalSplit()));

            Assertions.assertEquals(1, reader.getNumberOfCurrentlyAssignedSplits());
            List<SourceSplitBase> state = reader.snapshotState(1L);
            Assertions.assertEquals(
                    Arrays.asList(KEPT_TABLE, REMOVED_TABLE),
                    state.get(0).asIncrementalSplit().getTableIds());
        } finally {
            reader.close();
        }
    }

    @Test
    void testAddSplitsDiscoversCapturedTablesOnlyOncePerBatch() {
        SourceConfig sourceConfig = incrementalSourceConfig();
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(dialect.discoverDataCollections(sourceConfig))
                .thenReturn(Collections.singletonList(KEPT_TABLE));
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(
                    Arrays.asList(
                            restoredIncrementalSplit(),
                            restoredIncrementalSplit("incremental-split-1")));

            Mockito.verify(dialect, Mockito.times(1)).discoverDataCollections(sourceConfig);
        } finally {
            reader.close();
        }
    }

    @Test
    void testAckRemovesFinishedSplitsFromUnackedState() {
        SourceConfig sourceConfig = Mockito.mock(SourceConfig.class);
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(Collections.singletonList(finishedSnapshotSplit("snapshot-split-0")));

            Assertions.assertEquals(
                    Collections.singletonList("snapshot-split-0"),
                    splitIds(reader.snapshotState(1L)));

            reader.handleSourceEvent(
                    new CompletedSnapshotSplitsAckEvent(
                            Collections.singletonList("snapshot-split-0")));

            Assertions.assertTrue(reader.snapshotState(2L).isEmpty());
        } finally {
            reader.close();
        }
    }

    @Test
    void testFinishedSplitsAreResentUntilAcknowledged() {
        SourceConfig sourceConfig = Mockito.mock(SourceConfig.class);
        DataSourceDialect<SourceConfig> dialect =
                Mockito.mock(DataSourceDialect.class, Mockito.CALLS_REAL_METHODS);
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        List<CompletedSnapshotSplitsReportEvent> reports = new ArrayList<>();
        Mockito.doAnswer(
                        invocation -> {
                            reports.add(invocation.getArgument(0));
                            return null;
                        })
                .when(context)
                .sendSourceEventToEnumerator(Mockito.any());
        IncrementalSourceReader<Object, SourceConfig> reader =
                createReader(dialect, sourceConfig, context);

        try {
            reader.addSplits(
                    Arrays.asList(
                            finishedSnapshotSplit("snapshot-split-0"),
                            finishedSnapshotSplit("snapshot-split-1")));
            reader.addSplits(Collections.singletonList(finishedSnapshotSplit("snapshot-split-2")));

            // no ack received yet, so the latest report still carries the full unacked set
            Assertions.assertEquals(
                    Arrays.asList("snapshot-split-0", "snapshot-split-1", "snapshot-split-2"),
                    reportSplitIds(reports.get(reports.size() - 1)));

            reader.handleSourceEvent(
                    new CompletedSnapshotSplitsAckEvent(
                            Arrays.asList(
                                    "snapshot-split-0", "snapshot-split-1", "snapshot-split-2")));
            reader.addSplits(Collections.singletonList(finishedSnapshotSplit("snapshot-split-3")));

            // previously acked splits are pruned from the report
            Assertions.assertEquals(
                    Collections.singletonList("snapshot-split-3"),
                    reportSplitIds(reports.get(reports.size() - 1)));
        } finally {
            reader.close();
        }
    }

    private static IncrementalSourceReader<Object, SourceConfig> createReader(
            DataSourceDialect<SourceConfig> dialect,
            SourceConfig sourceConfig,
            SourceReader.Context context) {
        return createReader(dialect, sourceConfig, context, new ArrayBlockingQueue<>(2));
    }

    private static IncrementalSourceReader<Object, SourceConfig> createReader(
            DataSourceDialect<SourceConfig> dialect,
            SourceConfig sourceConfig,
            SourceReader.Context context,
            ArrayBlockingQueue<RecordsWithSplitIds<SourceRecords>> queue) {
        Mockito.when(dialect.getName()).thenReturn("TestCDC");
        @SuppressWarnings("unchecked")
        IncrementalSourceSplitReader<SourceConfig> splitReader =
                Mockito.mock(IncrementalSourceSplitReader.class);
        CountDownLatch wakeUp = new CountDownLatch(1);
        try {
            Mockito.when(splitReader.fetch())
                    .thenAnswer(
                            invocation -> {
                                wakeUp.await();
                                return null;
                            });
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        Mockito.doAnswer(
                        invocation -> {
                            wakeUp.countDown();
                            return null;
                        })
                .when(splitReader)
                .wakeUp();

        @SuppressWarnings("unchecked")
        RecordEmitter<SourceRecords, Object, SourceSplitStateBase> recordEmitter =
                Mockito.mock(RecordEmitter.class);
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> deserializationSchema =
                Mockito.mock(DebeziumDeserializationSchema.class);

        return new IncrementalSourceReader<>(
                dialect,
                queue,
                () -> splitReader,
                recordEmitter,
                new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                context,
                sourceConfig,
                deserializationSchema);
    }

    private static IncrementalSplit restoredIncrementalSplit() {
        return restoredIncrementalSplit("incremental-split-0");
    }

    private static IncrementalSplit restoredIncrementalSplit(String splitId) {
        Map<TableId, byte[]> historyTableChanges = new HashMap<>();
        historyTableChanges.put(KEPT_TABLE, new byte[] {1});
        historyTableChanges.put(REMOVED_TABLE, new byte[] {2});
        return new IncrementalSplit(
                splitId,
                Arrays.asList(KEPT_TABLE, REMOVED_TABLE),
                null,
                null,
                Collections.emptyList(),
                Arrays.asList(catalogTable(KEPT_TABLE), catalogTable(REMOVED_TABLE)),
                historyTableChanges);
    }

    private static SnapshotSplit finishedSnapshotSplit(String splitId) {
        return new SnapshotSplit(
                splitId,
                KEPT_TABLE,
                null,
                new Object[] {1},
                new Object[] {2},
                Mockito.mock(Offset.class),
                Mockito.mock(Offset.class));
    }

    private static List<String> splitIds(List<SourceSplitBase> splits) {
        return splits.stream().map(SourceSplitBase::splitId).collect(Collectors.toList());
    }

    private static List<String> reportSplitIds(CompletedSnapshotSplitsReportEvent event) {
        return event.getCompletedSnapshotSplitWatermarks().stream()
                .map(SnapshotSplitWatermark::getSplitId)
                .sorted()
                .collect(Collectors.toList());
    }

    private static CatalogTable catalogTable(TableId tableId) {
        TablePath tablePath = TablePath.of(tableId.catalog(), tableId.table());
        return CatalogTable.of(
                TableIdentifier.of("test", tablePath),
                TableSchema.builder().build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    @Test
    void restoreCheckpointStateRestoresTablesAndHistoryFromNewCheckpointFormat() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        CatalogTable checkpointTable = Mockito.mock(CatalogTable.class);
        // Stub the table path because restoreCheckpointState logs restored table paths and
        // dereferences CatalogTable#getTablePath unconditionally.
        Mockito.when(checkpointTable.getTablePath())
                .thenReturn(TablePath.of("catalog", "database", "new_table"));
        List<CatalogTable> checkpointTables = Collections.singletonList(checkpointTable);
        Map<TableId, byte[]> historyTableChanges =
                Collections.singletonMap(
                        new TableId("catalog", "database", "new_table"), new byte[] {1});
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.emptyList(),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        checkpointTables,
                        historyTableChanges);

        IncrementalSourceReader.restoreCheckpointState(incrementalSplit, schema, true);

        Mockito.verify(schema).restoreCheckpointProducedType(checkpointTables);
        Mockito.verify(schema).restoreCheckpointHistoryTableChanges(historyTableChanges);
    }

    @Test
    void restoreCheckpointStateIgnoresEmptyLegacyState() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.emptyList(),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList());

        IncrementalSourceReader.restoreCheckpointState(incrementalSplit, schema, true);

        Mockito.verifyNoInteractions(schema);
    }

    @Test
    void restoreCheckpointStateRestoresLegacyCheckpointDataType() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        SeaTunnelRowType checkpointRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE
                        });
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(new TableId("catalog", "database", "customers")),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        checkpointRowType);

        IncrementalSourceReader.restoreCheckpointState(split, schema, true);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<CatalogTable>> captor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(schema).restoreCheckpointProducedType(captor.capture());
        List<CatalogTable> restoredTables = captor.getValue();
        assertEquals(1, restoredTables.size());
        assertArrayEquals(
                checkpointRowType.getFieldNames(),
                restoredTables.get(0).getSeaTunnelRowType().getFieldNames());
        assertEquals(
                "catalog.database.customers", restoredTables.get(0).getTablePath().getFullName());
    }

    @Test
    void restoreCheckpointStateRestoresLegacyMultipleCheckpointTables() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        Map<String, SeaTunnelRowType> rowTypeMap = new LinkedHashMap<>();
        rowTypeMap.put(
                "catalog.database.customers",
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE}));
        rowTypeMap.put(
                "orders",
                new SeaTunnelRowType(
                        new String[] {"order_id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE}));
        MultipleRowType checkpointRowType = new MultipleRowType(rowTypeMap);
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.emptyList(),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        checkpointRowType);

        IncrementalSourceReader.restoreCheckpointState(split, schema, true);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<CatalogTable>> captor = ArgumentCaptor.forClass(List.class);
        Mockito.verify(schema).restoreCheckpointProducedType(captor.capture());
        List<CatalogTable> restoredTables = captor.getValue();
        assertEquals(2, restoredTables.size());
        assertEquals(
                "catalog.database.customers", restoredTables.get(0).getTablePath().getFullName());
        assertEquals("orders", restoredTables.get(1).getTablePath().getFullName());
    }

    @Test
    void restoreCheckpointStateSkipsLegacyCheckpointDataTypeWithoutRecoverableTableIdentity() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        SeaTunnelRowType checkpointRowType =
                new SeaTunnelRowType(
                        new String[] {"id"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE
                        });
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.emptyList(),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        checkpointRowType);

        IncrementalSourceReader.restoreCheckpointState(split, schema, true);

        Mockito.verifyNoInteractions(schema);
    }

    /**
     * Regression guard for the savepoint-restore column drop: a job that does not propagate schema
     * changes (the default) must keep the schema discovered from the live database, because nothing
     * in its change stream could ever widen a checkpoint schema that predates an ADD COLUMN
     * executed while the job was stopped. Debezium history is still restored, since it only drives
     * decoding of the stream itself.
     */
    @Test
    void restoreCheckpointStateKeepsLiveSchemaWhenSchemaChangesAreDisabled() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        CatalogTable checkpointTable = Mockito.mock(CatalogTable.class);
        Mockito.when(checkpointTable.getTablePath())
                .thenReturn(TablePath.of("catalog", "database", "customers"));
        Map<TableId, byte[]> historyTableChanges =
                Collections.singletonMap(
                        new TableId("catalog", "database", "customers"), new byte[] {1});
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.emptyList(),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        Collections.singletonList(checkpointTable),
                        historyTableChanges);

        IncrementalSourceReader.restoreCheckpointState(incrementalSplit, schema, false);

        Mockito.verify(schema, Mockito.never()).restoreCheckpointProducedType(Mockito.anyList());
        Mockito.verify(schema).restoreCheckpointHistoryTableChanges(historyTableChanges);
    }

    /**
     * The legacy checkpoint data type path is subject to the same rule: without schema change
     * propagation the checkpointed row type must not replace the live schema.
     */
    @Test
    void restoreCheckpointStateKeepsLiveSchemaForLegacyCheckpointWhenSchemaChangesAreDisabled() {
        @SuppressWarnings("unchecked")
        DebeziumDeserializationSchema<Object> schema =
                Mockito.mock(DebeziumDeserializationSchema.class);
        SeaTunnelRowType checkpointRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        IncrementalSplit split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(new TableId("catalog", "database", "customers")),
                        Mockito.mock(Offset.class),
                        Mockito.mock(Offset.class),
                        Collections.emptyList(),
                        checkpointRowType);

        IncrementalSourceReader.restoreCheckpointState(split, schema, false);

        Mockito.verifyNoInteractions(schema);
    }

    /**
     * The switch must mirror what the connectors hand to Debezium as {@code
     * include.schema.changes}, because that is the flag gating DDL emission (MySQL) and the
     * RELATION listener (PostgreSQL); a non-JDBC source never emits schema change events.
     */
    @Test
    void isSchemaChangeEnabledMirrorsDebeziumIncludeSchemaChanges() {
        RelationalDatabaseConnectorConfig enabledConfig =
                Mockito.mock(RelationalDatabaseConnectorConfig.class);
        Mockito.when(enabledConfig.isSchemaChangesHistoryEnabled()).thenReturn(true);
        JdbcSourceConfig enabledSource = Mockito.mock(JdbcSourceConfig.class);
        Mockito.when(enabledSource.getDbzConnectorConfig()).thenReturn(enabledConfig);
        Assertions.assertTrue(IncrementalSourceReader.isSchemaChangeEnabled(enabledSource));

        RelationalDatabaseConnectorConfig disabledConfig =
                Mockito.mock(RelationalDatabaseConnectorConfig.class);
        Mockito.when(disabledConfig.isSchemaChangesHistoryEnabled()).thenReturn(false);
        JdbcSourceConfig disabledSource = Mockito.mock(JdbcSourceConfig.class);
        Mockito.when(disabledSource.getDbzConnectorConfig()).thenReturn(disabledConfig);
        Assertions.assertFalse(IncrementalSourceReader.isSchemaChangeEnabled(disabledSource));

        Assertions.assertFalse(
                IncrementalSourceReader.isSchemaChangeEnabled(Mockito.mock(SourceConfig.class)));
    }
}
