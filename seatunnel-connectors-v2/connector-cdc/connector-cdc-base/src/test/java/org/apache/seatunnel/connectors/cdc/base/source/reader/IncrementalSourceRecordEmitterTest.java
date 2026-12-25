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

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SnapshotSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent;
import org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkKind;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Verifies that the incremental record emitter resolves the offset of a record only once while the
 * split has not entered the pure increment phase, and that it keeps resolving no offset for records
 * that do not carry a position.
 */
class IncrementalSourceRecordEmitterTest {

    private static final String TOPIC = "mysql.server1.inventory.customers";
    private static final String BINLOG_FILE = "mysql-bin.000001";
    private static final Map<String, String> PARTITION =
            Collections.singletonMap("server", "mysql");
    private static final TableId TABLE_ID = new TableId("inventory", null, "customers");
    private static final SeaTunnelRowType SPLIT_KEY_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});

    private final Schema keySchema =
            SchemaBuilder.struct().name(TOPIC + ".Key").field("id", Schema.INT64_SCHEMA).build();
    private final Schema rowSchema =
            SchemaBuilder.struct()
                    .name(TOPIC + ".Value")
                    .field("id", Schema.INT64_SCHEMA)
                    .field("name", Schema.STRING_SCHEMA)
                    .build();
    private final Schema sourceSchema =
            SchemaBuilder.struct()
                    .name("io.debezium.connector.mysql.Source")
                    .field("db", Schema.STRING_SCHEMA)
                    .field("table", Schema.STRING_SCHEMA)
                    .field("ts_ms", Schema.INT64_SCHEMA)
                    .field("file", Schema.STRING_SCHEMA)
                    .field("pos", Schema.INT64_SCHEMA)
                    .field("row", Schema.INT32_SCHEMA)
                    .field("gtid", Schema.OPTIONAL_STRING_SCHEMA)
                    .build();

    @Test
    void testResolvesOffsetOncePerRecordBeforePureIncrementPhase() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        SourceReader.Context context = mockContext();
        IncrementalSplitState splitState =
                new IncrementalSplitState(
                        incrementalSplit(
                                new ArrayList<>(
                                        Collections.singletonList(
                                                completedSplitInfo(
                                                        new TestOffset(Long.MAX_VALUE))))));
        List<SourceRecord> records = dataRecords(10);
        CountingCollector collector = new CountingCollector();

        emitter(offsetFactory, context)
                .emitRecord(new SourceRecords(records), collector, splitState);

        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertEquals(records.size(), collector.count);
        Assertions.assertEquals(
                records.size(),
                offsetFactory.specificCalls,
                "Every record must resolve its offset once while the phase check still runs");
        Assertions.assertEquals(
                new TestOffset(10), splitState.getStartupOffset(), "Unexpected checkpoint offset");
        Mockito.verify(context, Mockito.never())
                .sendSourceEventToEnumerator(Mockito.any(CompletedSnapshotPhaseEvent.class));
    }

    @Test
    void testKeepsResolvingOffsetOncePerRecordAfterPhaseTransition() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        SourceReader.Context context = mockContext();
        List<SourceRecord> records = dataRecords(10);
        IncrementalSplit split =
                incrementalSplit(new ArrayList<>(Collections.singletonList(completedSplitInfo(5))));
        IncrementalSplitState splitState = new IncrementalSplitState(split);

        emitter(offsetFactory, context)
                .emitRecord(new SourceRecords(records), new CountingCollector(), splitState);

        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertTrue(split.getCompletedSnapshotSplitInfos().isEmpty());
        Assertions.assertEquals(records.size(), offsetFactory.specificCalls);
        Assertions.assertEquals(new TestOffset(10), splitState.getStartupOffset());
        Mockito.verify(context, Mockito.times(1))
                .sendSourceEventToEnumerator(Mockito.any(CompletedSnapshotPhaseEvent.class));
    }

    @Test
    void testDoesNotResolveExtraOffsetInsidePureIncrementPhase() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        List<SourceRecord> records = dataRecords(10);
        IncrementalSplitState splitState =
                new IncrementalSplitState(incrementalSplit(new ArrayList<>()));
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());

        emitter(offsetFactory, mockContext())
                .emitRecord(new SourceRecords(records), new CountingCollector(), splitState);

        Assertions.assertEquals(
                records.size(),
                offsetFactory.specificCalls,
                "The steady state path resolves the checkpoint offset only once per record");
        Assertions.assertEquals(new TestOffset(10), splitState.getStartupOffset());
    }

    @Test
    void testSnapshotSplitRecordsDoNotResolveOffset() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        List<SourceRecord> records = dataRecords(10);
        CountingCollector collector = new CountingCollector();
        SnapshotSplitState splitState =
                new SnapshotSplitState(
                        new SnapshotSplit(
                                "split-1", TABLE_ID, SPLIT_KEY_TYPE, null, null, null, null));

        emitter(offsetFactory, mockContext())
                .emitRecord(new SourceRecords(records), collector, splitState);

        Assertions.assertEquals(records.size(), collector.count);
        Assertions.assertEquals(0, offsetFactory.specificCalls);
    }

    @Test
    void testWatermarkRecordResolvesOffsetOnce() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        IncrementalSplitState splitState =
                new IncrementalSplitState(
                        incrementalSplit(
                                new ArrayList<>(
                                        Collections.singletonList(
                                                completedSplitInfo(
                                                        new TestOffset(Long.MAX_VALUE))))));
        SourceRecord watermark =
                WatermarkEvent.create(
                        PARTITION, TOPIC, "split-1", WatermarkKind.HIGH, new TestOffset(2));

        emitter(offsetFactory, mockContext())
                .emitRecord(
                        SourceRecords.fromSingleRecord(watermark),
                        new CountingCollector(),
                        splitState);

        Assertions.assertEquals(1, offsetFactory.specificCalls);
        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
    }

    @Test
    void testReleasesTheResolvedRecordAfterEmissionAndAfterFailure() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        List<SourceRecord> records = dataRecords(1);
        IncrementalSplitState splitState =
                new IncrementalSplitState(incrementalSplit(new ArrayList<>()));
        IncrementalSourceRecordEmitter<Long> emitter = emitter(offsetFactory, mockContext());

        emitter.emitRecord(new SourceRecords(records), new CountingCollector(), splitState);
        assertNoResolvedRecordRetained(emitter);

        // A downstream failure must not leave the last Debezium event (row images included)
        // reachable from an idle reader either.
        Collector<Long> failingCollector =
                new Collector<Long>() {
                    @Override
                    public void collect(Long record) {
                        throw new IllegalStateException("downstream failure");
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return new Object();
                    }
                };
        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        emitter.emitRecord(
                                new SourceRecords(dataRecords(1)), failingCollector, splitState));
        assertNoResolvedRecordRetained(emitter);
    }

    @Test
    void testSnapshotWatermarksKeepTheOffsetMapDispatch() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        SnapshotSplitState splitState =
                new SnapshotSplitState(
                        new SnapshotSplit(
                                "split-1", TABLE_ID, SPLIT_KEY_TYPE, null, null, null, null));
        List<SourceRecord> watermarks =
                Arrays.asList(
                        WatermarkEvent.create(
                                PARTITION, TOPIC, "split-1", WatermarkKind.LOW, new TestOffset(1)),
                        WatermarkEvent.create(
                                PARTITION,
                                TOPIC,
                                "split-1",
                                WatermarkKind.HIGH,
                                new TestOffset(2)));
        SourceFieldReadingEmitter emitter =
                new SourceFieldReadingEmitter(
                        new CountingDeserializationSchema(), offsetFactory, mockContext());

        emitter.emitRecord(new SourceRecords(watermarks), new CountingCollector(), splitState);

        Assertions.assertEquals(
                0,
                emitter.recordOverloadCalls,
                "A snapshot watermark carries no row fields, so it must not reach the overridable "
                        + "getOffsetPosition(SourceRecord)");
        Assertions.assertEquals(new TestOffset(1), splitState.getLowWatermark());
        Assertions.assertEquals(new TestOffset(2), splitState.getHighWatermark());
        Assertions.assertEquals(
                2, offsetFactory.specificCalls, "Both watermarks resolve their offset map");
    }

    @Test
    void testIncrementalRecordsStillUseTheRecordOverload() throws Exception {
        CountingOffsetFactory offsetFactory = new CountingOffsetFactory();
        IncrementalSplitState splitState =
                new IncrementalSplitState(
                        incrementalSplit(
                                new ArrayList<>(
                                        Collections.singletonList(
                                                completedSplitInfo(
                                                        new TestOffset(Long.MAX_VALUE))))));
        List<SourceRecord> records = dataRecords(3);
        SourceFieldReadingEmitter emitter =
                new SourceFieldReadingEmitter(
                        new CountingDeserializationSchema(), offsetFactory, mockContext());

        emitter.emitRecord(new SourceRecords(records), new CountingCollector(), splitState);

        Assertions.assertEquals(
                records.size(),
                emitter.recordOverloadCalls,
                "An incremental record still resolves its position once through the overridable "
                        + "getOffsetPosition(SourceRecord)");
        Assertions.assertEquals(new TestOffset(3), splitState.getStartupOffset());
    }

    @Test
    void testTracksEmittedBoundaryOnlyAfterSuccessfulNormalDml() throws Exception {
        long targetTsMs = 1_716_076_800_000L;
        RecordBoundaryOffsetFactory offsetFactory = new RecordBoundaryOffsetFactory();
        IncrementalSplit initialSplit =
                new IncrementalSplit(
                        "split-1",
                        Collections.singletonList(TABLE_ID),
                        new RecordBoundaryTestOffset(0),
                        null,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.singletonMap(TABLE_ID, targetTsMs));
        IncrementalSplitState splitState = new IncrementalSplitState(initialSplit);
        IncrementalSourceRecordEmitter<Long> emitter = emitter(offsetFactory, mockContext());

        Envelope envelope =
                Envelope.defineSchema()
                        .withName(TOPIC + ".Envelope")
                        .withRecord(rowSchema)
                        .withSource(sourceSchema)
                        .build();

        // 1. Downstream failure must not advance startupOffset, mark emittedBoundaryTables, or
        //    clear pendingTableStartupTimestamps.
        Collector<Long> failingCollector =
                new Collector<Long>() {
                    @Override
                    public void collect(Long record) {
                        throw new IllegalStateException("sink failure");
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return this;
                    }
                };
        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        emitter.emitRecord(
                                SourceRecords.fromSingleRecord(
                                        dataRecordAt(envelope, 10L, targetTsMs + 1000L)),
                                failingCollector,
                                splitState));
        IncrementalSplit afterFailure = splitState.toSourceSplit();
        Assertions.assertEquals(new RecordBoundaryTestOffset(0), afterFailure.getStartupOffset());
        Assertions.assertTrue(afterFailure.getEmittedBoundaryTables().isEmpty());
        Assertions.assertEquals(
                Collections.singletonMap(TABLE_ID, targetTsMs),
                afterFailure.getPendingTableStartupTimestamps());

        // 2. Heartbeat advances startupOffset without marking emittedBoundaryTables or clearing
        //    pendingTableStartupTimestamps.
        Schema heartbeatSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.common.Heartbeat")
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .build();
        SourceRecord heartbeat =
                new SourceRecord(
                        PARTITION,
                        Collections.singletonMap("pos", "15"),
                        "__debezium-heartbeat.server1",
                        null,
                        null,
                        heartbeatSchema,
                        new Struct(heartbeatSchema).put("ts_ms", targetTsMs + 2000L));
        emitter.emitRecord(
                SourceRecords.fromSingleRecord(heartbeat), new CountingCollector(), splitState);
        IncrementalSplit afterHeartbeat = splitState.toSourceSplit();
        Assertions.assertEquals(
                new RecordBoundaryTestOffset(15), afterHeartbeat.getStartupOffset());
        Assertions.assertTrue(afterHeartbeat.getEmittedBoundaryTables().isEmpty());
        Assertions.assertEquals(
                Collections.singletonMap(TABLE_ID, targetTsMs),
                afterHeartbeat.getPendingTableStartupTimestamps());

        // 3. PK-update DELETE with __debezium.newkey header must NOT advance startupOffset or mark
        //    an exclusive boundary so a checkpoint between DELETE and CREATE replays both halves.
        SourceRecord baseDelete = dataRecordAt(envelope, 20L, targetTsMs + 3000L);
        ConnectHeaders newKeyHeaders = new ConnectHeaders();
        newKeyHeaders.addString("__debezium.newkey", "new-pk");
        SourceRecord pkUpdateDelete =
                new SourceRecord(
                        baseDelete.sourcePartition(),
                        baseDelete.sourceOffset(),
                        baseDelete.topic(),
                        null,
                        baseDelete.keySchema(),
                        baseDelete.key(),
                        baseDelete.valueSchema(),
                        baseDelete.value(),
                        null,
                        newKeyHeaders);
        emitter.emitRecord(
                SourceRecords.fromSingleRecord(pkUpdateDelete),
                new CountingCollector(),
                splitState);
        IncrementalSplit afterPkDelete = splitState.toSourceSplit();
        Assertions.assertEquals(new RecordBoundaryTestOffset(15), afterPkDelete.getStartupOffset());
        Assertions.assertTrue(afterPkDelete.getEmittedBoundaryTables().isEmpty());
        Assertions.assertEquals(
                Collections.singletonMap(TABLE_ID, targetTsMs),
                afterPkDelete.getPendingTableStartupTimestamps());

        // 4. Matching CREATE at the same offset (or normal DML) advances startupOffset, records
        //    emitted boundary + GTID transaction id, and clears pendingTableStartupTimestamps,
        //    resolving offset only once per record.
        offsetFactory.specificCalls = 0;
        emitter.emitRecord(
                SourceRecords.fromSingleRecord(
                        dataRecordAt(envelope, 20L, targetTsMs + 3000L, "uuid-1:42")),
                new CountingCollector(),
                splitState);
        IncrementalSplit afterNormalDml = splitState.toSourceSplit();
        Assertions.assertEquals(1, offsetFactory.specificCalls);
        Assertions.assertEquals(
                new RecordBoundaryTestOffset(20), afterNormalDml.getStartupOffset());
        Assertions.assertEquals(
                Collections.singleton(TABLE_ID), afterNormalDml.getEmittedBoundaryTables());
        Assertions.assertEquals(
                Collections.singletonMap(TABLE_ID, "uuid-1:42"),
                afterNormalDml.getEmittedBoundaryTransactionIds());
        Assertions.assertTrue(afterNormalDml.getPendingTableStartupTimestamps().isEmpty());
    }

    private static void assertNoResolvedRecordRetained(IncrementalSourceRecordEmitter<?> emitter)
            throws Exception {
        for (String fieldName : new String[] {"resolvedPositionRecord", "resolvedPosition"}) {
            java.lang.reflect.Field field =
                    IncrementalSourceRecordEmitter.class.getDeclaredField(fieldName);
            field.setAccessible(true);
            Assertions.assertNull(
                    field.get(emitter),
                    "the emitter must not retain " + fieldName + " after the emission ends");
        }
    }

    private List<SourceRecord> dataRecords(int count) {
        Envelope envelope =
                Envelope.defineSchema()
                        .withName(TOPIC + ".Envelope")
                        .withRecord(rowSchema)
                        .withSource(sourceSchema)
                        .build();
        List<SourceRecord> records = new ArrayList<>(count);
        for (long position = 1; position <= count; position++) {
            records.add(dataRecord(envelope, position));
        }
        return records;
    }

    private SourceRecord dataRecord(Envelope envelope, long position) {
        return dataRecordAt(envelope, position, System.currentTimeMillis());
    }

    private SourceRecord dataRecordAt(Envelope envelope, long position, long timestamp) {
        return dataRecordAt(envelope, position, timestamp, null);
    }

    private SourceRecord dataRecordAt(
            Envelope envelope, long position, long timestamp, String gtid) {
        Struct source =
                new Struct(sourceSchema)
                        .put("db", "inventory")
                        .put("table", "customers")
                        .put("ts_ms", timestamp)
                        .put("file", BINLOG_FILE)
                        .put("pos", position)
                        .put("row", 0)
                        .put("gtid", gtid);
        Map<String, Object> offset = new HashMap<>();
        offset.put("file", BINLOG_FILE);
        offset.put("pos", position);
        offset.put("row", 0L);
        offset.put("ts_sec", timestamp / 1000);
        Struct after = new Struct(rowSchema).put("id", position).put("name", "name-" + position);
        return new SourceRecord(
                PARTITION,
                offset,
                TOPIC,
                keySchema,
                new Struct(keySchema).put("id", position),
                envelope.schema(),
                envelope.create(after, source, Instant.ofEpochMilli(timestamp)));
    }

    private static IncrementalSplit incrementalSplit(
            List<CompletedSnapshotSplitInfo> completedSnapshotSplitInfos) {
        return new IncrementalSplit(
                "split-1",
                Collections.singletonList(TABLE_ID),
                new TestOffset(0),
                null,
                completedSnapshotSplitInfos);
    }

    private static CompletedSnapshotSplitInfo completedSplitInfo(long highWatermark) {
        return completedSplitInfo(new TestOffset(highWatermark));
    }

    private static CompletedSnapshotSplitInfo completedSplitInfo(Offset highWatermark) {
        return new CompletedSnapshotSplitInfo(
                "completed-split",
                TABLE_ID,
                SPLIT_KEY_TYPE,
                null,
                null,
                new SnapshotSplitWatermark("completed-split", new TestOffset(0), highWatermark));
    }

    private static SourceReader.Context mockContext() {
        return Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
    }

    private static IncrementalSourceRecordEmitter<Long> emitter(
            OffsetFactory offsetFactory, SourceReader.Context context) {
        return new IncrementalSourceRecordEmitter<>(
                new CountingDeserializationSchema(), offsetFactory, context);
    }

    /**
     * A custom emitter that resolves the position of an ordinary record from its Debezium row
     * source block, which is exactly the extension point a connector may override. A watermark
     * signal value has no such field, so reaching this overload with a watermark fails.
     */
    private static final class SourceFieldReadingEmitter
            extends IncrementalSourceRecordEmitter<Long> {

        private int recordOverloadCalls;

        private SourceFieldReadingEmitter(
                DebeziumDeserializationSchema<Long> deserializationSchema,
                OffsetFactory offsetFactory,
                SourceReader.Context context) {
            super(deserializationSchema, offsetFactory, context);
        }

        @Override
        public Offset getOffsetPosition(SourceRecord dataRecord) {
            recordOverloadCalls++;
            Struct source = ((Struct) dataRecord.value()).getStruct(Envelope.FieldName.SOURCE);
            return new TestOffset(source.getInt64("pos"));
        }
    }

    private static final class CountingDeserializationSchema
            implements DebeziumDeserializationSchema<Long> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(SourceRecord record, Collector<Long> out) {
            out.collect(1L);
        }

        @Override
        public List<CatalogTable> getProducedType() {
            return Collections.emptyList();
        }

        @Override
        public Map<TableId, byte[]> getHistoryTableChanges() {
            return Collections.emptyMap();
        }
    }

    private static final class CountingCollector implements Collector<Long> {

        private int count;

        @Override
        public void collect(Long record) {
            count++;
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    /** Counts how many times the emitter builds an offset from a Debezium offset map. */
    private static final class CountingOffsetFactory extends OffsetFactory {

        private static final long serialVersionUID = 1L;

        private int specificCalls;

        @Override
        public Offset earliest() {
            return new TestOffset(0);
        }

        @Override
        public Offset neverStop() {
            return new TestOffset(Long.MAX_VALUE);
        }

        @Override
        public Offset latest() {
            return new TestOffset(0);
        }

        @Override
        public Offset specific(Map<String, String> offset) {
            specificCalls++;
            return new TestOffset(Long.parseLong(offset.get("pos")));
        }

        @Override
        public Offset specific(String filename, Long position) {
            return new TestOffset(position);
        }

        @Override
        public Offset timestamp(long timestamp) {
            return new TestOffset(timestamp);
        }
    }

    private static final class TestOffset extends Offset {

        private static final long serialVersionUID = 1L;

        private final long position;

        private TestOffset(long position) {
            this.position = position;
            this.offset = Collections.singletonMap("pos", String.valueOf(position));
        }

        @Override
        public int compareTo(Offset other) {
            return Long.compare(position, ((TestOffset) other).position);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof TestOffset && ((TestOffset) other).position == position;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(position);
        }

        @Override
        public String toString() {
            return "TestOffset(" + position + ")";
        }
    }

    private static final class RecordBoundaryOffsetFactory extends OffsetFactory {
        private static final long serialVersionUID = 1L;
        private int specificCalls;

        @Override
        public Offset earliest() {
            return new RecordBoundaryTestOffset(0);
        }

        @Override
        public Offset neverStop() {
            return new RecordBoundaryTestOffset(Long.MAX_VALUE);
        }

        @Override
        public Offset latest() {
            return new RecordBoundaryTestOffset(0);
        }

        @Override
        public Offset specific(Map<String, String> offset) {
            specificCalls++;
            return new RecordBoundaryTestOffset(Long.parseLong(offset.get("pos")));
        }

        @Override
        public Offset specific(String filename, Long position) {
            return new RecordBoundaryTestOffset(position);
        }

        @Override
        public Offset timestamp(long timestamp) {
            return new RecordBoundaryTestOffset(timestamp);
        }
    }

    private static final class RecordBoundaryTestOffset extends Offset {
        private static final long serialVersionUID = 1L;
        private final long position;

        private RecordBoundaryTestOffset(long position) {
            this.position = position;
            this.offset = Collections.singletonMap("pos", String.valueOf(position));
        }

        @Override
        public boolean supportsRecordBoundary() {
            return true;
        }

        @Override
        public Optional<Boolean> isAtOrBeforeEmittedRecord(
                String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
            if (emittedBoundary instanceof RecordBoundaryTestOffset) {
                return Optional.of(
                        this.position <= ((RecordBoundaryTestOffset) emittedBoundary).position);
            }
            return Optional.empty();
        }

        @Override
        public int compareTo(Offset other) {
            return Long.compare(position, ((RecordBoundaryTestOffset) other).position);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof RecordBoundaryTestOffset
                    && ((RecordBoundaryTestOffset) other).position == position;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(position);
        }
    }
}
