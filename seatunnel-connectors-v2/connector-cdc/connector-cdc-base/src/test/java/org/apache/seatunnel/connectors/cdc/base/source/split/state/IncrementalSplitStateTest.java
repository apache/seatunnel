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

package org.apache.seatunnel.connectors.cdc.base.source.split.state;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;
import lombok.AllArgsConstructor;
import lombok.ToString;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class IncrementalSplitStateTest {

    @Test
    public void testMarkEnterPureIncrementPhaseIfNeed() {
        Offset startupOffset = new TestOffset(100);
        List<CompletedSnapshotSplitInfo> snapshotSplits = Collections.emptyList();
        IncrementalSplit split = createIncrementalSplit(startupOffset, snapshotSplits);
        IncrementalSplitState splitState = new IncrementalSplitState(split);
        Assertions.assertNull(splitState.getMaxSnapshotSplitsHighWatermark());
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(null));

        startupOffset = new TestOffset(100);
        snapshotSplits =
                Stream.of(
                                createCompletedSnapshotSplitInfo(
                                        "test1", new TestOffset(100), new TestOffset(100)),
                                createCompletedSnapshotSplitInfo(
                                        "test2", new TestOffset(100), new TestOffset(100)))
                        .collect(Collectors.toList());
        split = createIncrementalSplit(startupOffset, snapshotSplits);
        splitState = new IncrementalSplitState(split);
        Assertions.assertEquals(startupOffset, splitState.getMaxSnapshotSplitsHighWatermark());
        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(99)));
        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(snapshotSplits.isEmpty());
        Assertions.assertTrue(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(100)));
        Assertions.assertTrue(snapshotSplits.isEmpty());
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(100)));
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(101)));

        startupOffset = new TestOffset(100);
        snapshotSplits =
                Stream.of(
                                createCompletedSnapshotSplitInfo(
                                        "test1", new TestOffset(1), new TestOffset(50)),
                                createCompletedSnapshotSplitInfo(
                                        "test2", new TestOffset(50), new TestOffset(200)))
                        .collect(Collectors.toList());
        split = createIncrementalSplit(startupOffset, snapshotSplits);
        splitState = new IncrementalSplitState(split);
        Assertions.assertEquals(
                new TestOffset(200), splitState.getMaxSnapshotSplitsHighWatermark());
        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertTrue(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(201)));
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertTrue(snapshotSplits.isEmpty());
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(200)));
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(201)));
        Assertions.assertFalse(splitState.markEnterPureIncrementPhaseIfNeed(new TestOffset(202)));
    }

    @Test
    public void testAutoEnterPureIncrementPhaseIfAllowed() {
        Offset startupOffset = new TestOffset(100);
        List<CompletedSnapshotSplitInfo> snapshotSplits = Collections.emptyList();
        IncrementalSplit split = createIncrementalSplit(startupOffset, snapshotSplits);
        IncrementalSplitState splitState = new IncrementalSplitState(split);
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.autoEnterPureIncrementPhaseIfAllowed());

        startupOffset = new TestOffset(100);
        snapshotSplits =
                Stream.of(
                                createCompletedSnapshotSplitInfo(
                                        "test1", new TestOffset(100), new TestOffset(100)),
                                createCompletedSnapshotSplitInfo(
                                        "test2", new TestOffset(100), new TestOffset(100)))
                        .collect(Collectors.toList());
        split = createIncrementalSplit(startupOffset, snapshotSplits);
        splitState = new IncrementalSplitState(split);

        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertTrue(splitState.autoEnterPureIncrementPhaseIfAllowed());
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.autoEnterPureIncrementPhaseIfAllowed());
        Assertions.assertTrue(splitState.isEnterPureIncrementPhase());

        startupOffset = new TestOffset(100);
        snapshotSplits =
                Stream.of(
                                createCompletedSnapshotSplitInfo(
                                        "test1", new TestOffset(100), new TestOffset(100)),
                                createCompletedSnapshotSplitInfo(
                                        "test2", new TestOffset(100), new TestOffset(101)))
                        .collect(Collectors.toList());
        split = createIncrementalSplit(startupOffset, snapshotSplits);
        splitState = new IncrementalSplitState(split);
        Assertions.assertFalse(splitState.isEnterPureIncrementPhase());
        Assertions.assertFalse(splitState.autoEnterPureIncrementPhaseIfAllowed());
    }

    @Test
    public void testCheckpointKeepsRestoredTableOffsetsUntilTheSplitReadsPastThem() {
        TableId table1 = new TableId("db", "schema", "table1");
        TableId table2 = new TableId("db", "schema", "table2");
        Map<TableId, Offset> tableStartupOffsets = new HashMap<>();
        tableStartupOffsets.put(table1, new TestOffset(150));
        tableStartupOffsets.put(table2, new TestOffset(200));
        IncrementalSplit split =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(table1, table2),
                        new TestOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        tableStartupOffsets);
        IncrementalSplitState splitState = new IncrementalSplitState(split);

        Assertions.assertEquals(
                tableStartupOffsets, splitState.toSourceSplit().getTableStartupOffsets());

        splitState.setStartupOffset(new TestOffset(150));
        Assertions.assertEquals(
                Collections.singletonMap(table2, new TestOffset(200)),
                splitState.toSourceSplit().getTableStartupOffsets());

        splitState.setStartupOffset(new TestOffset(200));
        Assertions.assertTrue(splitState.toSourceSplit().getTableStartupOffsets().isEmpty());
    }

    @Test
    public void testCheckpointCompressesEmittedRecordBoundariesAcrossSharedOffset() {
        TableId tableA = new TableId("db", "schema", "table_a");
        TableId tableB = new TableId("db", "schema", "table_b");
        Map<TableId, String> emittedTxIds = new HashMap<>();
        emittedTxIds.put(tableA, "");
        emittedTxIds.put(tableB, "");
        IncrementalSplit split =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(tableA, tableB),
                        new RecordBoundaryOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, new RecordBoundaryOffset(400)),
                        emittedTxIds,
                        Collections.emptyMap());
        IncrementalSplitState splitState = new IncrementalSplitState(split);

        // S (100) < C_A (400), S (100) == C_B (100): A stays in tableStartupOffsets + emitted;
        // B is dropped from tableStartupOffsets but remains in emittedBoundaryTables.
        IncrementalSplit cp1 = splitState.toSourceSplit();
        Assertions.assertEquals(
                Collections.singletonMap(tableA, new RecordBoundaryOffset(400)),
                cp1.getTableStartupOffsets());
        Assertions.assertEquals(
                new java.util.HashSet<>(Arrays.asList(tableA, tableB)),
                cp1.getEmittedBoundaryTables());

        // Advance shared offset to 400 (S == C_A, S > C_B): B is dropped completely, A stays
        // in emittedBoundaryTables without needing tableStartupOffsets.
        splitState.setStartupOffset(new RecordBoundaryOffset(400));
        IncrementalSplit cp2 = splitState.toSourceSplit();
        Assertions.assertTrue(cp2.getTableStartupOffsets().isEmpty());
        Assertions.assertEquals(Collections.singleton(tableA), cp2.getEmittedBoundaryTables());

        // Advance shared offset to 450 (S > C_A): both dropped.
        splitState.setStartupOffset(new RecordBoundaryOffset(450));
        IncrementalSplit cp3 = splitState.toSourceSplit();
        Assertions.assertTrue(cp3.getTableStartupOffsets().isEmpty());
        Assertions.assertTrue(cp3.getEmittedBoundaryTables().isEmpty());
    }

    @Test
    public void testPendingTimestampSurvivesHeartbeatAndOtherTableDmlUntilQualifyingRecord() {
        TableId tableA = new TableId("db", "schema", "table_a");
        TableId tableB = new TableId("db", "schema", "table_b");
        long targetTsMs = 1_716_076_800_500L;
        IncrementalSplit legacyMixedSplit =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(tableA, tableB),
                        new TimestampPlaceholderOffset(targetTsMs / 1000L),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, new RecordBoundaryOffset(400)));
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);
        IncrementalSplitState splitState =
                new IncrementalSplitState(legacyMixedSplit, startupConfig);

        Assertions.assertTrue(splitState.hasPendingTableStartupTimestamps());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, targetTsMs),
                splitState.toSourceSplit().getPendingTableStartupTimestamps());

        // Heartbeat or A's DML advances shared offset to concrete 500; B must keep pending ts.
        splitState.recordEmittedData(tableA, new RecordBoundaryOffset(500), targetTsMs - 1000L);
        IncrementalSplit afterA = splitState.toSourceSplit();
        Assertions.assertEquals(new RecordBoundaryOffset(500), afterA.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, targetTsMs),
                afterA.getPendingTableStartupTimestamps());
        Assertions.assertEquals(Collections.singleton(tableA), afterA.getEmittedBoundaryTables());

        // A heartbeat at 550 still preserves B's pending timestamp.
        splitState.setStartupOffset(new RecordBoundaryOffset(550));
        Assertions.assertEquals(
                Collections.singletonMap(tableB, targetTsMs),
                splitState.toSourceSplit().getPendingTableStartupTimestamps());

        // A non-qualifying B record (< T) does NOT clear B's pending timestamp.
        splitState.recordEmittedData(tableB, new RecordBoundaryOffset(560), targetTsMs - 500L);
        Assertions.assertEquals(
                Collections.singletonMap(tableB, targetTsMs),
                splitState.toSourceSplit().getPendingTableStartupTimestamps());

        // Once B emits a qualifying record (>= T), its pending timestamp is cleared; A also keeps
        // its emitted boundary marker aligned with the split's latest emitted offset (600).
        splitState.recordEmittedData(tableB, new RecordBoundaryOffset(600), targetTsMs + 500L);
        IncrementalSplit afterB = splitState.toSourceSplit();
        Assertions.assertTrue(afterB.getPendingTableStartupTimestamps().isEmpty());
        Assertions.assertEquals(
                new java.util.HashSet<>(Arrays.asList(tableA, tableB)),
                afterB.getEmittedBoundaryTables());
    }

    @Test
    public void testCheckpointRetainsEmittedBoundaryTxIdWhenSiblingAdvancesSplitOffset() {
        TableId tableA = new TableId("db", "schema", "table_a");
        TableId tableC = new TableId("db", "schema", "table_c");
        IncrementalSplit split =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(tableA, tableC),
                        new RecordBoundaryOffset(100),
                        null,
                        Collections.emptyList());
        IncrementalSplitState splitState = new IncrementalSplitState(split);

        splitState.recordEmittedData(tableA, new RecordBoundaryOffset(200), "tx-10", 1000L);
        splitState.recordEmittedData(tableC, new RecordBoundaryOffset(300), "tx-11", 2000L);

        IncrementalSplit checkpoint = splitState.toSourceSplit();
        Assertions.assertEquals(new RecordBoundaryOffset(300), checkpoint.getStartupOffset());
        Assertions.assertTrue(checkpoint.getTableStartupOffsets().isEmpty());
        Assertions.assertEquals("tx-11", checkpoint.getEmittedBoundaryTransactionIds().get(tableA));
        Assertions.assertEquals("tx-11", checkpoint.getEmittedBoundaryTransactionIds().get(tableC));
    }

    @Test
    public void testCheckpointPreservesEmittedBoundaryWhenOrderingIsUnproven() {
        TableId tableA = new TableId("db", "schema", "table_a");
        TableId tableB = new TableId("db", "schema", "table_b");
        Offset boundaryA = new UnprovenOrderingOffset(400);
        IncrementalSplit split =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(tableA, tableB),
                        new UnprovenOrderingOffset(100),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, boundaryA),
                        Collections.singletonMap(tableA, "tx-a-400"),
                        Collections.emptyMap());
        IncrementalSplitState splitState = new IncrementalSplitState(split);

        // Even when startupOffset advances to a value that coarse compareTo orders after 400,
        // unproven record ordering (Optional.empty()) must retain A's emitted boundary instead of
        // silently dropping it.
        splitState.recordEmittedData(tableB, new UnprovenOrderingOffset(500), "tx-b-500", 1000L);
        IncrementalSplit checkpoint = splitState.toSourceSplit();
        Assertions.assertEquals(
                Collections.singletonMap(tableA, boundaryA), checkpoint.getTableStartupOffsets());
        Assertions.assertEquals(
                "tx-a-400", checkpoint.getEmittedBoundaryTransactionIds().get(tableA));
        Assertions.assertEquals(
                "tx-b-500", checkpoint.getEmittedBoundaryTransactionIds().get(tableB));
    }

    @Test
    public void testPendingTimestampSupportsEpochZero() {
        TableId tableA = new TableId("db", "schema", "table_a");
        TableId tableB = new TableId("db", "schema", "table_b");
        IncrementalSplit split =
                new IncrementalSplit(
                        "test",
                        Arrays.asList(tableA, tableB),
                        new TimestampPlaceholderOffset(0L),
                        null,
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, new RecordBoundaryOffset(400)));
        StartupConfig startupConfig = new StartupConfig(StartupMode.TIMESTAMP, null, null, 0L);
        IncrementalSplitState splitState = new IncrementalSplitState(split, startupConfig);

        Assertions.assertTrue(splitState.hasPendingTableStartupTimestamps());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, 0L),
                splitState.toSourceSplit().getPendingTableStartupTimestamps());
    }

    private static IncrementalSplit createIncrementalSplit(
            Offset startupOffset, List<CompletedSnapshotSplitInfo> snapshotSplits) {
        return new IncrementalSplit(
                "test",
                Arrays.asList(new TableId("db", "schema", "table")),
                startupOffset,
                null,
                snapshotSplits,
                (List<CatalogTable>) null,
                Collections.emptyMap());
    }

    private static CompletedSnapshotSplitInfo createCompletedSnapshotSplitInfo(
            String splitId, Offset lowWatermark, Offset highWatermark) {
        return new CompletedSnapshotSplitInfo(
                splitId,
                new TableId("db", "schema", "table"),
                null,
                null,
                null,
                new SnapshotSplitWatermark(null, lowWatermark, highWatermark));
    }

    @ToString
    @AllArgsConstructor
    static class TestOffset extends Offset {
        private int offset;

        @Override
        public int compareTo(Offset o) {
            return Integer.compare(offset, ((TestOffset) o).offset);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TestOffset && offset == ((TestOffset) o).offset;
        }
    }

    @ToString
    static class RecordBoundaryOffset extends Offset {
        private final int offset;

        RecordBoundaryOffset(int offset) {
            this.offset = offset;
        }

        @Override
        public boolean supportsRecordBoundary() {
            return true;
        }

        @Override
        public Optional<Boolean> isAtOrBeforeEmittedRecord(
                String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
            if (emittedBoundary instanceof RecordBoundaryOffset) {
                return Optional.of(offset <= ((RecordBoundaryOffset) emittedBoundary).offset);
            }
            return Optional.empty();
        }

        @Override
        public int compareTo(Offset o) {
            if (o instanceof TimestampPlaceholderOffset) {
                return 1;
            }
            return Integer.compare(offset, ((RecordBoundaryOffset) o).offset);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof RecordBoundaryOffset && offset == ((RecordBoundaryOffset) o).offset;
        }
    }

    @ToString
    static class TimestampPlaceholderOffset extends Offset {
        private final long timestampSec;

        TimestampPlaceholderOffset(long timestampSec) {
            this.timestampSec = timestampSec;
        }

        @Override
        public boolean isTimestampOffset() {
            return true;
        }

        @Override
        public int compareTo(Offset o) {
            if (o instanceof TimestampPlaceholderOffset) {
                return Long.compare(timestampSec, ((TimestampPlaceholderOffset) o).timestampSec);
            }
            return -1;
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TimestampPlaceholderOffset
                    && timestampSec == ((TimestampPlaceholderOffset) o).timestampSec;
        }
    }

    @ToString
    static class UnprovenOrderingOffset extends Offset {
        private final int offset;

        UnprovenOrderingOffset(int offset) {
            this.offset = offset;
        }

        @Override
        public boolean supportsRecordBoundary() {
            return true;
        }

        @Override
        public Optional<Boolean> isAtOrBeforeEmittedRecord(
                String currentRecordTxId, Offset emittedBoundary, String emittedBoundaryTxId) {
            return Optional.empty();
        }

        @Override
        public int compareTo(Offset o) {
            return Integer.compare(offset, ((UnprovenOrderingOffset) o).offset);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof UnprovenOrderingOffset
                    && offset == ((UnprovenOrderingOffset) o).offset;
        }
    }
}
