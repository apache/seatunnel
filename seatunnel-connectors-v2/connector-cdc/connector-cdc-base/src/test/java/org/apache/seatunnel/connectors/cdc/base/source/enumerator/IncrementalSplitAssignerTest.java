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

package org.apache.seatunnel.connectors.cdc.base.source.enumerator;

import org.apache.seatunnel.shade.org.apache.commons.lang3.SerializationUtils;

import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.IncrementalSourceStreamFetcher;
import org.apache.seatunnel.connectors.cdc.base.source.split.CompletedSnapshotSplitInfo;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static io.debezium.connector.AbstractSourceInfo.DEBEZIUM_CONNECTOR_KEY;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IncrementalSplitAssignerTest {

    @Test
    void shouldReuseCheckpointedStartupOffsetAfterRestore() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset committedOffset = mock(Offset.class);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.committedOffset()).thenReturn(committedOffset);
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        SplitAssigner.Context<SourceConfig> context = createContext(sourceConfig);
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(context, 1, offsetFactory);
        IncrementalSplit restoredSplit = assigner.getNext().get().asIncrementalSplit();
        assertSame(committedOffset, restoredSplit.getStartupOffset());
        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig), 1, offsetFactory, checkpoint);
        restoredAssigner.addSplits(Collections.singletonList(restoredSplit));
        assertSame(
                committedOffset,
                restoredAssigner.getNext().get().asIncrementalSplit().getStartupOffset());

        verify(offsetFactory).committedOffset();
    }

    @Test
    void shouldSkipEmptyBucketsWhenCapturedTablesAreLessThanParallelism() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.neverStop()).thenReturn(mock(Offset.class));

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(
                                sourceConfig,
                                Collections.singleton(TableId.parse("database.schema.table"))),
                        2,
                        offsetFactory);

        Optional<IncrementalSplit> firstSplit =
                assigner.getNext().map(split -> split.asIncrementalSplit());

        assertTrue(firstSplit.isPresent());
        assertEquals(1, firstSplit.get().getTableIds().size());
        assertEquals("incremental-split-0", firstSplit.get().splitId());
        assertFalse(assigner.getNext().isPresent());
    }

    @Test
    void shouldReturnEmptyWhenNoCapturedTablesRemain() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, Collections.emptySet()), 2, offsetFactory);

        assertFalse(assigner.getNext().isPresent());
        assertTrue(assigner.noMoreSplits());
    }

    @Test
    void shouldReassignTablesRestoredFromCheckpointWithTheirWatermark() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset startupOffset = mock(Offset.class);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId tableId = TableId.parse("database.schema.table");
        IncrementalSplit restoredSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableId),
                        startupOffset,
                        stoppingOffset,
                        Collections.emptyList());
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(createContext(sourceConfig), 1, offsetFactory);
        assigner.addSplits(Collections.singletonList(restoredSplit));

        Optional<IncrementalSplit> reassignedSplit =
                assigner.getNext().map(split -> split.asIncrementalSplit());

        assertTrue(reassignedSplit.isPresent());
        assertEquals(Collections.singletonList(tableId), reassignedSplit.get().getTableIds());
        assertSame(startupOffset, reassignedSplit.get().getStartupOffset());
    }

    @Test
    void shouldResolveLatestStopOffsetOnceAtSplitCreationAndReuseAfterRestore() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset committedOffset = mock(Offset.class);
        Offset resolvedOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.LATEST, null, null, null));
        when(offsetFactory.committedOffset()).thenReturn(committedOffset);
        when(offsetFactory.latest()).thenReturn(resolvedOffset);

        SplitAssigner.Context<SourceConfig> context = createContext(sourceConfig);
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(context, 1, offsetFactory);

        // The single authoritative resolution happens exactly once, when the first
        // incremental split is created; the same value is used for the split handed to
        // the reader and stored in the checkpoint, so they can never diverge.
        IncrementalSplit restoredSplit =
                assigner.getNext().map(split -> split.asIncrementalSplit()).get();
        assertSame(resolvedOffset, restoredSplit.getStopOffset());
        verify(offsetFactory, times(1)).latest();

        // Snapshot phase completes: no second resolution, the resolved value is reused.
        assertTrue(assigner.completedSnapshotPhase(Collections.emptyList()));
        verify(offsetFactory, times(1)).latest();

        // The checkpoint stores the resolved stop offset...
        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);

        // ...and a restored assigner reuses it instead of re-resolving (no drift, and no
        // boundary change on restore: the checkpointed value is the same one the running
        // reader was already stopping at).
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig), 1, offsetFactory, checkpoint);
        restoredAssigner.addSplits(Collections.singletonList(restoredSplit));
        assertSame(
                resolvedOffset,
                restoredAssigner.getNext().get().asIncrementalSplit().getStopOffset());
        verify(offsetFactory, times(1)).latest();
    }

    @Test
    void shouldRestoreResolvedStopOffsetFromInFlightSplitOnLegacyCheckpointRestore() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset committedOffset = mock(Offset.class);
        Offset resolvedOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.LATEST, null, null, null));
        when(offsetFactory.committedOffset()).thenReturn(committedOffset);

        // A legacy checkpoint (written before the stopOffset field existed) restores the
        // assigner with resolvedStopOffset == null.
        IncrementalPhaseState legacyCheckpoint = new IncrementalPhaseState(committedOffset);
        SplitAssigner.Context<SourceConfig> context = createContext(sourceConfig);
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(context, 1, offsetFactory, legacyCheckpoint);

        // An already-assigned incremental split is handed back to the enumerator via
        // addSplits() (e.g. a reader task failure/retry within the same job run); it still
        // carries the previously resolved stop offset.
        IncrementalSplit inFlightSplit =
                new IncrementalSplit(
                        "incremental-1",
                        Collections.singletonList(TableId.parse("database.schema.table")),
                        committedOffset,
                        resolvedOffset,
                        Collections.emptyList());
        restoredAssigner.addSplits(Collections.singletonList(inFlightSplit));

        // The assigner adopts the in-flight split's stop offset as its resolvedStopOffset,
        // so the next split created reuses it instead of re-resolving latest() (and drifting
        // the stop boundary after a restore).
        IncrementalSplit nextSplit = restoredAssigner.getNext().get().asIncrementalSplit();
        assertSame(resolvedOffset, nextSplit.getStopOffset());
        verify(offsetFactory, never()).latest();
    }

    @Test
    void shouldStartRegroupedSplitAtEarliestRestoredOffsetAndKeepLaterTableOffsets() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        TableId table1 = TableId.parse("database.schema.table1");
        TableId table2 = TableId.parse("database.schema.table2");
        Offset stoppingOffset = mock(Offset.class);

        // incremental.parallelism was 2: each table was read by its own split, and the split of
        // table2 had read further than the split of table1 when the checkpoint was taken.
        IncrementalSplit restoredSplit1 =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(table1),
                        new TestOffset(100),
                        stoppingOffset,
                        Collections.emptyList());
        IncrementalSplit restoredSplit2 =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(table2),
                        new TestOffset(200),
                        stoppingOffset,
                        Collections.emptyList());
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, new HashSet<>(Arrays.asList(table1, table2))),
                        1,
                        mock(OffsetFactory.class));
        assigner.addSplits(Arrays.asList(restoredSplit1, restoredSplit2));

        IncrementalSplit split = assigner.getNext().get().asIncrementalSplit();

        assertEquals(
                new HashSet<>(Arrays.asList(table1, table2)), new HashSet<>(split.getTableIds()));
        assertEquals(new TestOffset(100), split.getStartupOffset());
        assertEquals(
                Collections.singletonMap(table2, new TestOffset(200)),
                split.getTableStartupOffsets());
    }

    @Test
    void shouldKeepTableOffsetCarriedByRestoredSplit() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        TableId table1 = TableId.parse("database.schema.table1");
        TableId table2 = TableId.parse("database.schema.table2");

        // The split was checkpointed at 150 while it was still replaying up to table2's
        // restored offset 200, so it carries that offset for table2.
        IncrementalSplit restoredSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(table1, table2),
                        new TestOffset(150),
                        mock(Offset.class),
                        Collections.emptyList(),
                        null,
                        Collections.emptyMap(),
                        Collections.singletonMap(table2, new TestOffset(200)));
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, new HashSet<>(Arrays.asList(table1, table2))),
                        1,
                        mock(OffsetFactory.class));
        assigner.addSplits(Collections.singletonList(restoredSplit));

        IncrementalSplit split = assigner.getNext().get().asIncrementalSplit();

        assertEquals(new TestOffset(150), split.getStartupOffset());
        assertEquals(
                Collections.singletonMap(table2, new TestOffset(200)),
                split.getTableStartupOffsets());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldNotRecreateIncrementalSplitsWhenRestoredReadersHoldThem(boolean legacyState) {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId tableId = TableId.parse("database.schema.table");
        SplitAssigner.Context<SourceConfig> context =
                createContext(sourceConfig, Collections.singleton(tableId));
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(context, 1, offsetFactory);
        assigner.getNext();

        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);
        if (legacyState) {
            checkpoint =
                    new IncrementalPhaseState(
                            checkpoint.getStartupOffset(), checkpoint.getStopOffset(), true);
        }
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, Collections.singleton(tableId)),
                        1,
                        offsetFactory,
                        checkpoint);

        assertFalse(restoredAssigner.getNext().isPresent());
        assertTrue(restoredAssigner.noMoreSplits());
        assertFalse(restoredAssigner.waitingForAssignedSplits());
    }

    @Test
    void shouldRestoreGeneratedSplitsThatWereNotAssignedBeforeCheckpoint() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset startupOffset = mock(Offset.class);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.committedOffset()).thenReturn(startupOffset);
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId table1 = TableId.parse("database.schema.table1");
        TableId table2 = TableId.parse("database.schema.table2");
        Set<TableId> capturedTables = new HashSet<>(Arrays.asList(table1, table2));
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, capturedTables), 2, offsetFactory);

        IncrementalSplit assignedSplit = assigner.getNext().get().asIncrementalSplit();
        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);

        assertTrue(checkpoint.isSplitAssigned());
        assertEquals(1, checkpoint.getRemainingSplits().size());

        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, capturedTables), 2, offsetFactory, checkpoint);
        IncrementalSplit restoredRemainingSplit =
                restoredAssigner.getNext().get().asIncrementalSplit();
        Set<TableId> restoredTables = new HashSet<>();
        restoredTables.addAll(assignedSplit.getTableIds());
        restoredTables.addAll(restoredRemainingSplit.getTableIds());

        assertEquals(capturedTables, restoredTables);
        assertFalse(restoredAssigner.getNext().isPresent());
    }

    @Test
    void shouldPruneRemovedTablesFromCheckpointedQueue() {
        TableId retainedTable = TableId.parse("database.schema.retained");
        TableId removedTable = TableId.parse("database.schema.removed");
        Offset startupOffset = new TestOffset(100);
        Offset stopOffset = new TestOffset(300);
        Map<TableId, Offset> tableOffsets = new HashMap<>();
        tableOffsets.put(retainedTable, new TestOffset(150));
        tableOffsets.put(removedTable, new TestOffset(200));
        IncrementalSplit mixedSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(retainedTable, removedTable),
                        startupOffset,
                        stopOffset,
                        Collections.emptyList(),
                        null,
                        Collections.singletonMap(removedTable, new byte[] {1}),
                        tableOffsets);
        IncrementalSplit removedSplit =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(removedTable),
                        startupOffset,
                        stopOffset,
                        Collections.emptyList());
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(
                                mock(SourceConfig.class), Collections.singleton(retainedTable)),
                        2,
                        mock(OffsetFactory.class),
                        new IncrementalPhaseState(
                                startupOffset,
                                stopOffset,
                                true,
                                Arrays.asList(mixedSplit, removedSplit),
                                new HashSet<>(Arrays.asList(retainedTable, removedTable))));

        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);
        assertEquals(Collections.singleton(retainedTable), checkpoint.getAssignedTables());
        assertEquals(1, checkpoint.getRemainingSplits().size());
        IncrementalSplit restored = assigner.getNext().get().asIncrementalSplit();
        assertEquals(mixedSplit.splitId(), restored.splitId());
        assertEquals(Collections.singletonList(retainedTable), restored.getTableIds());
        assertSame(startupOffset, restored.getStartupOffset());
        assertSame(stopOffset, restored.getStopOffset());
        assertEquals(
                Collections.singletonMap(retainedTable, new TestOffset(150)),
                restored.getTableStartupOffsets());
        assertTrue(restored.getHistoryTableChanges().isEmpty());
        assertFalse(assigner.getNext().isPresent());
    }

    @Test
    void shouldOnlyReassignReturnedTableOnPartialFailoverAfterRestore() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset startupOffset = new TestOffset(10L);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.COMMITTED_OFFSET, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.committedOffset()).thenReturn(startupOffset);
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId customers = TableId.parse("database.schema.customers");
        TableId orders = TableId.parse("database.schema.orders");
        Set<TableId> capturedTables = new LinkedHashSet<>(Arrays.asList(customers, orders));

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, capturedTables), 2, offsetFactory);
        IncrementalSplit split0 = assigner.getNext().get().asIncrementalSplit();
        IncrementalSplit split1 = assigner.getNext().get().asIncrementalSplit();
        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);

        // After Flink restore, both readers hold their own splits locally and enumerator has
        // splitAssigned=true with empty remainingSplits/assignedSplits. If only reader 0 fails
        // and returns its split via addSplitsBack, only that split's table may be reassigned.
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, capturedTables), 2, offsetFactory, checkpoint);
        IncrementalSplit failedSplitWithNewerOffset =
                new IncrementalSplit(
                        split0.splitId(),
                        split0.getTableIds(),
                        new TestOffset(250L),
                        stoppingOffset,
                        Collections.emptyList());
        restoredAssigner.addSplits(Collections.singletonList(failedSplitWithNewerOffset));

        IncrementalSplit reassigned = restoredAssigner.getNext().get().asIncrementalSplit();
        assertEquals(split0.getTableIds(), reassigned.getTableIds());
        assertEquals(new TestOffset(250L), reassigned.getStartupOffset());
        assertFalse(restoredAssigner.getNext().isPresent());
        assertFalse(reassigned.getTableIds().containsAll(split1.getTableIds()));
    }

    @Test
    void shouldAssignAddedTableWithReturnedSplitAfterRestore() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset startupOffset = new TestOffset(100L);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.LATEST, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.latest()).thenReturn(startupOffset);
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId existingTable = TableId.parse("database.schema.table1");
        TableId addedTable = TableId.parse("database.schema.table2");
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, Collections.singleton(existingTable)),
                        1,
                        offsetFactory);
        IncrementalSplit existingSplit = assigner.getNext().get().asIncrementalSplit();
        IncrementalPhaseState checkpoint = assigner.snapshotState(1L);

        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(
                                sourceConfig,
                                new LinkedHashSet<>(Arrays.asList(existingTable, addedTable))),
                        1,
                        offsetFactory,
                        checkpoint);
        restoredAssigner.addSplits(Collections.singletonList(existingSplit));

        IncrementalSplit restoredSplit = restoredAssigner.getNext().get().asIncrementalSplit();
        assertEquals(
                new HashSet<>(Arrays.asList(existingTable, addedTable)),
                new HashSet<>(restoredSplit.getTableIds()));
        assertFalse(restoredAssigner.getNext().isPresent());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldAllocateNonCollidingSplitIdForAddedTableAfterRestore(boolean legacyState) {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset startupOffset = new TestOffset(100L);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.LATEST, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.latest()).thenReturn(startupOffset);
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId table1 = TableId.parse("database.schema.table1");
        TableId table2 = TableId.parse("database.schema.table2");
        TableId table3 = TableId.parse("database.schema.table3");
        IncrementalPhaseState checkpoint =
                legacyState
                        ? new IncrementalPhaseState(
                                startupOffset,
                                stoppingOffset,
                                true,
                                Collections.emptyList(),
                                new LinkedHashSet<>(Arrays.asList(table1, table2)))
                        : new IncrementalPhaseState(
                                startupOffset,
                                stoppingOffset,
                                true,
                                Collections.emptyList(),
                                new LinkedHashSet<>(Arrays.asList(table1, table2)),
                                2);

        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(
                                sourceConfig,
                                new LinkedHashSet<>(Arrays.asList(table1, table2, table3))),
                        2,
                        offsetFactory,
                        checkpoint);

        IncrementalSplit addedSplit = restoredAssigner.getNext().get().asIncrementalSplit();
        assertEquals("incremental-split-2", addedSplit.splitId());
        assertEquals(Collections.singletonList(table3), addedSplit.getTableIds());
        assertEquals(3, restoredAssigner.snapshotState(2L).getNextSplitIndex());
        assertFalse(restoredAssigner.getNext().isPresent());
    }

    @Test
    void shouldUseSnapshotWatermarkForAddedTableWhenAnotherSplitWasReturned() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset initialOffset = new TestOffset(10L);
        Offset returnedOffset = new TestOffset(100L);
        Offset addedSnapshotLow = new TestOffset(140L);
        Offset addedSnapshotHigh = new TestOffset(150L);
        Offset stoppingOffset = mock(Offset.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.SPECIFIC, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId existingTable = TableId.parse("database.schema.table1");
        TableId addedTable = TableId.parse("database.schema.table2");
        SnapshotSplit addedSnapshotSplit =
                new SnapshotSplit(
                        "table2:0",
                        addedTable,
                        null,
                        null,
                        null,
                        addedSnapshotLow,
                        addedSnapshotHigh);
        SplitAssigner.Context<SourceConfig> restoredContext =
                new SplitAssigner.Context<>(
                        sourceConfig,
                        new LinkedHashSet<>(Arrays.asList(existingTable, addedTable)),
                        new HashMap<>(Collections.singletonMap("table2:0", addedSnapshotSplit)),
                        new HashMap<>(
                                Collections.singletonMap(
                                        "table2:0",
                                        new SnapshotSplitWatermark(
                                                "table2:0", addedSnapshotLow, addedSnapshotHigh))));
        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        initialOffset,
                        stoppingOffset,
                        true,
                        Collections.emptyList(),
                        Collections.singleton(existingTable),
                        1);

        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(restoredContext, 2, offsetFactory, checkpoint);
        restoredAssigner.addSplits(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(existingTable),
                                returnedOffset,
                                stoppingOffset,
                                Collections.emptyList())));

        IncrementalSplit first = restoredAssigner.getNext().get().asIncrementalSplit();
        IncrementalSplit second = restoredAssigner.getNext().get().asIncrementalSplit();
        Map<TableId, Offset> startOffsetsByTable = new HashMap<>();
        startOffsetsByTable.put(first.getTableIds().get(0), first.getStartupOffset());
        startOffsetsByTable.put(second.getTableIds().get(0), second.getStartupOffset());

        assertEquals(returnedOffset, startOffsetsByTable.get(existingTable));
        assertEquals(addedSnapshotHigh, startOffsetsByTable.get(addedTable));
        assertFalse(restoredAssigner.getNext().isPresent());
    }

    @Test
    void shouldRegroupQueuedAndAddedTablesAfterConsecutiveRestores() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset stoppingOffset = new TestOffset(Long.MAX_VALUE);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));

        IncrementalSplitAssigner<SourceConfig> phase1Assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, Collections.singleton(tableA)),
                        1,
                        offsetFactory);
        IncrementalSplit phase1Split = phase1Assigner.getNext().get().asIncrementalSplit();
        IncrementalPhaseState checkpoint1 =
                SerializationUtils.roundtrip(phase1Assigner.snapshotState(1L));

        // Checkpoint C2 runs before B transitions into incremental assignment, persisting A in
        // remainingSplits.
        IncrementalSplitAssigner<SourceConfig> restore1Assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, bothTables), 1, offsetFactory, checkpoint1);
        IncrementalSplit returnedA =
                new IncrementalSplit(
                        phase1Split.splitId(),
                        Collections.singletonList(tableA),
                        new TestOffset(80L),
                        stoppingOffset,
                        Collections.emptyList());
        restore1Assigner.addSplits(Collections.singletonList(returnedA));
        IncrementalPhaseState checkpoint2 =
                SerializationUtils.roundtrip(restore1Assigner.snapshotState(2L));
        assertEquals(1, checkpoint2.getRemainingSplits().size());
        assertEquals(Collections.singleton(tableA), checkpoint2.getAssignedTables());

        SnapshotSplit bSplit0 = new SnapshotSplit("table_b:0", tableB, null, null, null);
        SnapshotSplit bSplit1 = new SnapshotSplit("table_b:1", tableB, null, null, null);
        SplitAssigner.Context<SourceConfig> restore2Context =
                createContext(sourceConfig, bothTables);
        restore2Context.getAssignedSnapshotSplit().put(bSplit0.splitId(), bSplit0);
        restore2Context.getAssignedSnapshotSplit().put(bSplit1.splitId(), bSplit1);
        restore2Context
                .getSplitCompletedOffsets()
                .put(
                        bSplit0.splitId(),
                        new SnapshotSplitWatermark(
                                bSplit0.splitId(), new TestOffset(100L), new TestOffset(120L)));
        restore2Context
                .getSplitCompletedOffsets()
                .put(
                        bSplit1.splitId(),
                        new SnapshotSplitWatermark(
                                bSplit1.splitId(), new TestOffset(95L), new TestOffset(108L)));

        IncrementalSplitAssigner<SourceConfig> restore2Assigner =
                new IncrementalSplitAssigner<>(restore2Context, 1, offsetFactory, checkpoint2);
        IncrementalSplit unified = restore2Assigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(unified.getTableIds()));
        assertEquals(new TestOffset(80L), unified.getStartupOffset());
        assertTrue(unified.getTableStartupOffsets().isEmpty());
        assertEquals(
                new HashSet<>(Arrays.asList("table_b:0", "table_b:1")),
                unified.getCompletedSnapshotSplitInfos().stream()
                        .map(CompletedSnapshotSplitInfo::getSplitId)
                        .collect(Collectors.toSet()));
        assertFalse(restore2Assigner.getNext().isPresent());
        assertTrue(restore2Assigner.noMoreSplits());

        // Reverse offset order: A is ahead of B's snapshot high watermark (200 > 108).
        IncrementalPhaseState aheadCheckpoint =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-1",
                                        Collections.singletonList(tableA),
                                        new TestOffset(200L),
                                        stoppingOffset,
                                        Collections.emptyList())),
                        Collections.singleton(tableA),
                        2);
        IncrementalSplitAssigner<SourceConfig> aheadAssigner =
                new IncrementalSplitAssigner<>(restore2Context, 1, offsetFactory, aheadCheckpoint);
        IncrementalSplit aheadUnified = aheadAssigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(aheadUnified.getTableIds()));
        assertEquals(new TestOffset(108L), aheadUnified.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new TestOffset(200L)),
                aheadUnified.getTableStartupOffsets());
        assertFalse(aheadAssigner.getNext().isPresent());
    }

    @Test
    void shouldRegroupOversizedRemainingSplitsWhenScalingDownAndMergingMetadata() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset stoppingOffset = new TestOffset(Long.MAX_VALUE);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);

        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        TableId tableC = TableId.parse("database.schema.table_c");
        TableId tableX = TableId.parse("database.schema.table_x");
        TableId tableY = TableId.parse("database.schema.table_y");

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.INT_TYPE});
        SeaTunnelRowType evolvedRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "extra"},
                        new SeaTunnelDataType<?>[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable schemaA =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "table_a", evolvedRowType);
        CatalogTable staleSchemaA =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "table_a", rowType);
        CatalogTable schemaC =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "table_c", evolvedRowType);
        CatalogTable staleSchemaC =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "table_c", rowType);
        byte[] historyA = new byte[] {1, 2};
        byte[] staleHistoryA = new byte[] {9, 9};
        byte[] historyC = new byte[] {3, 4};
        byte[] staleHistoryC = new byte[] {8, 8};

        // Each split carries its own evolved metadata plus stale metadata for the other table
        // (matching IncrementalSourceReader.snapshotCheckpointDataType, which snapshots all
        // deserializer tables). Owner metadata must win regardless of merge order.
        Map<TableId, byte[]> splitAHistory = new HashMap<>();
        splitAHistory.put(tableA, historyA);
        splitAHistory.put(tableC, staleHistoryC);
        Map<TableId, byte[]> splitCHistory = new HashMap<>();
        splitCHistory.put(tableA, staleHistoryA);
        splitCHistory.put(tableC, historyC);

        IncrementalSplit splitA =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableA),
                        new TestOffset(80L),
                        stoppingOffset,
                        Collections.emptyList(),
                        Arrays.asList(schemaA, staleSchemaC),
                        splitAHistory);
        IncrementalSplit splitC =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(tableC),
                        new TestOffset(200L),
                        stoppingOffset,
                        Collections.emptyList(),
                        Arrays.asList(staleSchemaA, schemaC),
                        splitCHistory);
        SnapshotSplit bSnapshot = new SnapshotSplit("table_b:0", tableB, null, null, null);
        SnapshotSplit cSnapshot = new SnapshotSplit("table_c:0", tableC, null, null, null);
        SnapshotSplitWatermark bWatermark =
                new SnapshotSplitWatermark(
                        bSnapshot.splitId(), new TestOffset(95L), new TestOffset(108L));

        // 1. Scale down from 2 queued splits to incrementalParallelism = 1 while adding table B:
        //    all 3 tables merge into 1 split without overwriting schema/history metadata.
        Set<TableId> abcTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB, tableC));
        SplitAssigner.Context<SourceConfig> scaleDownContext =
                createContext(sourceConfig, abcTables);
        scaleDownContext.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        scaleDownContext.getSplitCompletedOffsets().put(bSnapshot.splitId(), bWatermark);
        IncrementalPhaseState twoQueuedState =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Arrays.asList(splitA, splitC),
                        new LinkedHashSet<>(Arrays.asList(tableA, tableC)),
                        2);
        IncrementalSplitAssigner<SourceConfig> scaleDownAssigner =
                new IncrementalSplitAssigner<>(scaleDownContext, 1, offsetFactory, twoQueuedState);
        IncrementalSplit merged = scaleDownAssigner.getNext().get().asIncrementalSplit();
        assertEquals(abcTables, new HashSet<>(merged.getTableIds()));
        assertEquals(new TestOffset(80L), merged.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableC, new TestOffset(200L)),
                merged.getTableStartupOffsets());
        assertEquals(
                new HashSet<>(Arrays.asList(schemaA.getTablePath(), schemaC.getTablePath())),
                merged.getCheckpointTables().stream()
                        .map(CatalogTable::getTablePath)
                        .collect(Collectors.toSet()));
        merged.getCheckpointTables()
                .forEach(
                        table ->
                                assertEquals(
                                        2,
                                        table.getTableSchema().getColumns().size(),
                                        "owner schema must win over stale copy from another split"));
        assertArrayEquals(historyA, merged.getHistoryTableChanges().get(tableA));
        assertArrayEquals(historyC, merged.getHistoryTableChanges().get(tableC));
        assertFalse(scaleDownAssigner.getNext().isPresent());

        // Returned splits also prefer owner metadata regardless of arrival order.
        IncrementalSplitAssigner<SourceConfig> returnedOrderAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(
                                sourceConfig, new LinkedHashSet<>(Arrays.asList(tableA, tableC))),
                        1,
                        offsetFactory,
                        new IncrementalPhaseState(new TestOffset(10L), stoppingOffset, true));
        returnedOrderAssigner.addSplits(Arrays.asList(splitC, splitA));
        IncrementalSplit returnedMerged =
                returnedOrderAssigner.getNext().get().asIncrementalSplit();
        returnedMerged
                .getCheckpointTables()
                .forEach(table -> assertEquals(2, table.getTableSchema().getColumns().size()));
        assertArrayEquals(historyA, returnedMerged.getHistoryTableChanges().get(tableA));
        assertArrayEquals(historyC, returnedMerged.getHistoryTableChanges().get(tableC));

        // 2. Q = 2, U = 1, incrementalParallelism = 2 -> regroup into at most 2 splits covering all
        // 3 tables.
        IncrementalSplitAssigner<SourceConfig> fullQueueAssigner =
                new IncrementalSplitAssigner<>(scaleDownContext, 2, offsetFactory, twoQueuedState);
        IncrementalSplit s1 = fullQueueAssigner.getNext().get().asIncrementalSplit();
        IncrementalSplit s2 = fullQueueAssigner.getNext().get().asIncrementalSplit();
        assertFalse(fullQueueAssigner.getNext().isPresent());
        Set<TableId> covered = new HashSet<>(s1.getTableIds());
        covered.addAll(s2.getTableIds());
        assertEquals(abcTables, covered);
        assertEquals(3, s1.getTableIds().size() + s2.getTableIds().size());

        // 3. Q = 1, U = 2, incrementalParallelism = 2 -> keep queued split intact and pack {B, C}
        // into the 1 remaining slot.
        SplitAssigner.Context<SourceConfig> oneSlotLeftContext =
                createContext(sourceConfig, abcTables);
        oneSlotLeftContext.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        oneSlotLeftContext.getAssignedSnapshotSplit().put(cSnapshot.splitId(), cSnapshot);
        oneSlotLeftContext.getSplitCompletedOffsets().put(bSnapshot.splitId(), bWatermark);
        oneSlotLeftContext
                .getSplitCompletedOffsets()
                .put(
                        cSnapshot.splitId(),
                        new SnapshotSplitWatermark(
                                cSnapshot.splitId(), new TestOffset(105L), new TestOffset(110L)));
        IncrementalPhaseState oneQueuedState =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(splitA),
                        Collections.singleton(tableA),
                        1);
        IncrementalSplitAssigner<SourceConfig> oneSlotLeftAssigner =
                new IncrementalSplitAssigner<>(
                        oneSlotLeftContext, 2, offsetFactory, oneQueuedState);
        IncrementalSplit keptA = oneSlotLeftAssigner.getNext().get().asIncrementalSplit();
        IncrementalSplit packedBC = oneSlotLeftAssigner.getNext().get().asIncrementalSplit();
        assertFalse(oneSlotLeftAssigner.getNext().isPresent());
        assertEquals(splitA.splitId(), keptA.splitId());
        assertEquals(Collections.singletonList(tableA), keptA.getTableIds());
        assertEquals(
                new HashSet<>(Arrays.asList(tableB, tableC)),
                new HashSet<>(packedBC.getTableIds()));
        assertEquals(new TestOffset(108L), packedBC.getStartupOffset());

        // 4. External reader holds X (in assignedTables but not in remainingSplits), Q = 1 (A), U =
        // 1 (B), I = 2:
        //    only 1 slot remains for enumerator-owned work, so A and B merge without recreating X.
        Set<TableId> xabTables = new LinkedHashSet<>(Arrays.asList(tableX, tableA, tableB));
        SplitAssigner.Context<SourceConfig> externalHeldContext =
                createContext(sourceConfig, xabTables);
        externalHeldContext.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        externalHeldContext.getSplitCompletedOffsets().put(bSnapshot.splitId(), bWatermark);
        IncrementalPhaseState externalHeldState =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(splitA),
                        new LinkedHashSet<>(Arrays.asList(tableX, tableA)),
                        2);
        IncrementalSplitAssigner<SourceConfig> externalHeldAssigner =
                new IncrementalSplitAssigner<>(
                        externalHeldContext, 2, offsetFactory, externalHeldState);
        IncrementalSplit mergedForFreeReader =
                externalHeldAssigner.getNext().get().asIncrementalSplit();
        assertEquals(
                new HashSet<>(Arrays.asList(tableA, tableB)),
                new HashSet<>(mergedForFreeReader.getTableIds()));
        assertFalse(externalHeldAssigner.getNext().isPresent());

        // 5. Two externally held tables X and Y (up to 2 external readers), Q = 1 (A), U = 1 (B),
        //    I = 3: only 1 slot is guaranteed free, so A and B merge into 1 split.
        Set<TableId> xyabTables =
                new LinkedHashSet<>(Arrays.asList(tableX, tableY, tableA, tableB));
        SplitAssigner.Context<SourceConfig> twoExternalHeldContext =
                createContext(sourceConfig, xyabTables);
        twoExternalHeldContext.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        twoExternalHeldContext.getSplitCompletedOffsets().put(bSnapshot.splitId(), bWatermark);
        IncrementalPhaseState twoExternalHeldState =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(splitA),
                        new LinkedHashSet<>(Arrays.asList(tableX, tableY, tableA)),
                        3);
        IncrementalSplitAssigner<SourceConfig> twoExternalHeldAssigner =
                new IncrementalSplitAssigner<>(
                        twoExternalHeldContext, 3, offsetFactory, twoExternalHeldState);
        IncrementalSplit mergedForLastFreeReader =
                twoExternalHeldAssigner.getNext().get().asIncrementalSplit();
        assertEquals(
                new HashSet<>(Arrays.asList(tableA, tableB)),
                new HashSet<>(mergedForLastFreeReader.getTableIds()));
        assertFalse(twoExternalHeldAssigner.getNext().isPresent());
    }

    @Test
    void shouldPreserveReturnedTableProgressAcrossConsecutiveRestoreFromLegacyCheckpoint() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset stoppingOffset = new TestOffset(Long.MAX_VALUE);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(offsetFactory.neverStop()).thenReturn(stoppingOffset);

        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));

        // Legacy checkpoint written before splitAssigned/remainingSplits/assignedTables existed:
        // deserializes with splitAssigned = false.
        IncrementalPhaseState legacyCheckpoint1 =
                SerializationUtils.roundtrip(new IncrementalPhaseState(new TestOffset(80L)));
        assertFalse(legacyCheckpoint1.isSplitAssigned());

        IncrementalSplitAssigner<SourceConfig> restore1 =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, bothTables),
                        1,
                        offsetFactory,
                        legacyCheckpoint1);
        restore1.addSplits(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableA),
                                new TestOffset(80L),
                                stoppingOffset,
                                Collections.emptyList())));
        IncrementalPhaseState checkpoint2 =
                SerializationUtils.roundtrip(restore1.snapshotState(2L));

        SnapshotSplit bSnapshot = new SnapshotSplit("table_b:0", tableB, null, null, null);
        SplitAssigner.Context<SourceConfig> restore2Context =
                createContext(sourceConfig, bothTables);
        restore2Context.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        restore2Context
                .getSplitCompletedOffsets()
                .put(
                        bSnapshot.splitId(),
                        new SnapshotSplitWatermark(
                                bSnapshot.splitId(), new TestOffset(95L), new TestOffset(108L)));
        IncrementalSplitAssigner<SourceConfig> restore2 =
                new IncrementalSplitAssigner<>(restore2Context, 1, offsetFactory, checkpoint2);
        IncrementalSplit unified = restore2.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(unified.getTableIds()));
        assertEquals(new TestOffset(80L), unified.getStartupOffset());
        assertFalse(restore2.getNext().isPresent());
    }

    @Test
    void shouldPreserveLiveStateWhenRegroupSplitCreationFails() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset stoppingOffset = new TestOffset(Long.MAX_VALUE);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        SnapshotSplit bWithoutWatermark = new SnapshotSplit("table_b:0", tableB, null, null, null);
        SplitAssigner.Context<SourceConfig> brokenContext = createContext(sourceConfig, bothTables);
        brokenContext
                .getAssignedSnapshotSplit()
                .put(bWithoutWatermark.splitId(), bWithoutWatermark);
        IncrementalSplit queuedA =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(tableA),
                        new TestOffset(80L),
                        stoppingOffset,
                        Collections.emptyList());
        IncrementalPhaseState checkpoint2 =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(queuedA),
                        Collections.singleton(tableA),
                        2);

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(brokenContext, 1, offsetFactory, checkpoint2);
        assertThrows(RuntimeException.class, assigner::getNext);

        IncrementalPhaseState afterFailure = assigner.snapshotState(3L);
        assertEquals(1, afterFailure.getRemainingSplits().size());
        assertEquals(queuedA.splitId(), afterFailure.getRemainingSplits().get(0).splitId());
        assertEquals(Collections.singleton(tableA), afterFailure.getAssignedTables());
        assertEquals(2, afterFailure.getNextSplitIndex());
    }

    @Test
    void shouldReuseResolvedLatestStopOffsetWhenRegroupingQueuedSplit() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        Offset resolvedStopOffset = new TestOffset(500L);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.LATEST, null, null, null));

        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        SnapshotSplit bSnapshot = new SnapshotSplit("table_b:0", tableB, null, null, null);
        SplitAssigner.Context<SourceConfig> restoredContext =
                createContext(sourceConfig, bothTables);
        restoredContext.getAssignedSnapshotSplit().put(bSnapshot.splitId(), bSnapshot);
        restoredContext
                .getSplitCompletedOffsets()
                .put(
                        bSnapshot.splitId(),
                        new SnapshotSplitWatermark(
                                bSnapshot.splitId(), new TestOffset(95L), new TestOffset(108L)));
        // Simulate a checkpoint where stopOffset is carried by the queued split itself.
        IncrementalSplit queuedA =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(tableA),
                        new TestOffset(80L),
                        resolvedStopOffset,
                        Collections.emptyList());
        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        new TestOffset(10L),
                        null,
                        true,
                        Collections.singletonList(queuedA),
                        Collections.singleton(tableA),
                        2);

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(restoredContext, 1, offsetFactory, checkpoint);
        IncrementalSplit unified = assigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(unified.getTableIds()));
        assertSame(resolvedStopOffset, unified.getStopOffset());
        assertSame(resolvedStopOffset, assigner.snapshotState(3L).getStopOffset());
        verify(offsetFactory, never()).latest();
    }

    @Test
    void shouldKeepEarlierSpecificStartupOffsetAndHandleTimestampOffsetsWhenRegrouping() {
        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Offset stoppingOffset = new TestOffset(Long.MAX_VALUE);

        // 1. startup.mode=specific: newly added table B must start from the configured specific
        //    offset (100) while restored table A keeps its progressed offset (200).
        SourceConfig specificConfig = mock(SourceConfig.class);
        when(specificConfig.isExactlyOnce()).thenReturn(true);
        when(specificConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.SPECIFIC, "bin.001", 100L, null));
        when(specificConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalPhaseState specificCheckpoint =
                new IncrementalPhaseState(
                        new TestOffset(100L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(tableA),
                                        new TestOffset(200L),
                                        stoppingOffset,
                                        Collections.emptyList())),
                        Collections.singleton(tableA),
                        1);
        IncrementalSplitAssigner<SourceConfig> specificAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(specificConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        specificCheckpoint);
        IncrementalSplit specificUnified = specificAssigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(specificUnified.getTableIds()));
        assertEquals(new TestOffset(100L), specificUnified.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new TestOffset(200L)),
                specificUnified.getTableStartupOffsets());
        assertFalse(specificAssigner.getNext().isPresent());

        // 2. startup.mode=timestamp: regrouping equal placeholder timestamp offsets must not invoke
        //    compareTo, and resolved timestamp offsets (such as SQL Server / Oracle) still act as
        //    the startup offset for newly added tables.
        SourceConfig timestampConfig = mock(SourceConfig.class);
        when(timestampConfig.isExactlyOnce()).thenReturn(true);
        when(timestampConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, 1_700_000_000L));
        when(timestampConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        Offset placeholderTs = new NonComparableTimestampOffset(1_700_000_000L);
        IncrementalPhaseState equalTsCheckpoint =
                new IncrementalPhaseState(
                        placeholderTs,
                        stoppingOffset,
                        true,
                        Arrays.asList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(tableA),
                                        new NonComparableTimestampOffset(1_700_000_000L),
                                        stoppingOffset,
                                        Collections.emptyList()),
                                new IncrementalSplit(
                                        "incremental-split-1",
                                        Collections.singletonList(tableB),
                                        new NonComparableTimestampOffset(1_700_000_000L),
                                        stoppingOffset,
                                        Collections.emptyList())),
                        bothTables,
                        2);
        IncrementalSplitAssigner<SourceConfig> equalTsAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(timestampConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        equalTsCheckpoint);
        IncrementalSplit tsMerged = equalTsAssigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(tsMerged.getTableIds()));
        assertEquals(placeholderTs, tsMerged.getStartupOffset());
        assertFalse(equalTsAssigner.getNext().isPresent());

        IncrementalPhaseState resolvedTsCheckpoint =
                new IncrementalPhaseState(
                        new TestOffset(100L),
                        stoppingOffset,
                        true,
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(tableA),
                                        new TestOffset(200L),
                                        stoppingOffset,
                                        Collections.emptyList())),
                        Collections.singleton(tableA),
                        1);
        IncrementalSplitAssigner<SourceConfig> resolvedTsAssigner =
                new IncrementalSplitAssigner<>(
                        createContext(timestampConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        resolvedTsCheckpoint);
        IncrementalSplit resolvedTsMerged = resolvedTsAssigner.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(resolvedTsMerged.getTableIds()));
        assertEquals(new TestOffset(100L), resolvedTsMerged.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new TestOffset(200L)),
                resolvedTsMerged.getTableStartupOffsets());
        assertFalse(resolvedTsAssigner.getNext().isPresent());

        // 3. Single restore adding table B under startup.mode=latest (no queued splits): must not
        //    rewind the shared split back to the job's initial checkpointed startupOffset (100)
        //    when restored table A has already advanced to 200.
        SourceConfig latestConfig = mock(SourceConfig.class);
        when(latestConfig.isExactlyOnce()).thenReturn(true);
        when(latestConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.LATEST, null, null, null));
        when(latestConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalPhaseState latestCheckpoint =
                new IncrementalPhaseState(
                        new TestOffset(100L),
                        stoppingOffset,
                        true,
                        Collections.emptyList(),
                        Collections.singleton(tableA),
                        1);
        IncrementalSplitAssigner<SourceConfig> singleRestoreLatest =
                new IncrementalSplitAssigner<>(
                        createContext(latestConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        latestCheckpoint);
        singleRestoreLatest.addSplits(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableA),
                                new TestOffset(200L),
                                stoppingOffset,
                                Collections.emptyList())));
        IncrementalSplit singleRestoreSplit =
                singleRestoreLatest.getNext().get().asIncrementalSplit();
        assertEquals(bothTables, new HashSet<>(singleRestoreSplit.getTableIds()));
        assertEquals(new TestOffset(200L), singleRestoreSplit.getStartupOffset());
        assertTrue(singleRestoreSplit.getTableStartupOffsets().isEmpty());
        assertFalse(singleRestoreLatest.getNext().isPresent());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void testScaleDownDoesNotReplayCheckpointedBoundaryRecord(boolean exactlyOnce)
            throws Exception {
        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Offset stopOffset = new RecordBoundaryTestOffset(Long.MAX_VALUE);

        // Two readers in incremental.parallelism=2 emit A4@400 and B1@100 through real
        // IncrementalSplitState and serialize their checkpoint splits via DefaultSerializer.
        IncrementalSplitState readerAState =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableA),
                                new RecordBoundaryTestOffset(10L),
                                stopOffset,
                                Collections.emptyList()));
        readerAState.recordEmittedData(tableA, new RecordBoundaryTestOffset(400L), 1000L);

        IncrementalSplitState readerBState =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-1",
                                Collections.singletonList(tableB),
                                new RecordBoundaryTestOffset(10L),
                                stopOffset,
                                Collections.emptyList()));
        readerBState.recordEmittedData(tableB, new RecordBoundaryTestOffset(100L), 1000L);

        DefaultSerializer<IncrementalSplit> splitSerializer = new DefaultSerializer<>();
        IncrementalSplit serializedA =
                splitSerializer.deserialize(
                        splitSerializer.serialize(readerAState.toSourceSplit()));
        IncrementalSplit serializedB =
                splitSerializer.deserialize(
                        splitSerializer.serialize(readerBState.toSourceSplit()));

        DefaultSerializer<IncrementalPhaseState> phaseSerializer = new DefaultSerializer<>();
        IncrementalPhaseState checkpoint =
                phaseSerializer.deserialize(
                        phaseSerializer.serialize(
                                new IncrementalPhaseState(
                                        new RecordBoundaryTestOffset(10L),
                                        stopOffset,
                                        true,
                                        Arrays.asList(serializedA, serializedB),
                                        bothTables,
                                        2)));

        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        // Scale down from 2 readers to 1 reader.
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        checkpoint);
        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        assertEquals(new RecordBoundaryTestOffset(100L), regrouped.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new RecordBoundaryTestOffset(400L)),
                regrouped.getTableStartupOffsets());
        assertEquals(bothTables, regrouped.getEmittedBoundaryTables());
        assertFalse(assigner.getNext().isPresent());

        // Replay physical stream through real IncrementalSourceStreamFetcher.
        List<String> emitted =
                replayThroughFetcher(
                        regrouped,
                        exactlyOnce,
                        new Object[][] {
                            {tableB, 100L, "B1"},
                            {tableA, 200L, "A2"},
                            {tableB, 300L, "B3"},
                            {tableA, 400L, "A4"},
                            {tableA, 500L, "A5"},
                            {tableB, 600L, "B6"}
                        });
        assertEquals(Arrays.asList("B3", "A5", "B6"), emitted);
        assertEquals(0, Collections.frequency(emitted, "A4"));
        assertEquals(1, Collections.frequency(emitted, "A5"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testScaleDownKeepsUnconsumedSpecificBoundaryInclusive(boolean exactlyOnce)
            throws Exception {
        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Offset stopOffset = new RecordBoundaryTestOffset(Long.MAX_VALUE);

        // Table A is queued at specific(400) and has NOT emitted any records yet.
        IncrementalSplit unconsumedA =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableA),
                        new RecordBoundaryTestOffset(400L),
                        stopOffset,
                        Collections.emptyList());

        // Table B has emitted B1@100.
        IncrementalSplitState readerBState =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-1",
                                Collections.singletonList(tableB),
                                new RecordBoundaryTestOffset(10L),
                                stopOffset,
                                Collections.emptyList()));
        readerBState.recordEmittedData(tableB, new RecordBoundaryTestOffset(100L), 1000L);

        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        new RecordBoundaryTestOffset(10L),
                        stopOffset,
                        true,
                        Arrays.asList(unconsumedA, readerBState.toSourceSplit()),
                        bothTables,
                        2);

        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.SPECIFIC, "bin.001", 400L, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, bothTables),
                        1,
                        mock(OffsetFactory.class),
                        checkpoint);
        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        assertEquals(new RecordBoundaryTestOffset(100L), regrouped.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new RecordBoundaryTestOffset(400L)),
                regrouped.getTableStartupOffsets());
        assertEquals(Collections.singleton(tableB), regrouped.getEmittedBoundaryTables());

        List<String> emitted =
                replayThroughFetcher(
                        regrouped,
                        exactlyOnce,
                        new Object[][] {
                            {tableB, 100L, "B100"},
                            {tableB, 101L, "B101"},
                            {tableA, 399L, "A399"},
                            {tableA, 400L, "A400"},
                            {tableA, 401L, "A401"}
                        });
        assertEquals(Arrays.asList("B101", "A400", "A401"), emitted);
    }

    @Test
    void testNewlyAddedTableWithLaterSpecificStartupOffsetKeepsInclusiveBoundary()
            throws Exception {
        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Offset stopOffset = new RecordBoundaryTestOffset(Long.MAX_VALUE);

        IncrementalSplitState readerBState =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableB),
                                new RecordBoundaryTestOffset(10L),
                                stopOffset,
                                Collections.emptyList()));
        readerBState.recordEmittedData(tableB, new RecordBoundaryTestOffset(100L), 1000L);

        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(offsetFactory.specific("bin.001", 400L))
                .thenReturn(new RecordBoundaryTestOffset(400L));

        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.SPECIFIC, "bin.001", 400L, null));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        // Checkpoint only covered table B (emitted at 100); table A is newly added with
        // specific(400).
        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        null,
                        stopOffset,
                        true,
                        Collections.singletonList(readerBState.toSourceSplit()),
                        Collections.singleton(tableB),
                        1);

        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        createContext(sourceConfig, bothTables), 1, offsetFactory, checkpoint);
        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        assertEquals(new RecordBoundaryTestOffset(100L), regrouped.getStartupOffset());
        assertEquals(
                Collections.singletonMap(tableA, new RecordBoundaryTestOffset(400L)),
                regrouped.getTableStartupOffsets());
        assertEquals(Collections.singleton(tableB), regrouped.getEmittedBoundaryTables());

        List<String> emitted =
                replayThroughFetcher(
                        regrouped,
                        true,
                        new Object[][] {
                            {tableB, 100L, "B100"},
                            {tableA, 399L, "A399"},
                            {tableA, 400L, "A400"},
                            {tableB, 450L, "B450"}
                        });
        assertEquals(Arrays.asList("A400", "B450"), emitted);
    }

    @Test
    void testDirectAddSplitsBackKeepsSingleRestoreOffsetSemantics() {
        TableId tableA = TableId.parse("database.schema.table_a");
        TableId tableB = TableId.parse("database.schema.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Offset stopOffset = new RecordBoundaryTestOffset(Long.MAX_VALUE);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(offsetFactory.specific("bin.001", 400L))
                .thenReturn(new RecordBoundaryTestOffset(400L));
        when(offsetFactory.timestamp(0L)).thenReturn(new TimestampPlaceholderTestOffset(0L));

        // Splits returned by readers are combined without regrouping queued splits: a newly added
        // table joins at the restored position instead of rewinding to the configured startup.
        for (StartupConfig startupConfig :
                Arrays.asList(
                        new StartupConfig(StartupMode.SPECIFIC, "bin.001", 400L, null),
                        new StartupConfig(StartupMode.TIMESTAMP, null, null, 0L))) {
            for (long restoredPosition : new long[] {100L, 900L}) {
                SourceConfig sourceConfig = mock(SourceConfig.class);
                when(sourceConfig.isExactlyOnce()).thenReturn(true);
                when(sourceConfig.getStartupConfig()).thenReturn(startupConfig);
                when(sourceConfig.getStopConfig())
                        .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
                IncrementalSplitAssigner<SourceConfig> assigner =
                        new IncrementalSplitAssigner<>(
                                createContext(sourceConfig, bothTables),
                                1,
                                offsetFactory,
                                new IncrementalPhaseState(
                                        null,
                                        stopOffset,
                                        true,
                                        Collections.emptyList(),
                                        Collections.singleton(tableB),
                                        1));
                assigner.addSplits(
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(tableB),
                                        new RecordBoundaryTestOffset(restoredPosition),
                                        stopOffset,
                                        Collections.emptyList())));

                IncrementalSplit split = assigner.getNext().get().asIncrementalSplit();
                assertEquals(bothTables, new HashSet<>(split.getTableIds()));
                assertEquals(
                        new RecordBoundaryTestOffset(restoredPosition), split.getStartupOffset());
                assertTrue(split.getTableStartupOffsets().isEmpty());
                assertTrue(split.getPendingTableStartupTimestamps().isEmpty());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> replayThroughFetcher(
            IncrementalSplit split, boolean exactlyOnce, Object[][] events) throws Exception {
        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isExactlyOnce()).thenReturn(exactlyOnce);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.getStreamOffset(any()))
                .thenAnswer(
                        invocation -> {
                            SourceRecord record = invocation.getArgument(0);
                            return new RecordBoundaryTestOffset(
                                    Long.parseLong((String) record.sourceOffset().get("pos")));
                        });
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.getSplit()).thenReturn(split);
        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);

        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(taskContext, 0, null);
        List<String> emitted = new ArrayList<>();
        try {
            fetcher.submitTask(fetchTask);
            for (Object[] event : events) {
                TableId tableId = (TableId) event[0];
                long pos = (Long) event[1];
                String label = (String) event[2];
                if ((boolean) shouldEmit.invoke(fetcher, createDataRecord(tableId, pos))) {
                    emitted.add(label);
                }
            }
        } finally {
            fetcher.close();
        }
        return emitted;
    }

    private static SourceRecord createDataRecord(TableId tableId, long position) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.postgresql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("schema", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field(DEBEZIUM_CONNECTOR_KEY, Schema.STRING_SCHEMA)
                        .build();
        Struct sourceStruct =
                new Struct(sourceSchema)
                        .put("db", tableId.catalog())
                        .put("schema", tableId.schema())
                        .put("table", tableId.table())
                        .put(DEBEZIUM_CONNECTOR_KEY, "postgresql");
        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(Envelope.FieldName.SOURCE, sourceStruct)
                        .put(Envelope.FieldName.OPERATION, "c");
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.singletonMap("pos", String.valueOf(position)),
                tableId.toString(),
                null,
                null,
                valueSchema,
                value);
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
        public int compareTo(Offset o) {
            if (o instanceof TimestampPlaceholderTestOffset) {
                return 1;
            }
            return Long.compare(this.position, ((RecordBoundaryTestOffset) o).position);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof RecordBoundaryTestOffset
                    && this.position == ((RecordBoundaryTestOffset) o).position;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(position);
        }

        @Override
        public String toString() {
            return "RecordBoundaryTestOffset(" + position + ")";
        }
    }

    private SplitAssigner.Context<SourceConfig> createContext(SourceConfig sourceConfig) {
        return createContext(
                sourceConfig, Collections.singleton(TableId.parse("database.schema.table")));
    }

    private SplitAssigner.Context<SourceConfig> createContext(
            SourceConfig sourceConfig, Set<TableId> capturedTables) {
        return new SplitAssigner.Context<>(
                sourceConfig,
                new LinkedHashSet<>(capturedTables),
                new HashMap<>(),
                new HashMap<>());
    }

    private static class NonComparableTimestampOffset extends Offset {
        private static final long serialVersionUID = 1L;

        NonComparableTimestampOffset(long timestamp) {
            this.offset = Collections.singletonMap("ts_sec", String.valueOf(timestamp));
        }

        @Override
        public int compareTo(Offset o) {
            throw new NullPointerException("timestamp placeholder has no binlog filename");
        }
    }

    private static class TimestampPlaceholderTestOffset extends Offset {
        private static final long serialVersionUID = 1L;
        private final long timestampSec;

        TimestampPlaceholderTestOffset(long timestampSec) {
            this.timestampSec = timestampSec;
            this.offset = Collections.singletonMap("ts_sec", String.valueOf(timestampSec));
        }

        @Override
        public boolean isTimestampOffset() {
            return true;
        }

        @Override
        public int compareTo(Offset o) {
            if (o instanceof TimestampPlaceholderTestOffset) {
                return Long.compare(
                        timestampSec, ((TimestampPlaceholderTestOffset) o).timestampSec);
            }
            return -1;
        }
    }

    private static class TestOffset extends Offset {
        private static final long serialVersionUID = 1L;

        private final long position;

        TestOffset(long position) {
            this.position = position;
            this.offset = Collections.singletonMap("pos", String.valueOf(position));
        }

        @Override
        public int compareTo(Offset o) {
            return Long.compare(position, ((TestOffset) o).position);
        }
    }
}
