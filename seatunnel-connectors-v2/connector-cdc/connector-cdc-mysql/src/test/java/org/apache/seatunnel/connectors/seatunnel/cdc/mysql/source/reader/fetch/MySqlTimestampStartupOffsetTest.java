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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch;

import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.IncrementalSourceStreamFetcher;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.binlog.MySqlBinlogFetchTask;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlUtils;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class MySqlTimestampStartupOffsetTest {

    @Test
    public void testTimestampStartupResolvesConfiguredTimestampOnlyForBootstrapOffset() {
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        BinlogOffset restoredOffset = new BinlogOffset("mysql-bin.000021", 4096L);

        Assertions.assertTrue(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, timestampOffset));
        Assertions.assertFalse(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, restoredOffset));
    }

    @Test
    public void testCheckpointRestoreUsesPersistedBinlogOffsetAfterTimestampBootstrap() {
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        IncrementalSplit incrementalSplit =
                new IncrementalSplit(
                        "incremental-split",
                        Collections.singletonList(TableId.parse("test.orders")),
                        timestampOffset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());

        IncrementalSplitState splitState = new IncrementalSplitState(incrementalSplit);
        BinlogOffset checkpointOffset = new BinlogOffset("mysql-bin.000021", 4096L);
        splitState.setStartupOffset(checkpointOffset);

        IncrementalSplit restoredSplit = splitState.toSourceSplit();

        Assertions.assertEquals(checkpointOffset, restoredSplit.getStartupOffset());
        Assertions.assertFalse(
                MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                        StartupMode.TIMESTAMP, restoredSplit.getStartupOffset()));
    }

    @Test
    public void testRegroupingMixedTimestampAndConcreteBinlogOffsets() {
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, 1716076800_000L));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId queuedTable = TableId.parse("test.queued_orders");
        TableId progressedTable = TableId.parse("test.progressed_orders");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(queuedTable, progressedTable));
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        BinlogOffset concreteOffset = new BinlogOffset("mysql-bin.000021", 4096L);

        IncrementalPhaseState checkpoint =
                new IncrementalPhaseState(
                        timestampOffset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        true,
                        Collections.singletonList(
                                new IncrementalSplit(
                                        "incremental-split-0",
                                        Collections.singletonList(queuedTable),
                                        timestampOffset,
                                        BinlogOffset.NO_STOPPING_OFFSET,
                                        Collections.emptyList())),
                        bothTables,
                        2);
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                        1,
                        mock(OffsetFactory.class),
                        checkpoint);
        assigner.addSplits(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-split-1",
                                Collections.singletonList(progressedTable),
                                concreteOffset,
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList())));

        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        Assertions.assertEquals(bothTables, new HashSet<>(regrouped.getTableIds()));
        Assertions.assertEquals(timestampOffset, regrouped.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(progressedTable, concreteOffset),
                regrouped.getTableStartupOffsets());
        Assertions.assertFalse(assigner.getNext().isPresent());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRegroupingConcreteWithEarlierTimestampPreservesPlaceholderStart()
            throws Exception {
        long targetTsSec = 1716076800L;
        long targetTsMs = targetTsSec * 1000L;
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        String gtidPrefix = "036d85a9-64e5-11e6-9b48-42010af0000c:1-";
        BinlogOffset timestampOffset = new BinlogOffset(targetTsSec);
        Method shouldFilterByTimestamp =
                MySqlBinlogFetchTask.class.getDeclaredMethod(
                        "shouldFilterByTimestamp", StartupMode.class, Offset.class);
        shouldFilterByTimestamp.setAccessible(true);

        for (String gtidSet : new String[] {gtidPrefix + "4", null}) {
            BinlogOffset concreteEarlierTs =
                    new BinlogOffset("mysql-bin.000020", 400L, 0L, 0L, targetTsSec - 5, gtidSet, 1);

            // 1. Queued B at placeholder P(T), returned A at concrete C(t < T).
            IncrementalSplitAssigner<SourceConfig> queuedBAssigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    timestampOffset,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    Collections.singletonList(
                                            new IncrementalSplit(
                                                    "incremental-split-0",
                                                    Collections.singletonList(tableB),
                                                    timestampOffset,
                                                    BinlogOffset.NO_STOPPING_OFFSET,
                                                    Collections.emptyList())),
                                    bothTables,
                                    2));
            queuedBAssigner.addSplits(
                    Collections.singletonList(
                            new IncrementalSplit(
                                    "incremental-split-1",
                                    Collections.singletonList(tableA),
                                    concreteEarlierTs,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    Collections.emptyList())));
            IncrementalSplit regrouped1 = queuedBAssigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(bothTables, new HashSet<>(regrouped1.getTableIds()));
            Assertions.assertEquals(timestampOffset, regrouped1.getStartupOffset());
            Assertions.assertEquals(
                    Collections.singletonMap(tableA, concreteEarlierTs),
                    regrouped1.getTableStartupOffsets());
            Assertions.assertTrue(
                    MySqlSourceFetchTaskContext.shouldResolveTimestampStartupOffset(
                            StartupMode.TIMESTAMP, regrouped1.getStartupOffset()));
            Assertions.assertTrue(
                    (boolean)
                            shouldFilterByTimestamp.invoke(
                                    null, StartupMode.TIMESTAMP, regrouped1.getStartupOffset()));
            Assertions.assertTrue(queuedBAssigner.snapshotState(2L).getRemainingSplits().isEmpty());

            // 2. Swapped: queued A at C(t < T), returned B at P(T).
            IncrementalSplitAssigner<SourceConfig> queuedAAssigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    timestampOffset,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    Collections.singletonList(
                                            new IncrementalSplit(
                                                    "incremental-split-0",
                                                    Collections.singletonList(tableA),
                                                    concreteEarlierTs,
                                                    BinlogOffset.NO_STOPPING_OFFSET,
                                                    Collections.emptyList())),
                                    bothTables,
                                    2));
            queuedAAssigner.addSplits(
                    Collections.singletonList(
                            new IncrementalSplit(
                                    "incremental-split-1",
                                    Collections.singletonList(tableB),
                                    timestampOffset,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    Collections.emptyList())));
            IncrementalSplit regrouped2 = queuedAAssigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(bothTables, new HashSet<>(regrouped2.getTableIds()));
            Assertions.assertEquals(timestampOffset, regrouped2.getStartupOffset());
            Assertions.assertEquals(
                    Collections.singletonMap(tableA, concreteEarlierTs),
                    regrouped2.getTableStartupOffsets());
            Assertions.assertTrue(queuedAAssigner.snapshotState(2L).getRemainingSplits().isEmpty());

            // 3. Queued A at C(t < T), newly added B (uncovered): shared split starts at P(T) so B
            //    does not miss events written before A's physical position, while A keeps its
            // fence.
            IncrementalSplitAssigner<SourceConfig> addedBAssigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    timestampOffset,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    Collections.singletonList(
                                            new IncrementalSplit(
                                                    "incremental-split-0",
                                                    Collections.singletonList(tableA),
                                                    concreteEarlierTs,
                                                    BinlogOffset.NO_STOPPING_OFFSET,
                                                    Collections.emptyList())),
                                    Collections.singleton(tableA),
                                    1));
            IncrementalSplit regrouped3 = addedBAssigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(bothTables, new HashSet<>(regrouped3.getTableIds()));
            Assertions.assertEquals(timestampOffset, regrouped3.getStartupOffset());
            Assertions.assertEquals(
                    Collections.singletonMap(tableA, concreteEarlierTs),
                    regrouped3.getTableStartupOffsets());
            Assertions.assertTrue(addedBAssigner.snapshotState(2L).getRemainingSplits().isEmpty());
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRegroupingPhysicalOrderReplayPreservesTableBEventsWhenTableAHasEarlierTs()
            throws Exception {
        long targetTsSec = 1716076800L;
        long targetTsMs = targetTsSec * 1000L;
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        BinlogOffset timestampOffset = new BinlogOffset(targetTsSec);
        String gtidPrefix = "036d85a9-64e5-11e6-9b48-42010af0000c:1-";

        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);
        Method shouldFilterByTimestamp =
                MySqlBinlogFetchTask.class.getDeclaredMethod(
                        "shouldFilterByTimestamp", StartupMode.class, Offset.class);
        shouldFilterByTimestamp.setAccessible(true);

        // Physical binlog commit order: B(T+10), A(T+20), B(T+30), A(T-5), A(T+40), B(T+50).
        // Table A checkpointed at #4 (long transaction with timestamp T-5 < T).
        TableId[] eventTables = {tableB, tableA, tableB, tableA, tableA, tableB};
        long[] eventTsSecs = {
            targetTsSec + 10,
            targetTsSec + 20,
            targetTsSec + 30,
            targetTsSec - 5,
            targetTsSec + 40,
            targetTsSec + 50
        };

        for (boolean withGtid : new boolean[] {true, false}) {
            for (boolean exactlyOnce : new boolean[] {true, false}) {
                for (boolean queuedB : new boolean[] {true, false}) {
                    SourceConfig sourceConfig = mock(SourceConfig.class);
                    when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
                    when(sourceConfig.getStartupConfig())
                            .thenReturn(
                                    new StartupConfig(
                                            StartupMode.TIMESTAMP, null, null, targetTsMs));
                    when(sourceConfig.getStopConfig())
                            .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

                    BinlogOffset checkpointA =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    400L,
                                    0L,
                                    0L,
                                    eventTsSecs[3],
                                    withGtid ? gtidPrefix + "4" : null,
                                    1);
                    List<IncrementalSplit> queued = new ArrayList<>();
                    queued.add(
                            new IncrementalSplit(
                                    "incremental-split-0",
                                    Collections.singletonList(tableA),
                                    checkpointA,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    Collections.emptyList()));
                    Set<TableId> assigned = new HashSet<>(Collections.singleton(tableA));
                    if (queuedB) {
                        queued.add(
                                new IncrementalSplit(
                                        "incremental-split-1",
                                        Collections.singletonList(tableB),
                                        timestampOffset,
                                        BinlogOffset.NO_STOPPING_OFFSET,
                                        Collections.emptyList()));
                        assigned.add(tableB);
                    }
                    IncrementalSplitAssigner<SourceConfig> assigner =
                            new IncrementalSplitAssigner<>(
                                    new SplitAssigner.Context<>(
                                            sourceConfig,
                                            bothTables,
                                            new HashMap<>(),
                                            new HashMap<>()),
                                    1,
                                    mock(OffsetFactory.class),
                                    new IncrementalPhaseState(
                                            timestampOffset,
                                            BinlogOffset.NO_STOPPING_OFFSET,
                                            true,
                                            queued,
                                            assigned,
                                            queued.size()));
                    IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
                    BinlogOffset startOffset = (BinlogOffset) regrouped.getStartupOffset();
                    boolean filterByTimestamp =
                            (boolean)
                                    shouldFilterByTimestamp.invoke(
                                            null, StartupMode.TIMESTAMP, startOffset);

                    Assertions.assertEquals(timestampOffset, startOffset);
                    Assertions.assertTrue(filterByTimestamp);

                    FetchTask.Context taskContext = mock(FetchTask.Context.class);
                    when(taskContext.isExactlyOnce()).thenReturn(exactlyOnce);
                    when(taskContext.isDataChangeRecord(any())).thenReturn(true);
                    when(taskContext.getStreamOffset(any()))
                            .thenAnswer(
                                    invocation ->
                                            MySqlUtils.getBinlogPosition(
                                                    (SourceRecord) invocation.getArgument(0)));
                    FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
                    when(fetchTask.getSplit()).thenReturn(regrouped);
                    IncrementalSourceStreamFetcher fetcher =
                            new IncrementalSourceStreamFetcher(taskContext, 0, null);
                    Set<String> emitted = new TreeSet<>();
                    try {
                        fetcher.submitTask(fetchTask);
                        for (int i = 0; i < eventTables.length; i++) {
                            int seq = i + 1;
                            if (!startOffset.isTimestampOffset()
                                    && seq * 100L <= startOffset.getPosition()) {
                                continue;
                            }
                            if (filterByTimestamp && eventTsSecs[i] * 1000L < targetTsMs) {
                                continue;
                            }
                            BinlogOffset eventOffset =
                                    new BinlogOffset(
                                            "mysql-bin.000020",
                                            seq * 100L,
                                            0L,
                                            0L,
                                            eventTsSecs[i],
                                            withGtid ? gtidPrefix + seq : null,
                                            1);
                            if ((boolean)
                                    shouldEmit.invoke(
                                            fetcher, mysqlDataEvent(eventTables[i], eventOffset))) {
                                emitted.add(eventTables[i].table() + ":" + seq);
                            }
                        }
                    } finally {
                        fetcher.close();
                    }

                    Assertions.assertEquals(
                            new TreeSet<>(
                                    Arrays.asList(
                                            "table_b:1", "table_b:3", "table_a:5", "table_b:6")),
                            emitted,
                            "withGtid="
                                    + withGtid
                                    + ", exactlyOnce="
                                    + exactlyOnce
                                    + ", queuedB="
                                    + queuedB);
                }
            }
        }
    }

    @Test
    public void testRegroupingMixedQueuedSplitsIsOrderIndependentAcrossAllPermutations() {
        long targetTsSec = 1716076800L;
        SourceConfig sourceConfig = mock(SourceConfig.class);
        when(sourceConfig.isExactlyOnce()).thenReturn(true);
        when(sourceConfig.getStartupConfig())
                .thenReturn(
                        new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsSec * 1000L));
        when(sourceConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        TableId tableC = TableId.parse("test.table_c");
        Set<TableId> allTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB, tableC));
        BinlogOffset gtidSubsetNoTs =
                new BinlogOffset(
                        "mysql-bin.000020",
                        100L,
                        0L,
                        0L,
                        0L,
                        "036d85a9-64e5-11e6-9b48-42010af0000c:1-100",
                        1);
        BinlogOffset gtidSupersetEarlierTs =
                new BinlogOffset(
                        "mysql-bin.000020",
                        200L,
                        0L,
                        0L,
                        targetTsSec - 1,
                        "036d85a9-64e5-11e6-9b48-42010af0000c:1-101",
                        1);
        BinlogOffset placeholder = new BinlogOffset(targetTsSec);

        Map<TableId, Offset> offsetsByTable = new LinkedHashMap<>();
        offsetsByTable.put(tableA, gtidSubsetNoTs);
        offsetsByTable.put(tableB, gtidSupersetEarlierTs);
        offsetsByTable.put(tableC, placeholder);

        Map<TableId, Offset> expectedFences = new HashMap<>();
        expectedFences.put(tableA, gtidSubsetNoTs);
        expectedFences.put(tableB, gtidSupersetEarlierTs);

        TableId[][] permutations = {
            {tableA, tableB, tableC},
            {tableA, tableC, tableB},
            {tableB, tableA, tableC},
            {tableB, tableC, tableA},
            {tableC, tableA, tableB},
            {tableC, tableB, tableA}
        };
        for (TableId[] order : permutations) {
            List<IncrementalSplit> queued = new ArrayList<>();
            for (int i = 0; i < order.length; i++) {
                queued.add(
                        new IncrementalSplit(
                                "incremental-split-" + i,
                                Collections.singletonList(order[i]),
                                offsetsByTable.get(order[i]),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
            }
            IncrementalSplitAssigner<SourceConfig> assigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig, allTables, new HashMap<>(), new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    placeholder,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    queued,
                                    allTables,
                                    queued.size()));
            IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(allTables, new HashSet<>(regrouped.getTableIds()));
            Assertions.assertEquals(placeholder, regrouped.getStartupOffset());
            Assertions.assertEquals(expectedFences, regrouped.getTableStartupOffsets());
            Assertions.assertFalse(assigner.getNext().isPresent());
        }
    }

    private static SourceRecord mysqlDataEvent(TableId tableId, BinlogOffset offset) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field("connector", Schema.STRING_SCHEMA)
                        .build();
        Struct sourceStruct =
                new Struct(sourceSchema)
                        .put("db", tableId.catalog())
                        .put("table", tableId.table())
                        .put("connector", "mysql");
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
                offset.getOffset(),
                tableId.toString(),
                null,
                null,
                valueSchema,
                value);
    }
}
