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

import org.apache.seatunnel.api.serialization.DefaultSerializer;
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
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);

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
            MySqlSourceFetchTaskContext.TimestampStartupPlan plan1 =
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                            startupConfig, regrouped1);
            Assertions.assertTrue(plan1.isRequiresTimestampSeek());
            Assertions.assertFalse(plan1.isUseGlobalRawTimestampFilter());
            Assertions.assertTrue(plan1.isUsePerTableTimestampFilter());
            Assertions.assertEquals(
                    Collections.singletonMap(tableB, targetTsMs),
                    plan1.getPerTableStartupTimestamps());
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
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";

        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);

        // Physical binlog commit order:
        //   B9(T-60) @  50  -> filtered by B's per-table timestamp filter
        //   B1(T+10) @ 100  -> emitted (B now enters pure binlog phase)
        //   A2(T+20) @ 200  -> filtered by A's concrete boundary (A4@400)
        //   B3(T+30) @ 300  -> emitted
        //   A4(T-5)  @ 400  -> filtered by A's exclusive emitted boundary (A4@400)
        //   A5(T-1)  @ 500  -> EMITTED (second long tx on A committing after checkpoint 2!)
        //   B6(T+50) @ 600  -> emitted
        //   B9_late(T-60) @ 650 -> STILL filtered by B's per-table timestamp filter even after B
        //                          entered pure binlog phase!
        TableId[] eventTables = {tableB, tableB, tableA, tableB, tableA, tableA, tableB, tableB};
        long[] eventPositions = {50L, 100L, 200L, 300L, 400L, 500L, 600L, 650L};
        long[] eventTsSecs = {
            targetTsSec - 60,
            targetTsSec + 10,
            targetTsSec + 20,
            targetTsSec + 30,
            targetTsSec - 5,
            targetTsSec - 1,
            targetTsSec + 50,
            targetTsSec - 60
        };
        String[] eventLabels = {
            "table_b:9",
            "table_b:1",
            "table_a:2",
            "table_b:3",
            "table_a:4",
            "table_a:5",
            "table_b:6",
            "table_b:9_late"
        };

        for (boolean withGtid : new boolean[] {true, false}) {
            for (boolean exactlyOnce : new boolean[] {true, false}) {
                for (boolean queuedB : new boolean[] {true, false}) {
                    StartupConfig startupConfig =
                            new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);
                    SourceConfig sourceConfig = mock(SourceConfig.class);
                    when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
                    when(sourceConfig.getStartupConfig()).thenReturn(startupConfig);
                    when(sourceConfig.getStopConfig())
                            .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

                    // Build A's checkpoint through real IncrementalSplitState.recordEmittedData
                    // with full checkpoint GTID prefix (restartGtidSet=1-154, source.gtid=155),
                    // whereas file-based replay below starts at tx 151 (Debezium short prefix:
                    // tx 151 has restartGtidSet=151, tx 152 has restartGtidSet=151, tx 153 has
                    // restartGtidSet=151-152, ..., tx 155 has restartGtidSet=151-154, etc.).
                    BinlogOffset checkpointA =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    400L,
                                    1L,
                                    0L,
                                    eventTsSecs[4],
                                    withGtid ? uuid + ":1-154" : null,
                                    1);
                    IncrementalSplitState stateA =
                            new IncrementalSplitState(
                                    new IncrementalSplit(
                                            "incremental-split-0",
                                            Collections.singletonList(tableA),
                                            timestampOffset,
                                            BinlogOffset.NO_STOPPING_OFFSET,
                                            Collections.emptyList()),
                                    startupConfig);
                    stateA.recordEmittedData(
                            tableA,
                            checkpointA,
                            withGtid ? uuid + ":155" : null,
                            eventTsSecs[4] * 1000L);
                    IncrementalSplit splitA = stateA.toSourceSplit();
                    Assertions.assertEquals(
                            Collections.singleton(tableA), splitA.getEmittedBoundaryTables());

                    List<IncrementalSplit> queued = new ArrayList<>();
                    queued.add(splitA);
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
                    MySqlSourceFetchTaskContext.TimestampStartupPlan plan =
                            MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                                    startupConfig, regrouped);

                    Assertions.assertEquals(timestampOffset, startOffset);
                    Assertions.assertTrue(plan.isRequiresTimestampSeek());
                    Assertions.assertFalse(plan.isUseGlobalRawTimestampFilter());
                    Assertions.assertTrue(plan.isUsePerTableTimestampFilter());
                    Assertions.assertEquals(
                            Collections.singletonMap(tableB, targetTsMs),
                            plan.getPerTableStartupTimestamps());
                    Assertions.assertEquals(
                            Collections.singleton(tableA), regrouped.getEmittedBoundaryTables());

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
                    List<String> emitted = new ArrayList<>();
                    try {
                        fetcher.submitTask(fetchTask);
                        for (int i = 0; i < eventTables.length; i++) {
                            long eventTsMs = eventTsSecs[i] * 1000L;
                            if (plan.shouldSkipRowEvent(eventTables[i], eventTsMs)) {
                                continue;
                            }
                            int txNo = 151 + i;
                            String replayRestartGtid =
                                    i <= 1 ? uuid + ":151" : uuid + ":151-" + (txNo - 1);
                            BinlogOffset eventOffset =
                                    new BinlogOffset(
                                            "mysql-bin.000020",
                                            eventPositions[i],
                                            1L,
                                            0L,
                                            eventTsSecs[i],
                                            withGtid ? replayRestartGtid : null,
                                            1);
                            if ((boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    eventTables[i],
                                                    eventOffset,
                                                    eventTsMs,
                                                    withGtid ? uuid + ":" + txNo : null))) {
                                emitted.add(eventLabels[i]);
                            }
                        }
                    } finally {
                        fetcher.close();
                    }

                    String context =
                            "withGtid="
                                    + withGtid
                                    + ", exactlyOnce="
                                    + exactlyOnce
                                    + ", queuedB="
                                    + queuedB;
                    Assertions.assertEquals(
                            Arrays.asList("table_b:1", "table_b:3", "table_a:5", "table_b:6"),
                            emitted,
                            context);
                    Assertions.assertEquals(
                            0, Collections.frequency(emitted, "table_a:4"), context);
                    Assertions.assertEquals(
                            1, Collections.frequency(emitted, "table_a:5"), context);
                    Assertions.assertEquals(
                            0, Collections.frequency(emitted, "table_b:9"), context);
                    Assertions.assertEquals(
                            0, Collections.frequency(emitted, "table_b:9_late"), context);
                }
            }
        }
    }

    @Test
    public void testIntermediateCheckpointPreservesPendingTimestampForTableBAfterTableAAdvances()
            throws Exception {
        long targetTsMs = 1_716_076_800_500L;
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);
        IncrementalSplit mixedSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        new BinlogOffset(targetTsMs / 1000L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(
                                tableA,
                                new BinlogOffset("mysql-bin.000020", 400L, 0L, 0L, 0L, null, 1)),
                        Collections.singletonMap(tableA, ""),
                        Collections.singletonMap(tableB, targetTsMs));

        IncrementalSplitState splitState = new IncrementalSplitState(mixedSplit, startupConfig);
        // Only A5 emits before an intermediate checkpoint; shared offset becomes concrete 500.
        BinlogOffset a5Offset =
                new BinlogOffset("mysql-bin.000020", 500L, 1L, 0L, targetTsMs / 1000L - 1, null, 1);
        splitState.recordEmittedData(tableA, a5Offset, targetTsMs - 1_000L);

        DefaultSerializer<IncrementalSplit> serializer = new DefaultSerializer<>();
        IncrementalSplit restored =
                serializer.deserialize(serializer.serialize(splitState.toSourceSplit()));
        Assertions.assertEquals(a5Offset, restored.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, targetTsMs),
                restored.getPendingTableStartupTimestamps());

        MySqlSourceFetchTaskContext.TimestampStartupPlan nextPlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, restored);
        Assertions.assertFalse(nextPlan.isRequiresTimestampSeek());
        Assertions.assertFalse(nextPlan.isUseGlobalRawTimestampFilter());
        Assertions.assertTrue(nextPlan.isUsePerTableTimestampFilter());
        Assertions.assertTrue(nextPlan.shouldSkipRowEvent(tableB, targetTsMs - 60_000L));
        Assertions.assertFalse(nextPlan.shouldSkipRowEvent(tableB, targetTsMs + 500L));
        Assertions.assertFalse(nextPlan.shouldSkipRowEvent(tableA, targetTsMs - 1_000L));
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

    @Test
    @SuppressWarnings("unchecked")
    public void testGtidReplicaSwitchoverAndSameRestartGtidSetReplay() throws Exception {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        Set<TableId> bothTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB));
        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);

        // 1. Replica switchover: A checkpointed on primary mysql-bin.000100 at U:999, B progressed
        //    on replica mysql-bin.000003 at U:2000 (both preserve originating server_id=1).
        //    Regrouping must pick A (U:1-998) as shared start and replay on replica without
        //    dropping U:1000 or U:2001 or replaying U:999 / U:2000.
        BinlogOffset aPrimary =
                new BinlogOffset("mysql-bin.000100", 8000L, 2L, 1L, 1000L, uuid + ":1-998", 1);
        BinlogOffset bReplica =
                new BinlogOffset("mysql-bin.000003", 500L, 2L, 1L, 1000L, uuid + ":1-1999", 1);
        IncrementalSplitState stateA =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableA),
                                BinlogOffset.INITIAL_OFFSET,
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
        stateA.recordEmittedData(tableA, aPrimary, uuid + ":999", 1_000_000L);
        IncrementalSplitState stateB =
                new IncrementalSplitState(
                        new IncrementalSplit(
                                "incremental-split-1",
                                Collections.singletonList(tableB),
                                BinlogOffset.INITIAL_OFFSET,
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
        stateB.recordEmittedData(tableB, bReplica, uuid + ":2000", 1_000_000L);

        for (boolean exactlyOnce : new boolean[] {true, false}) {
            SourceConfig sourceConfig = mock(SourceConfig.class);
            when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
            when(sourceConfig.getStartupConfig())
                    .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
            when(sourceConfig.getStopConfig())
                    .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
            IncrementalSplitAssigner<SourceConfig> assigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig, bothTables, new HashMap<>(), new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    BinlogOffset.INITIAL_OFFSET,
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    Arrays.asList(stateA.toSourceSplit(), stateB.toSourceSplit()),
                                    bothTables,
                                    2));
            IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(aPrimary, regrouped.getStartupOffset());
            Assertions.assertEquals(
                    Collections.singletonMap(tableB, bReplica), regrouped.getTableStartupOffsets());
            Assertions.assertEquals(
                    uuid + ":999", regrouped.getEmittedBoundaryTransactionIds().get(tableA));
            Assertions.assertEquals(
                    uuid + ":2000", regrouped.getEmittedBoundaryTransactionIds().get(tableB));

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
            try {
                fetcher.submitTask(fetchTask);
                // Replica binlog filenames are smaller (mysql-bin.000003) than primary
                // (mysql-bin.000100).
                BinlogOffset repA999Row1 =
                        new BinlogOffset(
                                "mysql-bin.000003", 100L, 2L, 1L, 1000L, uuid + ":1-998", 1);
                BinlogOffset repA999Row2 =
                        new BinlogOffset(
                                "mysql-bin.000003", 100L, 2L, 2L, 1000L, uuid + ":1-998", 1);
                BinlogOffset repA1000 =
                        new BinlogOffset(
                                "mysql-bin.000003", 200L, 1L, 0L, 1000L, uuid + ":1-999", 1);
                BinlogOffset repB2000 =
                        new BinlogOffset(
                                "mysql-bin.000003", 500L, 2L, 1L, 1000L, uuid + ":1-1999", 1);
                BinlogOffset repB2001 =
                        new BinlogOffset(
                                "mysql-bin.000003", 600L, 1L, 0L, 1000L, uuid + ":1-2000", 1);

                Assertions.assertFalse(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableA, repA999Row1, 1000L, uuid + ":999")));
                Assertions.assertTrue(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableA, repA999Row2, 1000L, uuid + ":999")));
                Assertions.assertTrue(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableA, repA1000, 1000L, uuid + ":1000")));
                Assertions.assertFalse(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableB, repB2000, 1000L, uuid + ":2000")));
                Assertions.assertTrue(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableB, repB2001, 1000L, uuid + ":2001")));
            } finally {
                fetcher.close();
            }
        }

        // 2. File-resumed Debezium quirk where tx 152 and tx 153 share restartGtidSet = uuid:152.
        BinlogOffset tx152Offset =
                new BinlogOffset("mysql-bin.000020", 400L, 2L, 1L, 1000L, uuid + ":152", 1);
        BinlogOffset tx153Offset =
                new BinlogOffset("mysql-bin.000020", 500L, 2L, 1L, 1000L, uuid + ":152", 1);
        IncrementalSplit tx152Split =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableA),
                        tx152Offset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, uuid + ":152"),
                        Collections.emptyMap());
        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isExactlyOnce()).thenReturn(true);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.getStreamOffset(any()))
                .thenAnswer(
                        invocation ->
                                MySqlUtils.getBinlogPosition(
                                        (SourceRecord) invocation.getArgument(0)));
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.getSplit()).thenReturn(tx152Split);
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(taskContext, 0, null);
        try {
            fetcher.submitTask(fetchTask);
            Assertions.assertFalse(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    mysqlDataEvent(tableA, tx152Offset, 1000L, uuid + ":152")));
            Assertions.assertTrue(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    mysqlDataEvent(tableA, tx153Offset, 1000L, uuid + ":153")));
        } finally {
            fetcher.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testThreeStepRestartWithRetiredPrimaryUuidPreservesOrderAndSameTxRecords()
            throws Exception {
        String uuidRetired = "11111111-2222-3333-4444-555555555555";
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        String uuidFailover = "22222222-3333-4444-5555-666666666666";
        long targetTsSec = 1716076800L;
        long targetTsMs = targetTsSec * 1000L;
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        TableId tableC = TableId.parse("test.table_c");
        Set<TableId> allTables = new LinkedHashSet<>(Arrays.asList(tableA, tableB, tableC));
        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);

        // 1. Same-transaction regrouping with retired primary UUID V (both splits carry the full
        //    V:1-50,U:1-158 prefix populated from PREVIOUS_GTIDS): A stopped at event 2 while B
        //    advanced to event 6 in tx U:159. Shared start MUST be A (event 2) so A's event 4 is
        //    never skipped before shouldEmit().
        BinlogOffset sameTxAEvent2 =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        2L,
                        1L,
                        targetTsSec + 10,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        BinlogOffset sameTxBEvent6 =
                new BinlogOffset(
                        "mysql-bin.000020",
                        720L,
                        6L,
                        1L,
                        targetTsSec + 10,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        for (boolean bFirst : new boolean[] {true, false}) {
            IncrementalSplit splitA =
                    new IncrementalSplit(
                            "incremental-split-0",
                            Collections.singletonList(tableA),
                            sameTxAEvent2,
                            BinlogOffset.NO_STOPPING_OFFSET,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            Collections.emptyMap(),
                            Collections.emptyMap(),
                            Collections.singletonMap(tableA, uuid + ":159"),
                            Collections.emptyMap());
            IncrementalSplit splitB =
                    new IncrementalSplit(
                            "incremental-split-1",
                            Collections.singletonList(tableB),
                            sameTxBEvent6,
                            BinlogOffset.NO_STOPPING_OFFSET,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            Collections.emptyMap(),
                            Collections.emptyMap(),
                            Collections.singletonMap(tableB, uuid + ":159"),
                            Collections.emptyMap());
            List<IncrementalSplit> ordered =
                    bFirst ? Arrays.asList(splitB, splitA) : Arrays.asList(splitA, splitB);
            SourceConfig sourceConfig = mock(SourceConfig.class);
            when(sourceConfig.isExactlyOnce()).thenReturn(true);
            when(sourceConfig.getStartupConfig())
                    .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs));
            when(sourceConfig.getStopConfig())
                    .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

            IncrementalSplitAssigner<SourceConfig> assigner =
                    new IncrementalSplitAssigner<>(
                            new SplitAssigner.Context<>(
                                    sourceConfig,
                                    new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                    new HashMap<>(),
                                    new HashMap<>()),
                            1,
                            mock(OffsetFactory.class),
                            new IncrementalPhaseState(
                                    new BinlogOffset(targetTsSec),
                                    BinlogOffset.NO_STOPPING_OFFSET,
                                    true,
                                    ordered,
                                    new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                    2));
            IncrementalSplit merged = assigner.getNext().get().asIncrementalSplit();
            Assertions.assertEquals(sameTxAEvent2, merged.getStartupOffset(), "bFirst=" + bFirst);
            Assertions.assertEquals(
                    Collections.singletonMap(tableB, sameTxBEvent6),
                    merged.getTableStartupOffsets(),
                    "bFirst=" + bFirst);
            Assertions.assertFalse(assigner.getNext().isPresent());
        }

        // 2. Failover regrouping with full GTID prefixes (V+U/e4 vs V+U+W:1-10/e2): must pick
        //    V+U/e4 as shared start so W:1..10 are never skipped.
        BinlogOffset failoverA =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        4L,
                        1L,
                        targetTsSec + 10,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        BinlogOffset failoverB =
                new BinlogOffset(
                        "mysql-bin.000021",
                        200L,
                        2L,
                        1L,
                        targetTsSec + 20,
                        uuidRetired + ":1-50," + uuid + ":1-158," + uuidFailover + ":1-10",
                        2);
        SourceConfig failoverConfig = mock(SourceConfig.class);
        when(failoverConfig.isExactlyOnce()).thenReturn(true);
        when(failoverConfig.getStartupConfig())
                .thenReturn(new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs));
        when(failoverConfig.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalSplitAssigner<SourceConfig> failoverAssigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                failoverConfig,
                                new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        mock(OffsetFactory.class),
                        new IncrementalPhaseState(
                                new BinlogOffset(targetTsSec),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                true,
                                Arrays.asList(
                                        new IncrementalSplit(
                                                "incremental-split-0",
                                                Collections.singletonList(tableB),
                                                failoverB,
                                                BinlogOffset.NO_STOPPING_OFFSET,
                                                Collections.emptyList()),
                                        new IncrementalSplit(
                                                "incremental-split-1",
                                                Collections.singletonList(tableA),
                                                failoverA,
                                                BinlogOffset.NO_STOPPING_OFFSET,
                                                Collections.emptyList())),
                                new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                2));
        IncrementalSplit mergedFailover = failoverAssigner.getNext().get().asIncrementalSplit();
        Assertions.assertEquals(failoverA, mergedFailover.getStartupOffset());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, failoverB),
                mergedFailover.getTableStartupOffsets());

        // 3. Three-step restart (parallelism=2 -> add table C -> restore at parallelism=2 and 1)
        //    with full GTID history including retired primary UUID V:1-50.
        BinlogOffset fullA =
                new BinlogOffset(
                        "mysql-bin.000020",
                        400L,
                        1L,
                        0L,
                        targetTsSec + 10,
                        uuidRetired + ":1-50," + uuid + ":1-158",
                        1);
        BinlogOffset fullB =
                new BinlogOffset(
                        "mysql-bin.000020",
                        800L,
                        1L,
                        0L,
                        targetTsSec + 20,
                        uuidRetired + ":1-50," + uuid + ":1-174",
                        1);
        IncrementalSplit splitBCFull =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableB, tableC),
                        fullB,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableC, uuid + ":175"),
                        Collections.emptyMap());
        IncrementalSplit splitAFull =
                new IncrementalSplit(
                        "incremental-split-1",
                        Collections.singletonList(tableA),
                        fullA,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, uuid + ":159"),
                        Collections.emptyMap());

        for (int restoreParallelism : new int[] {2, 1}) {
            for (boolean exactlyOnce : new boolean[] {true, false}) {
                SourceConfig sourceConfig = mock(SourceConfig.class);
                when(sourceConfig.isExactlyOnce()).thenReturn(exactlyOnce);
                when(sourceConfig.getStartupConfig())
                        .thenReturn(
                                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs));
                when(sourceConfig.getStopConfig())
                        .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));

                IncrementalSplitAssigner<SourceConfig> assigner =
                        new IncrementalSplitAssigner<>(
                                new SplitAssigner.Context<>(
                                        sourceConfig, allTables, new HashMap<>(), new HashMap<>()),
                                restoreParallelism,
                                mock(OffsetFactory.class),
                                new IncrementalPhaseState(
                                        new BinlogOffset(targetTsSec),
                                        BinlogOffset.NO_STOPPING_OFFSET,
                                        true,
                                        Collections.emptyList(),
                                        allTables,
                                        2));
                assigner.addSplits(Arrays.asList(splitBCFull, splitAFull));

                List<IncrementalSplit> run3Splits = new ArrayList<>();
                while (true) {
                    java.util.Optional<SourceSplitBase> next = assigner.getNext();
                    if (!next.isPresent()) {
                        break;
                    }
                    run3Splits.add(next.get().asIncrementalSplit());
                }
                Assertions.assertEquals(restoreParallelism, run3Splits.size());

                IncrementalSplit mergedBA =
                        run3Splits.stream()
                                .filter(
                                        s ->
                                                s.getTableIds().contains(tableA)
                                                        && s.getTableIds().contains(tableB))
                                .findFirst()
                                .orElseThrow(AssertionError::new);
                Assertions.assertEquals(fullA, mergedBA.getStartupOffset());
                Assertions.assertEquals(fullB, mergedBA.getTableStartupOffsets().get(tableB));

                FetchTask.Context taskContext = mock(FetchTask.Context.class);
                when(taskContext.isExactlyOnce()).thenReturn(exactlyOnce);
                when(taskContext.isDataChangeRecord(any())).thenReturn(true);
                when(taskContext.getStreamOffset(any()))
                        .thenAnswer(
                                invocation ->
                                        MySqlUtils.getBinlogPosition(
                                                (SourceRecord) invocation.getArgument(0)));
                FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
                when(fetchTask.getSplit()).thenReturn(mergedBA);
                IncrementalSourceStreamFetcher fetcher =
                        new IncrementalSourceStreamFetcher(taskContext, 0, null);
                try {
                    fetcher.submitTask(fetchTask);
                    BinlogOffset ev159 =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    400L,
                                    1L,
                                    0L,
                                    targetTsSec + 10,
                                    uuidRetired + ":1-50," + uuid + ":1-158",
                                    1);
                    BinlogOffset ev162 =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    500L,
                                    1L,
                                    0L,
                                    targetTsSec + 12,
                                    uuidRetired + ":1-50," + uuid + ":1-161",
                                    1);
                    BinlogOffset ev165 =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    600L,
                                    1L,
                                    0L,
                                    targetTsSec + 15,
                                    uuidRetired + ":1-50," + uuid + ":1-164",
                                    1);
                    BinlogOffset ev174 =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    750L,
                                    1L,
                                    0L,
                                    targetTsSec + 19,
                                    uuidRetired + ":1-50," + uuid + ":1-173",
                                    1);
                    BinlogOffset ev176 =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    900L,
                                    1L,
                                    0L,
                                    targetTsSec + 25,
                                    uuidRetired + ":1-50," + uuid + ":1-175",
                                    1);

                    Assertions.assertFalse(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableA,
                                                    ev159,
                                                    targetTsMs + 10_000L,
                                                    uuid + ":159")));
                    Assertions.assertTrue(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableA,
                                                    ev162,
                                                    targetTsMs + 12_000L,
                                                    uuid + ":162")));
                    Assertions.assertFalse(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableB,
                                                    ev165,
                                                    targetTsMs + 15_000L,
                                                    uuid + ":165")));
                    Assertions.assertFalse(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableB,
                                                    ev174,
                                                    targetTsMs + 19_000L,
                                                    uuid + ":174")));
                    Assertions.assertTrue(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableB,
                                                    ev176,
                                                    targetTsMs + 25_000L,
                                                    uuid + ":176")));
                } finally {
                    fetcher.close();
                }
            }
        }
    }

    @Test
    public void
            testConsecutiveTimestampChangeRestoreLowersSavedPlaceholderAndProtectsEarlierTable() {
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        TableId tableC = TableId.parse("test.table_c");
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(offsetFactory.timestamp(org.mockito.ArgumentMatchers.anyLong()))
                .thenAnswer(inv -> new BinlogOffset(((Long) inv.getArgument(0)) / 1000L));

        // Phase 1: start A at T0=90s, A advances to mysql-bin.000009:500.
        StartupConfig cfg90 = new StartupConfig(StartupMode.TIMESTAMP, null, null, 90_000L);
        SourceConfig src0 = mock(SourceConfig.class);
        when(src0.isExactlyOnce()).thenReturn(true);
        when(src0.getStartupConfig()).thenReturn(cfg90);
        when(src0.getStopConfig()).thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalSplitAssigner<SourceConfig> assigner0 =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                src0,
                                new LinkedHashSet<>(Collections.singletonList(tableA)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        offsetFactory);
        IncrementalSplit sp0 = assigner0.getNext().get().asIncrementalSplit();
        IncrementalSplitState st0 = new IncrementalSplitState(sp0, cfg90);
        st0.recordEmittedData(
                tableA, new BinlogOffset("mysql-bin.000009", 500L, 2L, 1L, 91L, null, 1), 91_000L);
        IncrementalSplit ckptA = st0.toSourceSplit();
        IncrementalPhaseState enumState0 = assigner0.snapshotState(1L);
        Assertions.assertEquals(new BinlogOffset(90L), enumState0.getStartupOffset());

        // Phase 2: lower startup.timestamp to T1=20s and add B -> enumerator placeholder must
        // lower to 20s and B advances to mysql-bin.000002:500.
        StartupConfig cfg20 = new StartupConfig(StartupMode.TIMESTAMP, null, null, 20_000L);
        SourceConfig src1 = mock(SourceConfig.class);
        when(src1.isExactlyOnce()).thenReturn(true);
        when(src1.getStartupConfig()).thenReturn(cfg20);
        when(src1.getStopConfig()).thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalSplitAssigner<SourceConfig> assigner1 =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                src1,
                                new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        offsetFactory,
                        queuedState(enumState0, ckptA));
        IncrementalSplit sp1 = assigner1.getNext().get().asIncrementalSplit();
        Assertions.assertEquals(new BinlogOffset(20L), sp1.getStartupOffset());
        IncrementalSplitState st1 = new IncrementalSplitState(sp1, cfg20);
        st1.recordEmittedData(
                tableB, new BinlogOffset("mysql-bin.000002", 500L, 2L, 1L, 21L, null, 1), 21_000L);
        IncrementalSplit ckptAB = st1.toSourceSplit();
        IncrementalPhaseState enumState1 = assigner1.snapshotState(2L);
        Assertions.assertEquals(new BinlogOffset(20L), enumState1.getStartupOffset());

        // Phase 3: raise startup.timestamp back to T0=90s and add C -> shared start must keep
        // 20s placeholder so seekTimestamp stays 20_000L (not 90_000L) while C filters at 90_000L.
        SourceConfig src2 = mock(SourceConfig.class);
        when(src2.isExactlyOnce()).thenReturn(true);
        when(src2.getStartupConfig()).thenReturn(cfg90);
        when(src2.getStopConfig()).thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        IncrementalSplitAssigner<SourceConfig> assigner2 =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                src2,
                                new LinkedHashSet<>(Arrays.asList(tableA, tableB, tableC)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        offsetFactory,
                        queuedState(enumState1, ckptAB));
        IncrementalSplit sp2 = assigner2.getNext().get().asIncrementalSplit();
        MySqlSourceFetchTaskContext.TimestampStartupPlan plan2 =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(cfg90, sp2);

        Assertions.assertEquals(new BinlogOffset(20L), sp2.getStartupOffset());
        Assertions.assertTrue(plan2.isRequiresTimestampSeek());
        Assertions.assertEquals(20_000L, plan2.getSeekTimestamp());
        Assertions.assertEquals(
                Collections.singletonMap(tableC, 90_000L), plan2.getPerTableStartupTimestamps());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLegacyShortGtidCheckpointUpgradeDoesNotEmitPreTimestampHistory()
            throws Exception {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        long targetTsSec = 60L;
        long targetTsMs = targetTsSec * 1000L;
        TableId tableB = TableId.parse("test.table_b");
        TableId tableC = TableId.parse("test.table_c");
        BinlogOffset placeholder = new BinlogOffset(targetTsSec);
        // Legacy pre-upgrade checkpoint: short GTID prefix (51-64) and NO emitted tx provenance.
        BinlogOffset legacyShortB =
                new BinlogOffset("mysql-bin.000020", 800L, 1L, 0L, 65L, uuid + ":51-64", 1);

        IncrementalSplit regrouped =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableB, tableC),
                        placeholder,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableB, legacyShortB),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableC, targetTsMs));

        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);

        for (boolean exactlyOnce : new boolean[] {true, false}) {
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
            try {
                fetcher.submitTask(fetchTask);
                // Full-prefix replay (seeded via PREVIOUS_GTIDS) re-reads tx 51..65.
                for (int tx : new int[] {51, 55, 59, 63}) {
                    BinlogOffset ev =
                            new BinlogOffset(
                                    "mysql-bin.000020",
                                    100L + tx,
                                    1L,
                                    0L,
                                    tx,
                                    uuid + ":1-" + (tx - 1),
                                    1);
                    Assertions.assertFalse(
                            (boolean)
                                    shouldEmit.invoke(
                                            fetcher,
                                            mysqlDataEvent(
                                                    tableB, ev, tx * 1000L, uuid + ":" + tx)),
                            "exactlyOnce="
                                    + exactlyOnce
                                    + " must filter legacy pre-frontier tx "
                                    + tx);
                }
                // Frontier tx 64 (no emitted tx provenance) and post-frontier tx 65 are preserved.
                BinlogOffset ev64 =
                        new BinlogOffset("mysql-bin.000020", 800L, 1L, 0L, 64L, uuid + ":1-63", 1);
                BinlogOffset ev65 =
                        new BinlogOffset("mysql-bin.000020", 900L, 1L, 0L, 65L, uuid + ":1-64", 1);
                Assertions.assertTrue(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableB, ev64, 64_000L, uuid + ":64")));
                Assertions.assertTrue(
                        (boolean)
                                shouldEmit.invoke(
                                        fetcher,
                                        mysqlDataEvent(tableB, ev65, 65_000L, uuid + ":65")));
            } finally {
                fetcher.close();
            }
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSiblingTableAdvanceRetainsEmittedBoundaryAcrossRetiredUuidReplay()
            throws Exception {
        String uuidRetired = "11111111-2222-3333-4444-555555555555";
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        TableId tableC = TableId.parse("test.table_c");
        long targetTsSec = 100L;
        long targetTsMs = targetTsSec * 1000L;
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);

        // Split 1 holds [A, C]. A emits uuid:10, then C advances the split offset to uuid:11.
        IncrementalSplit splitAC =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableC),
                        new BinlogOffset(targetTsSec),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());
        IncrementalSplitState stateAC = new IncrementalSplitState(splitAC, startupConfig);
        BinlogOffset a10 =
                new BinlogOffset("mysql-bin.000007", 200L, 2L, 1L, 101L, uuid + ":1-9", 1);
        BinlogOffset c11 =
                new BinlogOffset("mysql-bin.000007", 400L, 2L, 1L, 102L, uuid + ":1-10", 1);
        stateAC.recordEmittedData(tableA, a10, uuid + ":10", 101_000L);
        stateAC.recordEmittedData(tableC, c11, uuid + ":11", 102_000L);
        IncrementalSplit ckptAC = stateAC.toSourceSplit();
        Assertions.assertEquals(
                uuid + ":11", ckptAC.getEmittedBoundaryTransactionIds().get(tableA));

        // Restore adds table B in timestamp mode -> regrouped split replays from earlier file whose
        // PREVIOUS_GTIDS introduces retired primary UUID uuidRetired:1-5. A's tx uuid:10 MUST still
        // be filtered (not duplicated), while A's row in uuid:11 at event=4 and uuid:12 MUST emit.
        SourceConfig srcCfg = mock(SourceConfig.class);
        when(srcCfg.isExactlyOnce()).thenReturn(true);
        when(srcCfg.getStartupConfig()).thenReturn(startupConfig);
        when(srcCfg.getStopConfig()).thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        Set<TableId> allTables = new LinkedHashSet<>(Arrays.asList(tableA, tableC, tableB));
        IncrementalSplitAssigner<SourceConfig> assigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                srcCfg, allTables, new HashMap<>(), new HashMap<>()),
                        1,
                        mock(OffsetFactory.class),
                        new IncrementalPhaseState(
                                new BinlogOffset(targetTsSec),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                true,
                                Collections.emptyList(),
                                new LinkedHashSet<>(Arrays.asList(tableA, tableC)),
                                1));
        assigner.addSplits(Collections.singletonList(ckptAC));
        IncrementalSplit regrouped = assigner.getNext().get().asIncrementalSplit();
        Assertions.assertEquals(
                uuid + ":11", regrouped.getEmittedBoundaryTransactionIds().get(tableA));

        FetchTask.Context taskContext = mock(FetchTask.Context.class);
        when(taskContext.isExactlyOnce()).thenReturn(true);
        when(taskContext.isDataChangeRecord(any())).thenReturn(true);
        when(taskContext.getStreamOffset(any()))
                .thenAnswer(inv -> MySqlUtils.getBinlogPosition((SourceRecord) inv.getArgument(0)));
        FetchTask<SourceSplitBase> fetchTask = mock(FetchTask.class);
        when(fetchTask.getSplit()).thenReturn(regrouped);
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(taskContext, 0, null);
        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);
        try {
            fetcher.submitTask(fetchTask);
            BinlogOffset replayA10 =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            200L,
                            2L,
                            1L,
                            101L,
                            uuidRetired + ":1-5," + uuid + ":1-9",
                            1);
            BinlogOffset replayA11AfterC =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            400L,
                            4L,
                            1L,
                            102L,
                            uuidRetired + ":1-5," + uuid + ":1-10",
                            1);
            BinlogOffset replayA12 =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            600L,
                            2L,
                            1L,
                            103L,
                            uuidRetired + ":1-5," + uuid + ":1-11",
                            1);
            Assertions.assertFalse(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    mysqlDataEvent(tableA, replayA10, 101_000L, uuid + ":10")));
            Assertions.assertTrue(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    mysqlDataEvent(
                                            tableA, replayA11AfterC, 102_000L, uuid + ":11")));
            Assertions.assertTrue(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    mysqlDataEvent(tableA, replayA12, 103_000L, uuid + ":12")));
        } finally {
            fetcher.close();
        }
    }

    private static SourceRecord mysqlDataEvent(
            TableId tableId, BinlogOffset offset, long eventTsMs, String gtid) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .name("io.debezium.connector.mysql.Source")
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field("connector", Schema.STRING_SCHEMA)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .field("file", Schema.STRING_SCHEMA)
                        .field("pos", Schema.INT64_SCHEMA)
                        .field("row", Schema.INT32_SCHEMA)
                        .field("gtid", Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Struct sourceStruct =
                new Struct(sourceSchema)
                        .put("db", tableId.catalog())
                        .put("table", tableId.table())
                        .put("connector", "mysql")
                        .put("ts_ms", eventTsMs)
                        .put("file", offset.getFilename())
                        .put("pos", offset.getPosition())
                        .put("row", (int) offset.getRestartSkipRows())
                        .put("gtid", gtid);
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

    private static IncrementalPhaseState queuedState(
            IncrementalPhaseState state, IncrementalSplit queuedSplit) {
        return new IncrementalPhaseState(
                state.getStartupOffset(),
                state.getStopOffset(),
                true,
                Collections.singletonList(queuedSplit),
                Collections.emptySet(),
                1);
    }
}
