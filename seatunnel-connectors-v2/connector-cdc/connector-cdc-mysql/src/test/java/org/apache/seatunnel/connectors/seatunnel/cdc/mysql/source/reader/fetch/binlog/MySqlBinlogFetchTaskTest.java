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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.binlog;

import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.JdbcDataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.relational.JdbcSourceEventDispatcher;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.IncrementalSourceStreamFetcher;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.reader.fetch.MySqlSourceFetchTaskContext;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlConnectionUtils;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.utils.MySqlUtils;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.PreviousGtidSetEventData;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import io.debezium.connector.mysql.GtidSet;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSource;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.data.Envelope;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaChangeEvent;
import io.debezium.util.Clock;

import java.io.Serializable;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MySqlBinlogFetchTaskTest {

    @Test
    public void testTimestampFilterIsSkippedForRestoredBinlogOffset() {
        BinlogOffset timestampOffset = new BinlogOffset(1716076800L);
        BinlogOffset restoredOffset = new BinlogOffset("mysql-bin.000021", 4096L);

        Assertions.assertTrue(
                MySqlBinlogFetchTask.shouldFilterByTimestamp(
                        StartupMode.TIMESTAMP, timestampOffset));
        Assertions.assertFalse(
                MySqlBinlogFetchTask.shouldFilterByTimestamp(
                        StartupMode.TIMESTAMP, restoredOffset));
    }

    @Test
    public void testTimestampStartupPlanDistinguishesPureMixedIntermediateAndPrunedSplits() {
        long targetTsMs = 1_716_076_800_500L;
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        BinlogOffset placeholder = new BinlogOffset(targetTsMs / 1000L);
        BinlogOffset concreteA = new BinlogOffset("mysql-bin.000020", 400L, 0L, 0L, 0L, null, 1);

        // 1. Pure timestamp split keeps global raw filter.
        IncrementalSplit pureSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        placeholder,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());
        MySqlSourceFetchTaskContext.TimestampStartupPlan purePlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, pureSplit);
        Assertions.assertTrue(purePlan.isRequiresTimestampSeek());
        Assertions.assertTrue(purePlan.isUseGlobalRawTimestampFilter());
        Assertions.assertFalse(purePlan.isUsePerTableTimestampFilter());
        Assertions.assertTrue(
                MySqlBinlogFetchTask.shouldFilterByTimestamp(startupConfig, pureSplit));

        // 2. Mixed regrouped split disables global raw filter and filters only B (with ms
        // precision).
        IncrementalSplit mixedSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        placeholder,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, concreteA),
                        Collections.singletonMap(tableA, ""),
                        Collections.singletonMap(tableB, targetTsMs));
        MySqlSourceFetchTaskContext.TimestampStartupPlan mixedPlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, mixedSplit);
        Assertions.assertTrue(mixedPlan.isRequiresTimestampSeek());
        Assertions.assertFalse(mixedPlan.isUseGlobalRawTimestampFilter());
        Assertions.assertTrue(mixedPlan.isUsePerTableTimestampFilter());
        Assertions.assertFalse(
                MySqlBinlogFetchTask.shouldFilterByTimestamp(startupConfig, mixedSplit));
        Assertions.assertFalse(mixedPlan.shouldSkipRowEvent(tableA, targetTsMs - 5_000L));
        Assertions.assertTrue(mixedPlan.shouldSkipRowEvent(tableB, 1_716_076_800_000L));
        Assertions.assertFalse(mixedPlan.shouldSkipRowEvent(tableB, 1_716_076_801_000L));
        Assertions.assertFalse(mixedPlan.shouldSkipRowEvent(tableB, 0L));

        // 3. Re-checkpointed concrete split where B still has a pending startup timestamp.
        IncrementalSplit intermediateSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        new BinlogOffset("mysql-bin.000020", 500L, 0L, 0L, 0L, null, 1),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, ""),
                        Collections.singletonMap(tableB, targetTsMs));
        MySqlSourceFetchTaskContext.TimestampStartupPlan intermediatePlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                        startupConfig, intermediateSplit);
        Assertions.assertFalse(intermediatePlan.isRequiresTimestampSeek());
        Assertions.assertFalse(intermediatePlan.isUseGlobalRawTimestampFilter());
        Assertions.assertTrue(intermediatePlan.isUsePerTableTimestampFilter());
        Assertions.assertTrue(intermediatePlan.shouldSkipRowEvent(tableB, targetTsMs - 1_000L));
        Assertions.assertFalse(intermediatePlan.shouldSkipRowEvent(tableA, targetTsMs - 1_000L));

        // 4. Pruned split leaving only concrete A resolves directly to A's offset without filters.
        IncrementalSplit prunedToA =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableA),
                        placeholder,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, concreteA),
                        Collections.singletonMap(tableA, ""),
                        Collections.emptyMap());
        MySqlSourceFetchTaskContext.TimestampStartupPlan prunedPlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, prunedToA);
        Assertions.assertFalse(prunedPlan.isRequiresTimestampSeek());
        Assertions.assertEquals(concreteA, prunedPlan.getOverrideInitialOffset());
        Assertions.assertFalse(prunedPlan.isUseGlobalRawTimestampFilter());
        Assertions.assertFalse(prunedPlan.isUsePerTableTimestampFilter());

        // 5. Epoch-0 startup.timestamp on mixed split must still seek from 0 and NOT override
        //    the initial offset to A's concrete offset (which would skip B's history).
        StartupConfig epochZeroConfig = new StartupConfig(StartupMode.TIMESTAMP, null, null, 0L);
        IncrementalSplit epochZeroMixed =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        new BinlogOffset(0L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, concreteA),
                        Collections.singletonMap(tableA, ""),
                        Collections.emptyMap());
        MySqlSourceFetchTaskContext.TimestampStartupPlan epochZeroPlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                        epochZeroConfig, epochZeroMixed);
        Assertions.assertTrue(epochZeroPlan.isRequiresTimestampSeek());
        Assertions.assertEquals(0L, epochZeroPlan.getSeekTimestamp());
        Assertions.assertNull(epochZeroPlan.getOverrideInitialOffset());
        Assertions.assertTrue(epochZeroPlan.isUsePerTableTimestampFilter());
        Assertions.assertEquals(
                Collections.singletonMap(tableB, 0L), epochZeroPlan.getPerTableStartupTimestamps());

        // 6. Raising startup.timestamp on restore clamps seekTimestamp to the saved placeholder
        //    second so binlog seek does not jump past earlier files.
        long raisedTsMs = targetTsMs + 120_000L;
        StartupConfig raisedConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, raisedTsMs);
        MySqlSourceFetchTaskContext.TimestampStartupPlan raisedPlan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(raisedConfig, mixedSplit);
        Assertions.assertTrue(raisedPlan.isRequiresTimestampSeek());
        Assertions.assertEquals(placeholder.getTimestamp() * 1000L, raisedPlan.getSeekTimestamp());
    }

    @Test
    public void testPerTablePlanFiltersPostParseSchemaChangeEventsWithCaseInsensitivityAndGtid() {
        long targetTsMs = 1_716_076_800_000L;
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        StartupConfig startupConfig =
                new StartupConfig(StartupMode.TIMESTAMP, null, null, targetTsMs);
        TableId tableA = TableId.parse("test.table_a");
        TableId tableB = TableId.parse("test.table_b");
        BinlogOffset concreteA =
                new BinlogOffset("mysql-bin.000020", 400L, 1L, 0L, 0L, uuid + ":1-153", 1);
        IncrementalSplit mixedSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        new BinlogOffset(targetTsMs / 1000L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, concreteA),
                        Collections.singletonMap(tableA, uuid + ":154"),
                        Collections.singletonMap(tableB, targetTsMs));
        MySqlSourceFetchTaskContext.TimestampStartupPlan plan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                        startupConfig, mixedSplit, true);

        EventHeaderV4 beforeT = new EventHeaderV4();
        beforeT.setTimestamp(targetTsMs - 60_000L);
        EventHeaderV4 afterT = new EventHeaderV4();
        afterT.setTimestamp(targetTsMs + 10_000L);

        BinlogOffset beforeA =
                new BinlogOffset("mysql-bin.000020", 200L, 0L, 0L, 0L, uuid + ":152", 1);
        BinlogOffset afterA =
                new BinlogOffset("mysql-bin.000020", 500L, 0L, 0L, 0L, uuid + ":152-154", 1);

        // Case-insensitive table ID lookup on lower_case_table_names != 0 applies to both row and
        // schema-change events.
        TableId upperTableB = TableId.parse("TEST.TABLE_B");
        TableId upperTableA = TableId.parse("TEST.TABLE_A");
        Assertions.assertTrue(plan.shouldSkipRowEvent(upperTableB, targetTsMs - 1_000L));
        Assertions.assertFalse(plan.shouldSkipRowEvent(upperTableB, targetTsMs + 1_000L));

        SchemaChangeEvent alterB =
                schemaChangeAlter(
                        upperTableB, "ALTER TABLE TABLE_B ADD COLUMN c2 INT", uuid + ":152");
        SchemaChangeEvent alterA =
                schemaChangeAlter(
                        upperTableA, "ALTER TABLE TABLE_A ADD COLUMN c2 INT", uuid + ":153");
        SchemaChangeEvent alterAAfter =
                schemaChangeAlter(
                        upperTableA, "ALTER TABLE TABLE_A ADD COLUMN c3 INT", uuid + ":155");
        SchemaChangeEvent alterAMissingGtid =
                schemaChangeAlter(upperTableA, "ALTER TABLE TABLE_A ADD COLUMN c4 INT", null);
        SchemaChangeEvent dbOnlyEvent =
                SchemaChangeEvent.ofDatabase(
                        new MySqlPartition("srv"),
                        mockOffsetContext(null),
                        "test",
                        "CREATE DATABASE test",
                        false);
        SchemaChangeEvent renameBToA =
                SchemaChangeEvent.ofRename(
                        new MySqlPartition("srv"),
                        mockOffsetContext(uuid + ":155"),
                        "test",
                        null,
                        "RENAME TABLE TABLE_B TO TABLE_A",
                        Table.editor().tableId(upperTableA).create(),
                        upperTableB);

        Assertions.assertTrue(
                plan.shouldSkipSchemaChangeEvent(alterB, beforeT, beforeA, uuid + ":152"));
        Assertions.assertFalse(
                plan.shouldSkipSchemaChangeEvent(alterB, afterT, beforeA, uuid + ":152"));
        Assertions.assertTrue(
                plan.shouldSkipSchemaChangeEvent(alterA, afterT, beforeA, uuid + ":153"));
        Assertions.assertFalse(
                plan.shouldSkipSchemaChangeEvent(alterAAfter, beforeT, afterA, uuid + ":155"));
        // Ambiguous GTID order (missing tx id) must preserve DDL conservatively.
        Assertions.assertFalse(
                plan.shouldSkipSchemaChangeEvent(alterAMissingGtid, beforeT, beforeA, null));
        Assertions.assertFalse(
                plan.shouldSkipSchemaChangeEvent(dbOnlyEvent, beforeT, beforeA, uuid + ":152"));
        // Conflicting multi-table RENAME (A already past C, B still before T) must NOT be skipped.
        Assertions.assertFalse(
                plan.shouldSkipSchemaChangeEvent(renameBToA, beforeT, afterA, uuid + ":155"));
    }

    @Test
    public void testHasReachedStopOffsetHandlesFileSeekBoundariesAndReplicaSwitchover() {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        BinlogOffset stopOffset =
                new BinlogOffset("mysql-bin.000020", 800L, 0L, 0L, 0L, uuid + ":1-155", 1);
        BinlogOffset gtidHeaderBeforeWriteRows =
                new BinlogOffset("mysql-bin.000020", 700L, 0L, 0L, 0L, uuid + ":152-154", 1);
        BinlogOffset atStopPosDdl =
                new BinlogOffset("mysql-bin.000020", 800L, 0L, 0L, 0L, uuid + ":152-155", 1);

        // File-based timestamp seek uses physical (file, pos) only (ignoring event/row) so neither
        // GTID header before WRITE_ROWS stops early nor independent DDL at stop pos hangs forever.
        Assertions.assertFalse(
                MySqlBinlogFetchTask.hasReachedStopOffset(
                        gtidHeaderBeforeWriteRows, stopOffset, true));
        Assertions.assertTrue(
                MySqlBinlogFetchTask.hasReachedStopOffset(atStopPosDdl, stopOffset, true));
        BinlogOffset stopWithEventRow =
                new BinlogOffset("mysql-bin.000020", 800L, 2L, 1L, 0L, uuid + ":1-155", 1);
        Assertions.assertTrue(
                MySqlBinlogFetchTask.hasReachedStopOffset(atStopPosDdl, stopWithEventRow, true));
        Assertions.assertFalse(
                MySqlBinlogFetchTask.hasReachedStopOffset(
                        atStopPosDdl, BinlogOffset.NO_STOPPING_OFFSET, true));

        // Normal bounded read on a GTID replica (smaller filename, larger GTID set) must still
        // stop via GTID comparison when fileBasedTimestampSeek=false.
        BinlogOffset replicaStop =
                new BinlogOffset("mysql-bin.000100", 8000L, 0L, 0L, 0L, uuid + ":1-155", 1);
        BinlogOffset replicaAtStop =
                new BinlogOffset("mysql-bin.000003", 200L, 0L, 0L, 0L, uuid + ":1-155", 1);
        BinlogOffset replicaBeforeStop =
                new BinlogOffset("mysql-bin.000003", 100L, 0L, 0L, 0L, uuid + ":1-154", 1);
        Assertions.assertFalse(
                MySqlBinlogFetchTask.hasReachedStopOffset(replicaBeforeStop, replicaStop, false));
        Assertions.assertTrue(
                MySqlBinlogFetchTask.hasReachedStopOffset(replicaAtStop, replicaStop, false));

        // specific(file, pos) + stop.latest (fileBasedTimestampSeek=false) must NOT stop early
        // when the first GTID header U:155-155 arrives before any rows are emitted.
        BinlogOffset gtidHeader155 =
                new BinlogOffset("mysql-bin.000007", 84L, 1L, 0L, 0L, uuid + ":155-155", 1);
        BinlogOffset stop155 =
                new BinlogOffset("mysql-bin.000007", 404L, 0L, 0L, 0L, uuid + ":1-155", null);
        Assertions.assertFalse(
                MySqlBinlogFetchTask.hasReachedStopOffset(gtidHeader155, stop155, false));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPreviousGtidsEventInitializesFullGtidSetBeforeFirstTransaction()
            throws Exception {
        String uuidRetired = "11111111-2222-3333-4444-555555555555";
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        MySqlConnectorConfig config = createConnectorConfig();
        MySqlPartition partition = new MySqlPartition(config.getLogicalName());
        MySqlDatabaseSchema dbSchema =
                MySqlConnectionUtils.createMySqlDatabaseSchema(config, false);
        for (SchemaChangeEvent event :
                dbSchema.parseStreamingDdl(
                        partition,
                        "CREATE TABLE a (id INT PRIMARY KEY)",
                        "db1",
                        MySqlOffsetContext.initial(config),
                        Instant.now())) {
            dbSchema.applySchemaChange(event);
        }

        // 1. Standard file-based start (e.g. specific(file, 4) or PerTableTimestampFilter):
        //    PREVIOUS_GTIDS seeds V:1-50,U:1-125 before tx 126 so tx 126 carries restartGtidSet =
        //    V:1-50,U:1-125 (full prefix, NOT truncated U:126-126) and subsequent rotation does
        //    not overwrite the non-empty GTID set.
        MySqlOffsetContext offsetContext =
                new MySqlOffsetContext.Loader(config)
                        .load(new BinlogOffset("mysql-bin.000007", 4L).getOffset());
        MySqlConnection conn = mock(MySqlConnection.class);
        when(conn.isGtidModeEnabled()).thenReturn(true);
        when(conn.knownGtidSet()).thenReturn(uuidRetired + ":1-50," + uuid + ":1-200");
        when(conn.purgedGtidSet()).thenReturn(new GtidSet(uuidRetired + ":1-50"));
        BinaryLogClient client = mock(BinaryLogClient.class);
        List<BinaryLogClient.EventListener> listeners = new ArrayList<>();
        doAnswer(
                        inv -> {
                            listeners.add(inv.getArgument(0));
                            return null;
                        })
                .when(client)
                .registerEventListener(any());
        MySqlTaskContext taskContext = mock(MySqlTaskContext.class);
        when(taskContext.getBinaryLogClient()).thenReturn(client);
        when(taskContext.getSchema()).thenReturn(dbSchema);
        ErrorHandler errorHandler = mock(ErrorHandler.class);
        doAnswer(
                        inv -> {
                            throw new RuntimeException((Throwable) inv.getArgument(0));
                        })
                .when(errorHandler)
                .setProducerThrowable(any());
        JdbcSourceEventDispatcher<MySqlPartition> dispatcher =
                mock(JdbcSourceEventDispatcher.class);
        List<BinlogOffset> emittedOffsets = new ArrayList<>();
        doAnswer(
                        inv -> {
                            emittedOffsets.add(
                                    MySqlUtils.getBinlogPosition(offsetContext.getOffset()));
                            return true;
                        })
                .when(dispatcher)
                .dispatchDataChangeEvent(any(), any(), any());

        MySqlStreamingChangeEventSource streamingSource =
                new MySqlStreamingChangeEventSource(
                        config,
                        conn,
                        dispatcher,
                        errorHandler,
                        Clock.SYSTEM,
                        taskContext,
                        mock(MySqlStreamingChangeEventSourceMetrics.class));
        streamingSource.execute(() -> false, partition, offsetContext);
        BinaryLogClient.EventListener listener = listeners.get(0);

        long tsBeforeT = 1_700_000_000_000L;
        RotateEventData rotateData = new RotateEventData();
        rotateData.setBinlogFilename("mysql-bin.000007");
        rotateData.setBinlogPosition(4L);
        listener.onEvent(binlogEvent(EventType.ROTATE, 0L, 0L, 40L, rotateData));
        listener.onEvent(
                binlogEvent(
                        EventType.PREVIOUS_GTIDS,
                        tsBeforeT,
                        120L,
                        80L,
                        new PreviousGtidSetEventData(uuidRetired + ":1-50," + uuid + ":1-125")));
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-125"),
                new GtidSet(offsetContext.gtidSet()));

        GtidEventData gtid126 = new GtidEventData();
        gtid126.setGtid(uuid + ":126");
        listener.onEvent(binlogEvent(EventType.GTID, tsBeforeT + 1000L, 200L, 65L, gtid126));
        QueryEventData begin = new QueryEventData();
        begin.setDatabase("db1");
        begin.setSql("BEGIN");
        listener.onEvent(binlogEvent(EventType.QUERY, tsBeforeT + 1000L, 265L, 60L, begin));
        TableMapEventData tableMap = new TableMapEventData();
        tableMap.setTableId(1L);
        tableMap.setDatabase("db1");
        tableMap.setTable("a");
        listener.onEvent(binlogEvent(EventType.TABLE_MAP, tsBeforeT + 1000L, 325L, 60L, tableMap));
        WriteRowsEventData writeRow = new WriteRowsEventData();
        writeRow.setTableId(1L);
        writeRow.setRows(Collections.singletonList(new Serializable[] {1}));
        listener.onEvent(
                binlogEvent(EventType.EXT_WRITE_ROWS, tsBeforeT + 1000L, 385L, 60L, writeRow));
        listener.onEvent(
                binlogEvent(EventType.XID, tsBeforeT + 1000L, 445L, 31L, new XidEventData()));

        Assertions.assertEquals(1, emittedOffsets.size());
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-125"),
                new GtidSet(emittedOffsets.get(0).getGtidSet()));
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-126"),
                new GtidSet(offsetContext.gtidSet()));

        // A later PREVIOUS_GTIDS after rotation must NOT overwrite the already non-empty gtidSet.
        listener.onEvent(
                binlogEvent(
                        EventType.PREVIOUS_GTIDS,
                        tsBeforeT + 2000L,
                        120L,
                        80L,
                        new PreviousGtidSetEventData(uuid + ":1-1")));
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-126"),
                new GtidSet(offsetContext.gtidSet()));

        // 2. Pure TimestampFilterMySqlStreamingChangeEventSource: even when PREVIOUS_GTIDS and
        //    tx 126 have timestamps < targetTimestamp, GTID history must still advance cleanly so
        //    tx 127 (>= targetTimestamp) emits with the complete GTID set V:1-50,U:1-126.
        MySqlOffsetContext tsOffsetContext =
                new MySqlOffsetContext.Loader(config)
                        .load(new BinlogOffset("mysql-bin.000007", 4L).getOffset());
        List<BinaryLogClient.EventListener> tsListeners = new ArrayList<>();
        BinaryLogClient tsClient = mock(BinaryLogClient.class);
        doAnswer(
                        inv -> {
                            tsListeners.add(inv.getArgument(0));
                            return null;
                        })
                .when(tsClient)
                .registerEventListener(any());
        MySqlTaskContext tsTaskContext = mock(MySqlTaskContext.class);
        when(tsTaskContext.getBinaryLogClient()).thenReturn(tsClient);
        when(tsTaskContext.getSchema()).thenReturn(dbSchema);
        JdbcSourceEventDispatcher<MySqlPartition> tsDispatcher =
                mock(JdbcSourceEventDispatcher.class);
        List<BinlogOffset> tsEmittedOffsets = new ArrayList<>();
        doAnswer(
                        inv -> {
                            tsEmittedOffsets.add(
                                    MySqlUtils.getBinlogPosition(tsOffsetContext.getOffset()));
                            return true;
                        })
                .when(tsDispatcher)
                .dispatchDataChangeEvent(any(), any(), any());

        long targetTs = tsBeforeT + 5_000L;
        MySqlBinlogFetchTask fetchTask =
                new MySqlBinlogFetchTask(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(TableId.parse("db1.a")),
                                new BinlogOffset(targetTs / 1000L),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
        MySqlBinlogFetchTask.TimestampFilterMySqlStreamingChangeEventSource tsSource =
                fetchTask
                .new TimestampFilterMySqlStreamingChangeEventSource(
                        config,
                        conn,
                        tsDispatcher,
                        errorHandler,
                        Clock.SYSTEM,
                        tsTaskContext,
                        mock(MySqlStreamingChangeEventSourceMetrics.class),
                        targetTs);
        tsSource.execute(() -> false, partition, tsOffsetContext);
        BinaryLogClient.EventListener tsListener = tsListeners.get(0);

        tsListener.onEvent(binlogEvent(EventType.ROTATE, 0L, 0L, 40L, rotateData));
        tsListener.onEvent(
                binlogEvent(
                        EventType.PREVIOUS_GTIDS,
                        tsBeforeT,
                        120L,
                        80L,
                        new PreviousGtidSetEventData(uuidRetired + ":1-50," + uuid + ":1-125")));
        tsListener.onEvent(binlogEvent(EventType.GTID, tsBeforeT + 1000L, 200L, 65L, gtid126));
        tsListener.onEvent(binlogEvent(EventType.QUERY, tsBeforeT + 1000L, 265L, 60L, begin));
        tsListener.onEvent(
                binlogEvent(EventType.TABLE_MAP, tsBeforeT + 1000L, 325L, 60L, tableMap));
        tsListener.onEvent(
                binlogEvent(EventType.EXT_WRITE_ROWS, tsBeforeT + 1000L, 385L, 60L, writeRow));
        tsListener.onEvent(
                binlogEvent(EventType.XID, tsBeforeT + 1000L, 445L, 31L, new XidEventData()));
        Assertions.assertTrue(tsEmittedOffsets.isEmpty(), "pre-T row must be skipped");
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-126"),
                new GtidSet(tsOffsetContext.gtidSet()));

        GtidEventData gtid127 = new GtidEventData();
        gtid127.setGtid(uuid + ":127");
        tsListener.onEvent(binlogEvent(EventType.GTID, targetTs + 1000L, 476L, 65L, gtid127));
        tsListener.onEvent(binlogEvent(EventType.QUERY, targetTs + 1000L, 541L, 60L, begin));
        tsListener.onEvent(binlogEvent(EventType.TABLE_MAP, targetTs + 1000L, 601L, 60L, tableMap));
        tsListener.onEvent(
                binlogEvent(EventType.EXT_WRITE_ROWS, targetTs + 1000L, 661L, 60L, writeRow));
        tsListener.onEvent(
                binlogEvent(EventType.XID, targetTs + 1000L, 721L, 31L, new XidEventData()));

        Assertions.assertEquals(1, tsEmittedOffsets.size());
        Assertions.assertEquals(
                new GtidSet(uuidRetired + ":1-50," + uuid + ":1-126"),
                new GtidSet(tsEmittedOffsets.get(0).getGtidSet()));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testSkippedSchemaChangeStillUpdatesInternalRowDecoder() throws Exception {
        MySqlConnectorConfig config = createConnectorConfig();
        MySqlPartition partition = new MySqlPartition(config.getLogicalName());
        MySqlDatabaseSchema dbSchema =
                MySqlConnectionUtils.createMySqlDatabaseSchema(config, false);
        MySqlOffsetContext offsetContext = MySqlOffsetContext.initial(config);
        offsetContext.setBinlogStartPoint("mysql-bin.000003", 120L);
        TableId tableA = TableId.parse("db1.a");
        TableId tableB = TableId.parse("db1.b");

        long targetTsMs = 130_000L;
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
                                tableA, new BinlogOffset("mysql-bin.000003", 100L)));
        MySqlSourceFetchTaskContext.TimestampStartupPlan plan =
                MySqlSourceFetchTaskContext.buildTimestampStartupPlan(startupConfig, mixedSplit);

        MySqlConnection conn = mock(MySqlConnection.class);
        when(conn.isGtidModeEnabled()).thenReturn(false);
        BinaryLogClient client = mock(BinaryLogClient.class);
        List<BinaryLogClient.EventListener> listeners = new ArrayList<>();
        doAnswer(
                        inv -> {
                            listeners.add(inv.getArgument(0));
                            return null;
                        })
                .when(client)
                .registerEventListener(any());
        MySqlTaskContext taskContext = mock(MySqlTaskContext.class);
        when(taskContext.getBinaryLogClient()).thenReturn(client);
        when(taskContext.getSchema()).thenReturn(dbSchema);
        ErrorHandler errorHandler = mock(ErrorHandler.class);
        doAnswer(
                        inv -> {
                            throw new RuntimeException((Throwable) inv.getArgument(0));
                        })
                .when(errorHandler)
                .setProducerThrowable(any());
        EventDispatcher<MySqlPartition, TableId> dispatcher = mock(EventDispatcher.class);

        // Apply initial CREATE TABLE b (id INT PRIMARY KEY) so schemaFor(b) starts with [id].
        for (SchemaChangeEvent createEvent :
                dbSchema.parseStreamingDdl(
                        partition,
                        "CREATE TABLE b (id INT PRIMARY KEY)",
                        "db1",
                        offsetContext,
                        Instant.ofEpochMilli(100_000L))) {
            dbSchema.applySchemaChange(createEvent);
        }

        MySqlStreamingChangeEventSource streamingSource =
                new MySqlStreamingChangeEventSource(
                        config,
                        conn,
                        dispatcher,
                        errorHandler,
                        Clock.SYSTEM,
                        taskContext,
                        mock(MySqlStreamingChangeEventSourceMetrics.class)) {
                    @Override
                    protected boolean shouldSkipSchemaChangeEvent(
                            SchemaChangeEvent schemaChangeEvent,
                            EventHeader eventHeader,
                            MySqlOffsetContext ctx) {
                        return plan.shouldSkipSchemaChangeEvent(
                                schemaChangeEvent,
                                eventHeader,
                                MySqlBinlogFetchTask.MySqlBinlogSplitReadTask.getBinlogPosition(
                                        ctx.getOffset()),
                                null);
                    }
                };
        streamingSource.execute(() -> false, partition, offsetContext);

        // Replay pre-T ALTER TABLE b ADD COLUMN c INT FIRST (should be suppressed downstream, but
        // MUST update Debezium's TableSchema decoder so subsequent rows decode [777, 1] as
        // {c=777, id=1} instead of corrupting id=777).
        QueryEventData alterB = new QueryEventData();
        alterB.setDatabase("db1");
        alterB.setSql("ALTER TABLE b ADD COLUMN c INT FIRST");
        listeners.get(0).onEvent(binlogEvent(EventType.QUERY, 129_000L, 120L, 80L, alterB));

        verify(dispatcher, never()).dispatchSchemaChangeEvent(any(), any(), any());
        Struct decoded =
                (Struct) dbSchema.schemaFor(tableB).valueFromColumnData(new Object[] {777, 1});
        Assertions.assertEquals(777, decoded.get("c"));
        Assertions.assertEquals(1, decoded.get("id"));

        // Post-T ALTER TABLE b MUST still be dispatched downstream.
        QueryEventData postTAlter = new QueryEventData();
        postTAlter.setDatabase("db1");
        postTAlter.setSql("ALTER TABLE b ADD COLUMN d INT");
        listeners.get(0).onEvent(binlogEvent(EventType.QUERY, 131_000L, 200L, 80L, postTAlter));
        verify(dispatcher, times(1)).dispatchSchemaChangeEvent(any(), any(), any());
    }

    @Test
    public void testResolvePhysicalTimestampSeekOffsetClampsToEarliestConcreteBoundaryFile() {
        List<String> availableFiles =
                Arrays.asList(
                        "mysql-bin.000001",
                        "mysql-bin.000002",
                        "mysql-bin.000003",
                        "mysql-bin.000009");
        BinlogOffset seekAt9 = new BinlogOffset("mysql-bin.000009", 0L);
        BinlogOffset concreteA = new BinlogOffset("mysql-bin.000009", 500L, 2L, 1L, 0L, null, 1);
        BinlogOffset concreteB = new BinlogOffset("mysql-bin.000002", 500L, 2L, 1L, 0L, null, 1);

        // Must clamp back to mysql-bin.000002:0 so table B does not miss events in files 2..8.
        BinlogOffset clamped =
                MySqlSourceFetchTaskContext.resolvePhysicalTimestampSeekOffset(
                        seekAt9, Arrays.asList(concreteA, concreteB), availableFiles);
        Assertions.assertEquals(new BinlogOffset("mysql-bin.000002", 0L), clamped);

        // Unavailable filename from another replica/purged primary must be ignored safely.
        BinlogOffset foreignReplicaBoundary =
                new BinlogOffset("other-bin.000001", 500L, 2L, 1L, 0L, null, 2);
        BinlogOffset unchanged =
                MySqlSourceFetchTaskContext.resolvePhysicalTimestampSeekOffset(
                        seekAt9, Collections.singletonList(foreignReplicaBoundary), availableFiles);
        Assertions.assertEquals(seekAt9, unchanged);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testStraddlingTransactionAcrossStartupTimestampKeepsConsistentEventNumbers()
            throws Exception {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        long targetTs = 1_700_000_005_000L;
        TableId tableA = TableId.parse("db1.a");
        TableId tableB = TableId.parse("db1.b");
        MySqlConnectorConfig config = createConnectorConfig();
        MySqlPartition partition = new MySqlPartition(config.getLogicalName());
        MySqlDatabaseSchema dbSchema =
                MySqlConnectionUtils.createMySqlDatabaseSchema(config, false);
        for (SchemaChangeEvent event :
                dbSchema.parseStreamingDdl(
                        partition,
                        "CREATE TABLE a (id INT PRIMARY KEY)",
                        "db1",
                        MySqlOffsetContext.initial(config),
                        Instant.now())) {
            dbSchema.applySchemaChange(event);
        }

        // Phase 1: Pure TimestampFilterMySqlStreamingChangeEventSource reads tx U:126 whose BEGIN
        // and first write happen at T-1s while its second write happens at T+1s.
        MySqlOffsetContext offsetContext =
                new MySqlOffsetContext.Loader(config)
                        .load(new BinlogOffset("mysql-bin.000007", 4L).getOffset());
        MySqlConnection conn = mock(MySqlConnection.class);
        when(conn.isGtidModeEnabled()).thenReturn(true);
        when(conn.knownGtidSet()).thenReturn(uuid + ":1-200");
        when(conn.purgedGtidSet()).thenReturn(new GtidSet(""));
        BinaryLogClient client = mock(BinaryLogClient.class);
        List<BinaryLogClient.EventListener> listeners = new ArrayList<>();
        doAnswer(
                        inv -> {
                            listeners.add(inv.getArgument(0));
                            return null;
                        })
                .when(client)
                .registerEventListener(any());
        MySqlTaskContext taskContext = mock(MySqlTaskContext.class);
        when(taskContext.getBinaryLogClient()).thenReturn(client);
        when(taskContext.getSchema()).thenReturn(dbSchema);
        ErrorHandler errorHandler = mock(ErrorHandler.class);
        doAnswer(
                        inv -> {
                            throw new RuntimeException((Throwable) inv.getArgument(0));
                        })
                .when(errorHandler)
                .setProducerThrowable(any());
        JdbcSourceEventDispatcher<MySqlPartition> dispatcher =
                mock(JdbcSourceEventDispatcher.class);
        List<BinlogOffset> emitted = new ArrayList<>();
        doAnswer(
                        inv -> {
                            emitted.add(MySqlUtils.getBinlogPosition(offsetContext.getOffset()));
                            return true;
                        })
                .when(dispatcher)
                .dispatchDataChangeEvent(any(), any(), any());

        IncrementalSplit initialSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(tableA),
                        new BinlogOffset(targetTs / 1000L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());
        MySqlBinlogFetchTask fetchTask = new MySqlBinlogFetchTask(initialSplit);
        MySqlBinlogFetchTask.TimestampFilterMySqlStreamingChangeEventSource tsSource =
                fetchTask
                .new TimestampFilterMySqlStreamingChangeEventSource(
                        config,
                        conn,
                        dispatcher,
                        errorHandler,
                        Clock.SYSTEM,
                        taskContext,
                        mock(MySqlStreamingChangeEventSourceMetrics.class),
                        targetTs);
        tsSource.execute(() -> false, partition, offsetContext);
        BinaryLogClient.EventListener listener = listeners.get(0);

        RotateEventData rotateData = new RotateEventData();
        rotateData.setBinlogFilename("mysql-bin.000007");
        rotateData.setBinlogPosition(4L);
        listener.onEvent(binlogEvent(EventType.ROTATE, 0L, 0L, 40L, rotateData));
        listener.onEvent(
                binlogEvent(
                        EventType.PREVIOUS_GTIDS,
                        targetTs - 3000L,
                        140L,
                        60L,
                        new PreviousGtidSetEventData(uuid + ":1-125")));
        // Heartbeats are held back on metadata and pre-timestamp events until the first
        // non-metadata event at or after startup.timestamp.
        verify(dispatcher, never()).dispatchHeartbeatEvent(any(), any());
        GtidEventData gtid126 = new GtidEventData();
        gtid126.setGtid(uuid + ":126");
        listener.onEvent(binlogEvent(EventType.GTID, targetTs + 1000L, 200L, 60L, gtid126));
        verify(dispatcher, never()).dispatchHeartbeatEvent(any(), any());
        QueryEventData begin = new QueryEventData();
        begin.setDatabase("db1");
        begin.setSql("BEGIN");
        listener.onEvent(binlogEvent(EventType.QUERY, targetTs - 1000L, 260L, 60L, begin));
        TableMapEventData tableMap = new TableMapEventData();
        tableMap.setTableId(1L);
        tableMap.setDatabase("db1");
        tableMap.setTable("a");
        WriteRowsEventData row1 = new WriteRowsEventData();
        row1.setTableId(1L);
        row1.setRows(Collections.singletonList(new Serializable[] {1260}));
        WriteRowsEventData row2 = new WriteRowsEventData();
        row2.setTableId(1L);
        row2.setRows(Collections.singletonList(new Serializable[] {1261}));
        listener.onEvent(binlogEvent(EventType.TABLE_MAP, targetTs - 1000L, 320L, 60L, tableMap));
        listener.onEvent(binlogEvent(EventType.EXT_WRITE_ROWS, targetTs - 1000L, 380L, 60L, row1));
        verify(dispatcher, never()).dispatchHeartbeatEvent(any(), any());
        listener.onEvent(binlogEvent(EventType.TABLE_MAP, targetTs + 1000L, 440L, 60L, tableMap));
        verify(dispatcher, times(1)).dispatchHeartbeatEvent(any(), any());
        listener.onEvent(binlogEvent(EventType.EXT_WRITE_ROWS, targetTs + 1000L, 500L, 60L, row2));
        listener.onEvent(
                binlogEvent(EventType.XID, targetTs + 1000L, 560L, 60L, new XidEventData()));

        // Only row2 is emitted, and its saved offset MUST carry BEGIN position 260 and event=4
        // (matching normal MySqlStreamingChangeEventSource, NOT event=0).
        Assertions.assertEquals(1, emitted.size());
        BinlogOffset checkpointOffset = emitted.get(0);
        Assertions.assertEquals(260L, checkpointOffset.getPosition());
        Assertions.assertEquals(4L, checkpointOffset.getRestartSkipEvents());
        Assertions.assertEquals(1L, checkpointOffset.getRestartSkipRows());
        Assertions.assertEquals(
                new GtidSet(uuid + ":1-125"), new GtidSet(checkpointOffset.getGtidSet()));

        // Phase 2 (mixed restore adding table B): replaying tx U:126 with BEGIN active produces
        // row1@event=2 and row2@event=4. Both MUST be filtered by A's emitted boundary (event=4,
        // row=1), while a later row3@event=6 in the same tx is emitted.
        IncrementalSplit mixedSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        Arrays.asList(tableA, tableB),
                        new BinlogOffset(targetTs / 1000L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        Collections.singletonMap(tableA, checkpointOffset),
                        Collections.singletonMap(tableA, uuid + ":126"),
                        Collections.singletonMap(tableB, targetTs));
        FetchTask.Context fetcherCtx = mock(FetchTask.Context.class);
        when(fetcherCtx.isExactlyOnce()).thenReturn(true);
        when(fetcherCtx.isDataChangeRecord(any())).thenReturn(true);
        when(fetcherCtx.getStreamOffset(any()))
                .thenAnswer(inv -> MySqlUtils.getBinlogPosition((SourceRecord) inv.getArgument(0)));
        FetchTask<SourceSplitBase> mockTask = mock(FetchTask.class);
        when(mockTask.getSplit()).thenReturn(mixedSplit);
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(fetcherCtx, 0, null);
        Method shouldEmit =
                IncrementalSourceStreamFetcher.class.getDeclaredMethod(
                        "shouldEmit", SourceRecord.class);
        shouldEmit.setAccessible(true);
        try {
            fetcher.submitTask(mockTask);
            BinlogOffset replayRow1 =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            260L,
                            2L,
                            1L,
                            targetTs / 1000L - 1,
                            uuid + ":1-125",
                            1);
            BinlogOffset replayRow2 =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            260L,
                            4L,
                            1L,
                            targetTs / 1000L + 1,
                            uuid + ":1-125",
                            1);
            BinlogOffset replayRow3 =
                    new BinlogOffset(
                            "mysql-bin.000007",
                            260L,
                            6L,
                            1L,
                            targetTs / 1000L + 1,
                            uuid + ":1-125",
                            1);
            Assertions.assertFalse(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    dataChangeRecord(
                                            tableA, replayRow1, targetTs - 1000L, uuid + ":126")));
            Assertions.assertFalse(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    dataChangeRecord(
                                            tableA, replayRow2, targetTs + 1000L, uuid + ":126")));
            Assertions.assertTrue(
                    (boolean)
                            shouldEmit.invoke(
                                    fetcher,
                                    dataChangeRecord(
                                            tableA, replayRow3, targetTs + 1000L, uuid + ":126")));
        } finally {
            fetcher.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLoadStartingOffsetStateRejectsPurgedConcreteTableBinlogWhenAddingTable()
            throws Exception {
        TableId tableA = TableId.parse("db1.a");
        TableId tableB = TableId.parse("db1.b");
        StartupConfig startupConfig = new StartupConfig(StartupMode.TIMESTAMP, null, null, 20_000L);
        SourceConfig assignerCfg = mock(SourceConfig.class);
        when(assignerCfg.getStartupConfig()).thenReturn(startupConfig);
        when(assignerCfg.getStopConfig())
                .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
        when(assignerCfg.isExactlyOnce()).thenReturn(true);
        OffsetFactory offsetFactory = mock(OffsetFactory.class);
        when(offsetFactory.timestamp(20_000L)).thenReturn(new BinlogOffset(20L));
        when(offsetFactory.neverStop()).thenReturn(BinlogOffset.NO_STOPPING_OFFSET);

        IncrementalSplitAssigner<SourceConfig> initAssigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                assignerCfg,
                                new LinkedHashSet<>(Collections.singletonList(tableA)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        offsetFactory);
        IncrementalSplitState state =
                new IncrementalSplitState(initAssigner.getNext().get().asIncrementalSplit());
        state.recordEmittedData(
                tableA,
                new BinlogOffset("mysql-bin.000007", 500L, 2L, 1L, 25L, null, 1),
                "",
                25_000L);
        IncrementalSplitAssigner<SourceConfig> restoredAssigner =
                new IncrementalSplitAssigner<>(
                        new SplitAssigner.Context<>(
                                assignerCfg,
                                new LinkedHashSet<>(Arrays.asList(tableA, tableB)),
                                new HashMap<>(),
                                new HashMap<>()),
                        1,
                        offsetFactory,
                        new IncrementalPhaseState(
                                initAssigner.snapshotState(1L).getStartupOffset(),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                true,
                                Collections.singletonList(state.toSourceSplit()),
                                Collections.emptySet(),
                                1));
        IncrementalSplit mixedSplit = restoredAssigner.getNext().get().asIncrementalSplit();

        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        MySqlSourceConfig srcConfig = factory.create(0);
        MySqlConnectorConfig dbzConfig = srcConfig.getDbzConnectorConfig();
        JdbcDataSourceDialect dialect = mock(JdbcDataSourceDialect.class);
        MySqlConnection conn = mock(MySqlConnection.class);
        BinaryLogClient client = mock(BinaryLogClient.class);
        when(dialect.openJdbcConnection(srcConfig)).thenReturn(conn);

        Method loadStartingOffsetState =
                MySqlSourceFetchTaskContext.class.getDeclaredMethod(
                        "loadStartingOffsetState",
                        MySqlOffsetContext.Loader.class,
                        SourceSplitBase.class);
        loadStartingOffsetState.setAccessible(true);
        Field planField =
                MySqlSourceFetchTaskContext.class.getDeclaredField("timestampStartupPlan");
        planField.setAccessible(true);

        try (MockedStatic<MySqlConnectionUtils> utils =
                Mockito.mockStatic(MySqlConnectionUtils.class)) {
            utils.when(() -> MySqlConnectionUtils.createMySqlConnection(any())).thenReturn(conn);
            utils.when(() -> MySqlConnectionUtils.createBinaryClient(any())).thenReturn(client);
            utils.when(
                            () ->
                                    MySqlConnectionUtils.findBinlogOffsetBytimestamp(
                                            conn, client, 20_000L))
                    .thenReturn(new BinlogOffset("mysql-bin.000009", 0L));

            // 1. When mysql-bin.000007 is purged (only .000009 remains), restore MUST fail fast
            //    instead of silently opening .000009:0 and losing A's changes in .000007..000008.
            when(conn.availableBinlogFiles())
                    .thenReturn(Collections.singletonList("mysql-bin.000009"));
            MySqlSourceFetchTaskContext purgedCtx =
                    new MySqlSourceFetchTaskContext(srcConfig, dialect);
            planField.set(
                    purgedCtx,
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                            startupConfig, mixedSplit));
            InvocationTargetException ex =
                    Assertions.assertThrows(
                            InvocationTargetException.class,
                            () ->
                                    loadStartingOffsetState.invoke(
                                            purgedCtx,
                                            new MySqlOffsetContext.Loader(dbzConfig),
                                            mixedSplit));
            Assertions.assertInstanceOf(IllegalStateException.class, ex.getCause());
            Assertions.assertTrue(ex.getCause().getMessage().contains("db1.a"));

            // 2. When .000007 is still available, restore succeeds and clamps seek to .000007:0.
            when(conn.availableBinlogFiles())
                    .thenReturn(
                            Arrays.asList(
                                    "mysql-bin.000007", "mysql-bin.000008", "mysql-bin.000009"));
            MySqlSourceFetchTaskContext intactCtx =
                    new MySqlSourceFetchTaskContext(srcConfig, dialect);
            planField.set(
                    intactCtx,
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                            startupConfig, mixedSplit));
            MySqlOffsetContext opened =
                    (MySqlOffsetContext)
                            loadStartingOffsetState.invoke(
                                    intactCtx,
                                    new MySqlOffsetContext.Loader(dbzConfig),
                                    mixedSplit);
            Assertions.assertEquals(
                    "mysql-bin.000007",
                    opened.getOffset().get(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY));
        }
    }

    @Test
    public void testLoadStartingOffsetStateDoesNotRepeatAvailabilityQueriesForSharedOffsets()
            throws Exception {
        List<TableId> manyTables = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            manyTables.add(TableId.parse("db1.t_" + i));
        }
        BinlogOffset sharedOffset = new BinlogOffset("mysql-bin.000007", 500L);
        IncrementalSplit initialSplit =
                new IncrementalSplit(
                        "incremental-split-0",
                        manyTables,
                        sharedOffset,
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList());

        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        MySqlSourceConfig srcConfig = factory.create(0);
        MySqlConnectorConfig dbzConfig = srcConfig.getDbzConnectorConfig();
        JdbcDataSourceDialect dialect = mock(JdbcDataSourceDialect.class);
        MySqlConnection conn = mock(MySqlConnection.class);
        BinaryLogClient client = mock(BinaryLogClient.class);
        when(dialect.openJdbcConnection(srcConfig)).thenReturn(conn);
        when(conn.availableBinlogFiles())
                .thenReturn(Arrays.asList("mysql-bin.000007", "mysql-bin.000008"));

        Method loadStartingOffsetState =
                MySqlSourceFetchTaskContext.class.getDeclaredMethod(
                        "loadStartingOffsetState",
                        MySqlOffsetContext.Loader.class,
                        SourceSplitBase.class);
        loadStartingOffsetState.setAccessible(true);
        Field planField =
                MySqlSourceFetchTaskContext.class.getDeclaredField("timestampStartupPlan");
        planField.setAccessible(true);

        try (MockedStatic<MySqlConnectionUtils> utils =
                Mockito.mockStatic(MySqlConnectionUtils.class)) {
            utils.when(() -> MySqlConnectionUtils.createMySqlConnection(any())).thenReturn(conn);
            utils.when(() -> MySqlConnectionUtils.createBinaryClient(any())).thenReturn(client);

            // 1. Regular INITIAL restore across 50 tables sharing one concrete startup offset:
            //    availableBinlogFiles() MUST be queried only once (not 1 + 50 times).
            MySqlSourceFetchTaskContext initialCtx =
                    new MySqlSourceFetchTaskContext(srcConfig, dialect);
            planField.set(
                    initialCtx,
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(
                            new StartupConfig(StartupMode.INITIAL, null, null, null),
                            initialSplit));
            loadStartingOffsetState.invoke(
                    initialCtx, new MySqlOffsetContext.Loader(dbzConfig), initialSplit);
            verify(conn, times(1)).availableBinlogFiles();

            // 2. Mixed TIMESTAMP seek across 50 existing tables sharing one concrete boundary plus
            //    1 newly added table: 1 query for resolvePhysicalTimestampSeekOffset + 1 for the
            //    resolved seek offset + 1 deduplicated check for the shared concrete boundary.
            TableId addedTable = TableId.parse("db1.t_new");
            List<TableId> mixedTables = new ArrayList<>(manyTables);
            mixedTables.add(addedTable);
            Map<TableId, org.apache.seatunnel.connectors.cdc.base.source.offset.Offset>
                    sharedConcreteMap = new HashMap<>();
            for (TableId t : manyTables) {
                sharedConcreteMap.put(t, sharedOffset);
            }
            StartupConfig tsConfig = new StartupConfig(StartupMode.TIMESTAMP, null, null, 20_000L);
            IncrementalSplit mixedSplit =
                    new IncrementalSplit(
                            "incremental-split-0",
                            mixedTables,
                            new BinlogOffset(20L),
                            BinlogOffset.NO_STOPPING_OFFSET,
                            Collections.emptyList(),
                            Collections.emptyList(),
                            Collections.emptyMap(),
                            sharedConcreteMap,
                            Collections.emptyMap(),
                            Collections.singletonMap(addedTable, 20_000L));
            utils.when(
                            () ->
                                    MySqlConnectionUtils.findBinlogOffsetBytimestamp(
                                            conn, client, 20_000L))
                    .thenReturn(new BinlogOffset("mysql-bin.000008", 0L));
            Mockito.clearInvocations(conn);
            MySqlSourceFetchTaskContext mixedCtx =
                    new MySqlSourceFetchTaskContext(srcConfig, dialect);
            planField.set(
                    mixedCtx,
                    MySqlSourceFetchTaskContext.buildTimestampStartupPlan(tsConfig, mixedSplit));
            loadStartingOffsetState.invoke(
                    mixedCtx, new MySqlOffsetContext.Loader(dbzConfig), mixedSplit);
            verify(conn, times(3)).availableBinlogFiles();
        }
    }

    @Test
    public void testGtidGapInPreviousGtidsRestorePreservesLateGapAndNextTransactions()
            throws Exception {
        String uuid = "036d85a9-64e5-11e6-9b48-42010af0000c";
        long targetTs = 1700000000000L;
        TableId tableA = TableId.parse("db1.a");
        MySqlConnectorConfig config = createConnectorConfig();
        MySqlPartition partition = new MySqlPartition(config.getLogicalName());
        MySqlDatabaseSchema schema = MySqlConnectionUtils.createMySqlDatabaseSchema(config, false);
        for (SchemaChangeEvent event :
                schema.parseStreamingDdl(
                        partition,
                        "CREATE TABLE a (id INT PRIMARY KEY)",
                        "db1",
                        MySqlOffsetContext.initial(config),
                        Instant.now())) {
            schema.applySchemaChange(event);
        }

        // Phase 1: open at file header whose PREVIOUS_GTIDS has an interior gap (1-9:13), read
        // transactions 10 and 11, and checkpoint on the single row of transaction 11.
        MySqlConnection conn1 = mock(MySqlConnection.class);
        when(conn1.isGtidModeEnabled()).thenReturn(true);
        when(conn1.knownGtidSet()).thenReturn(uuid + ":1-11:13");
        when(conn1.purgedGtidSet()).thenReturn(new GtidSet(""));
        BinaryLogClient client1 = mock(BinaryLogClient.class);
        List<BinaryLogClient.EventListener> listeners1 = new ArrayList<>();
        doAnswer(
                        inv -> {
                            listeners1.add(inv.getArgument(0));
                            return null;
                        })
                .when(client1)
                .registerEventListener(any());
        MySqlTaskContext taskCtx1 = mock(MySqlTaskContext.class);
        when(taskCtx1.getBinaryLogClient()).thenReturn(client1);
        when(taskCtx1.getSchema()).thenReturn(schema);
        MySqlOffsetContext offsetCtx1 =
                new MySqlOffsetContext.Loader(config)
                        .load(new BinlogOffset("mysql-bin.000007", 4L).getOffset());
        List<BinlogOffset> phase1Offsets = new ArrayList<>();
        JdbcSourceEventDispatcher<MySqlPartition> dispatcher1 =
                mock(JdbcSourceEventDispatcher.class);
        doAnswer(
                        inv -> {
                            phase1Offsets.add(
                                    MySqlBinlogFetchTask.MySqlBinlogSplitReadTask.getBinlogPosition(
                                            offsetCtx1.getOffset()));
                            return true;
                        })
                .when(dispatcher1)
                .dispatchDataChangeEvent(any(), any(), any());
        ErrorHandler errorHandler = mock(ErrorHandler.class);
        doAnswer(
                        inv -> {
                            throw new IllegalStateException((Throwable) inv.getArgument(0));
                        })
                .when(errorHandler)
                .setProducerThrowable(any());

        MySqlBinlogFetchTask fetchTask =
                new MySqlBinlogFetchTask(
                        new IncrementalSplit(
                                "incremental-split-0",
                                Collections.singletonList(tableA),
                                new BinlogOffset("mysql-bin.000007", 4L),
                                BinlogOffset.NO_STOPPING_OFFSET,
                                Collections.emptyList()));
        MySqlBinlogFetchTask.TimestampFilterMySqlStreamingChangeEventSource src1 =
                fetchTask
                .new TimestampFilterMySqlStreamingChangeEventSource(
                        config,
                        conn1,
                        dispatcher1,
                        errorHandler,
                        Clock.SYSTEM,
                        taskCtx1,
                        mock(MySqlStreamingChangeEventSourceMetrics.class),
                        targetTs);
        src1.execute(() -> false, partition, offsetCtx1);
        BinaryLogClient.EventListener listener1 = listeners1.get(0);

        RotateEventData rotate = new RotateEventData();
        rotate.setBinlogFilename("mysql-bin.000007");
        rotate.setBinlogPosition(4L);
        listener1.onEvent(binlogEvent(EventType.ROTATE, 0L, 0L, 40L, rotate));
        listener1.onEvent(
                binlogEvent(
                        EventType.PREVIOUS_GTIDS,
                        targetTs - 5000L,
                        40L,
                        60L,
                        new PreviousGtidSetEventData(uuid + ":1-9:13")));
        long pos = 100L;
        for (int tx : new int[] {10, 11}) {
            long ts = targetTs + (tx - 9) * 1000L;
            GtidEventData gtid = new GtidEventData();
            gtid.setGtid(uuid + ":" + tx);
            listener1.onEvent(binlogEvent(EventType.GTID, ts, pos, 60L, gtid));
            pos += 60L;
            QueryEventData begin = new QueryEventData();
            begin.setDatabase("db1");
            begin.setSql("BEGIN");
            listener1.onEvent(binlogEvent(EventType.QUERY, ts, pos, 60L, begin));
            pos += 60L;
            TableMapEventData tableMap = new TableMapEventData();
            tableMap.setTableId(1L);
            tableMap.setDatabase("db1");
            tableMap.setTable("a");
            listener1.onEvent(binlogEvent(EventType.TABLE_MAP, ts, pos, 60L, tableMap));
            pos += 60L;
            WriteRowsEventData write = new WriteRowsEventData();
            write.setTableId(1L);
            write.setRows(Collections.singletonList(new Serializable[] {tx}));
            listener1.onEvent(binlogEvent(EventType.EXT_WRITE_ROWS, ts, pos, 60L, write));
            pos += 60L;
            listener1.onEvent(binlogEvent(EventType.XID, ts, pos, 60L, new XidEventData()));
            pos += 60L;
        }
        Assertions.assertEquals(2, phase1Offsets.size());
        BinlogOffset checkpointOffset = phase1Offsets.get(1);
        Assertions.assertEquals(
                new GtidSet(uuid + ":1-10:13"), new GtidSet(checkpointOffset.getGtidSet()));

        // Phase 2: transactions 12 (filling the gap) and 14 commit before restore. Server GTID set
        // is now U:1-14. Restoring from the checkpoint MUST preserve the gap at 11-12 instead of
        // filling up to 13, and must deliver both 12 and 14.
        MySqlConnection conn2 = mock(MySqlConnection.class);
        when(conn2.isGtidModeEnabled()).thenReturn(true);
        when(conn2.knownGtidSet()).thenReturn(uuid + ":1-14");
        when(conn2.purgedGtidSet()).thenReturn(new GtidSet(""));
        BinaryLogClient client2 = new BinaryLogClient("localhost", 3306, "test", "test");
        MySqlTaskContext taskCtx2 = mock(MySqlTaskContext.class);
        when(taskCtx2.getBinaryLogClient()).thenReturn(client2);
        when(taskCtx2.getSchema()).thenReturn(schema);
        MySqlOffsetContext offsetCtx2 =
                new MySqlOffsetContext.Loader(config).load(checkpointOffset.getOffset());
        List<String> restoredGtids = new ArrayList<>();
        JdbcSourceEventDispatcher<MySqlPartition> dispatcher2 =
                mock(JdbcSourceEventDispatcher.class);
        doAnswer(
                        inv -> {
                            restoredGtids.add(offsetCtx2.getSourceInfo().getString("gtid"));
                            return true;
                        })
                .when(dispatcher2)
                .dispatchDataChangeEvent(any(), any(), any());
        MySqlStreamingChangeEventSource src2 =
                new MySqlStreamingChangeEventSource(
                        config,
                        conn2,
                        dispatcher2,
                        errorHandler,
                        Clock.SYSTEM,
                        taskCtx2,
                        mock(MySqlStreamingChangeEventSourceMetrics.class));
        src2.execute(() -> false, partition, offsetCtx2);

        GtidSet excluded = new GtidSet(client2.getGtidSet());
        Assertions.assertEquals(new GtidSet(uuid + ":1-10:13-13"), excluded);
        BinaryLogClient.EventListener listener2 = client2.getEventListeners().get(0);
        long replayPos = 400L;
        for (int tx : new int[] {11, 12, 13, 14}) {
            if (excluded.contains(uuid + ":" + tx)) {
                continue;
            }
            long ts = targetTs + (tx - 9) * 1000L;
            GtidEventData gtid = new GtidEventData();
            gtid.setGtid(uuid + ":" + tx);
            listener2.onEvent(binlogEvent(EventType.GTID, ts, replayPos, 60L, gtid));
            replayPos += 60L;
            QueryEventData begin = new QueryEventData();
            begin.setDatabase("db1");
            begin.setSql("BEGIN");
            listener2.onEvent(binlogEvent(EventType.QUERY, ts, replayPos, 60L, begin));
            replayPos += 60L;
            TableMapEventData tableMap = new TableMapEventData();
            tableMap.setTableId(1L);
            tableMap.setDatabase("db1");
            tableMap.setTable("a");
            listener2.onEvent(binlogEvent(EventType.TABLE_MAP, ts, replayPos, 60L, tableMap));
            replayPos += 60L;
            WriteRowsEventData write = new WriteRowsEventData();
            write.setTableId(1L);
            write.setRows(Collections.singletonList(new Serializable[] {tx}));
            listener2.onEvent(binlogEvent(EventType.EXT_WRITE_ROWS, ts, replayPos, 60L, write));
            replayPos += 60L;
            listener2.onEvent(binlogEvent(EventType.XID, ts, replayPos, 60L, new XidEventData()));
            replayPos += 60L;
        }

        Assertions.assertEquals(Arrays.asList(uuid + ":12", uuid + ":14"), restoredGtids);
    }

    private static SourceRecord dataChangeRecord(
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

    private static MySqlConnectorConfig createConnectorConfig() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        return factory.create(0).getDbzConnectorConfig();
    }

    private static Event binlogEvent(
            EventType type, long timestamp, long pos, long length, EventData data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setTimestamp(timestamp);
        header.setServerId(1L);
        header.setEventLength(length);
        header.setNextPosition(pos + length);
        return new Event(header, data);
    }

    private static SchemaChangeEvent schemaChangeAlter(TableId tableId, String ddl, String gtid) {
        return SchemaChangeEvent.ofAlter(
                new MySqlPartition("srv"),
                mockOffsetContext(gtid),
                tableId.catalog(),
                null,
                ddl,
                Table.editor().tableId(tableId).create());
    }

    private static OffsetContext mockOffsetContext(String gtid) {
        Schema sourceSchema =
                SchemaBuilder.struct().field("gtid", Schema.OPTIONAL_STRING_SCHEMA).build();
        Struct sourceInfo = new Struct(sourceSchema).put("gtid", gtid);
        OffsetContext offsetContext = mock(OffsetContext.class);
        Map<String, Object> offsetMap = new HashMap<>();
        offsetMap.put("file", "mysql-bin.000020");
        offsetMap.put("pos", 400L);
        doReturn(offsetMap).when(offsetContext).getOffset();
        when(offsetContext.getSourceInfo()).thenReturn(sourceInfo);
        return offsetContext;
    }
}
