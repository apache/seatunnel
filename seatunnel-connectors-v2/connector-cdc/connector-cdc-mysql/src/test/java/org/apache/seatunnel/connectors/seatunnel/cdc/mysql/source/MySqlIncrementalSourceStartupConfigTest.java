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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.MixedPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.IncrementalSourceStreamFetcher;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.relational.TableId;

import java.io.InputStream;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class MySqlIncrementalSourceStartupConfigTest {

    private static final String GTID_SET = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10";

    /**
     * Restore bytes from the released enumerator and reader, including a table that had advanced
     * further than the split. A new mixed policy must never be applied to that old state.
     */
    @Test
    @SuppressWarnings("unchecked")
    void restorePublishedMySqlCheckpointWithoutMixedPolicy() throws Exception {
        Properties fixture = new Properties();
        try (InputStream input =
                getClass().getResourceAsStream("/mysql-cdc-state-3.1.0.properties")) {
            Assertions.assertNotNull(input);
            fixture.load(input);
        }
        Map<String, Object> options = mixedOptions();
        options.remove(MySqlIncrementalSourceOptions.STARTUP_SNAPSHOT_TABLE_NAMES.key());
        options.put(SourceOptions.STARTUP_MODE_KEY, "specific");
        options.put(SourceOptions.STOP_MODE_KEY, "latest");
        MySqlIncrementalSource<Object> source = sourceForRestore(options);
        IncrementalPhaseState state =
                (IncrementalPhaseState)
                        source.getEnumeratorStateSerializer()
                                .deserialize(
                                        Base64.getDecoder()
                                                .decode(fixture.getProperty("enumerator")));
        IncrementalSplit readerSplit =
                source.getSplitSerializer()
                        .deserialize(Base64.getDecoder().decode(fixture.getProperty("split")))
                        .asIncrementalSplit();
        BinlogOffset start = new BinlogOffset("mysql-bin.000012", 120L, 3L, 2L, 0L, null, null);
        BinlogOffset stop = new BinlogOffset("mysql-bin.000012", 480L);
        Assertions.assertEquals(start, state.getStartupOffset());
        Assertions.assertEquals(stop, state.getStopOffset());
        Assertions.assertFalse(state.isSplitAssigned());
        Assertions.assertTrue(state.getRemainingSplits().isEmpty());
        Assertions.assertTrue(state.getAssignedTables().isEmpty());
        Assertions.assertFalse(state.isAssignedTablesCheckpointed());
        Assertions.assertTrue(readerSplit.getTableStartOffsets().isEmpty());

        SourceSplitEnumerator.Context<SourceSplitBase> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(1);
        Mockito.when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        try (SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator =
                source.restoreEnumerator(context, state)) {
            enumerator.open();
            enumerator.addSplitsBack(Collections.singletonList(readerSplit), 0);
            enumerator.handleSplitRequest(0);
            enumerator.run();
            enumerator.handleSplitRequest(0);
            ArgumentCaptor<SourceSplitBase> captured =
                    ArgumentCaptor.forClass(SourceSplitBase.class);
            Mockito.verify(context).assignSplit(Mockito.eq(0), captured.capture());
            Mockito.verify(context).signalNoMoreSplits(0);
            IncrementalSplit assigned = captured.getValue().asIncrementalSplit();
            Assertions.assertEquals(start, assigned.getStartupOffset());
            Assertions.assertEquals(stop, assigned.getStopOffset());
            Assertions.assertTrue(assigned.getTableStartOffsets().isEmpty());
            Assertions.assertEquals(
                    Collections.singletonMap(
                            new TableId("test", null, "table2"),
                            new BinlogOffset("mysql-bin.000012", 200L)),
                    assigned.getTableStartupOffsets());
            assertRestoredRows(assigned);

            // A second checkpoint before re-assignment must retain the pending reader split.
            enumerator.addSplitsBack(Collections.singletonList(assigned), 0);
            IncrementalPhaseState pending = (IncrementalPhaseState) enumerator.snapshotState(2L);
            Assertions.assertTrue(pending.isSplitAssigned());
            Assertions.assertEquals(1, pending.getRemainingSplits().size());
            IncrementalSplit queued = pending.getRemainingSplits().get(0);
            Assertions.assertEquals(start, queued.getStartupOffset());
            Assertions.assertEquals(stop, queued.getStopOffset());
            Assertions.assertEquals(
                    assigned.getTableStartupOffsets(), queued.getTableStartupOffsets());
        }

        MySqlIncrementalSource<Object> mixed = sourceForRestore(mixedOptions());
        IllegalArgumentException error =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> mixed.restoreEnumerator(context, state));
        Assertions.assertTrue(
                error.getMessage().contains("not created with the mixed startup mode"));
        try (SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> fresh =
                mixed.createEnumerator(context)) {
            byte[] bytes = mixed.getEnumeratorStateSerializer().serialize(fresh.snapshotState(1L));
            try (SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> restored =
                    mixed.restoreEnumerator(
                            context, mixed.getEnumeratorStateSerializer().deserialize(bytes))) {
                MixedPendingSplitsState policy =
                        (MixedPendingSplitsState) restored.snapshotState(2L);
                Assertions.assertEquals(
                        Collections.singleton(new TableId("test", null, "table1")),
                        policy.getSnapshotTables());
                BinlogOffset bound =
                        (BinlogOffset)
                                policy.getTableStartOffsets()
                                        .get(new TableId("test", null, "table2"));
                Assertions.assertEquals("mysql-bin.000123", bound.getFilename());
                Assertions.assertEquals(456789L, bound.getPosition());
            }
        }
    }

    /** Keep the real MySQL startup, offset and restore logic while isolating database I/O. */
    private MySqlIncrementalSource<Object> sourceForRestore(Map<String, Object> options) {
        options.put(
                MySqlIncrementalSourceOptions.TABLE_NAMES.key(),
                Arrays.asList("test.table1", "test.table2"));
        return new MySqlIncrementalSource<Object>(
                ReadonlyConfig.fromMap(options), Collections.emptyList()) {
            @Override
            public DataSourceDialect<JdbcSourceConfig> createDataSourceDialect(
                    ReadonlyConfig config) {
                MySqlDialect dialect = Mockito.mock(MySqlDialect.class);
                Mockito.when(dialect.discoverDataCollections(Mockito.any()))
                        .thenReturn(
                                Arrays.asList(
                                        new TableId("test", null, "table1"),
                                        new TableId("test", null, "table2")));
                return dialect;
            }

            @Override
            @SuppressWarnings("unchecked")
            public DebeziumDeserializationSchema<Object> createDebeziumDeserializationSchema(
                    ReadonlyConfig config) {
                return Mockito.mock(DebeziumDeserializationSchema.class);
            }
        };
    }

    /** Feed ordered binlog positions through the real fetcher filter with a bounded input batch. */
    @SuppressWarnings("unchecked")
    private void assertRestoredRows(IncrementalSplit split) throws Exception {
        FetchTask.Context context = Mockito.mock(FetchTask.Context.class);
        FetchTask<SourceSplitBase> task = Mockito.mock(FetchTask.class);
        ChangeEventQueue<DataChangeEvent> queue = Mockito.mock(ChangeEventQueue.class);
        Mockito.when(context.getQueue()).thenReturn(queue);
        Mockito.when(context.isExactlyOnce()).thenReturn(true);
        Mockito.when(context.isDataChangeRecord(Mockito.any())).thenReturn(true);
        Mockito.when(task.getSplit()).thenReturn(split);
        Mockito.when(task.isRunning()).thenReturn(true);
        SourceRecord first = change("table1", 150L);
        SourceRecord duplicate = change("table2", 199L);
        SourceRecord next = change("table2", 200L);
        Mockito.when(context.getStreamOffset(Mockito.any()))
                .thenAnswer(
                        call -> {
                            SourceRecord record = call.getArgument(0);
                            return new BinlogOffset(
                                    "mysql-bin.000012", (Long) record.sourceOffset().get("pos"));
                        });
        Mockito.when(queue.poll())
                .thenReturn(
                        Arrays.asList(
                                new DataChangeEvent(first),
                                new DataChangeEvent(duplicate),
                                new DataChangeEvent(next)));
        IncrementalSourceStreamFetcher fetcher =
                new IncrementalSourceStreamFetcher(context, 0, null);
        try {
            fetcher.submitTask(task);
            Assertions.assertEquals(
                    Arrays.asList(first, next),
                    fetcher.pollSplitRecords().next().getSourceRecordList());
        } finally {
            fetcher.close();
        }
    }

    private SourceRecord change(String table, long position) {
        Schema source =
                SchemaBuilder.struct()
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .build();
        Schema value = SchemaBuilder.struct().field("source", source).build();
        Struct payload =
                new Struct(value)
                        .put("source", new Struct(source).put("db", "test").put("table", table));
        return new SourceRecord(
                Collections.emptyMap(),
                Collections.singletonMap("pos", position),
                table,
                value,
                payload);
    }

    @Test
    public void testOptionRuleAcceptsGtidSpecificStartup() {
        Map<String, Object> options = requiredOptions();
        options.put(SourceOptions.STARTUP_MODE_KEY, "specific");
        options.put(SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000123");
        options.put(SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(), 456789L);
        options.put(MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET.key(), GTID_SET);

        ConfigValidator.of(ReadonlyConfig.fromMap(options))
                .validate(new MySqlIncrementalSourceFactory().optionRule());
    }

    @Test
    public void testOptionRuleAcceptsMixedStartup() {
        Map<String, Object> options = mixedOptions();

        ConfigValidator.of(ReadonlyConfig.fromMap(options))
                .validate(new MySqlIncrementalSourceFactory().optionRule());
    }

    /**
     * An omitted exactly_once falls back to its default of false, which the option rule cannot
     * flag: options with defaults never count as absent and value constraints only apply to keys
     * the user set. The startup config path must therefore reject a mixed job itself.
     */
    @Test
    public void testCreateMixedStartupConfigRejectsMissingExactlyOnce() {
        Map<String, Object> options = mixedOptions();
        options.remove(SourceOptions.EXACTLY_ONCE.key());

        ConfigValidator.of(ReadonlyConfig.fromMap(options))
                .validate(new MySqlIncrementalSourceFactory().optionRule());
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        ReadonlyConfig.fromMap(options)));
        Assertions.assertEquals(
                "The mixed startup mode requires exactly_once to be true.", exception.getMessage());
    }

    @Test
    public void testOptionRuleRejectsMixedStartupWithExactlyOnceDisabled() {
        Map<String, Object> options = mixedOptions();
        options.put(SourceOptions.EXACTLY_ONCE.key(), false);

        Assertions.assertThrows(
                OptionValidationException.class,
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(options))
                                .validate(new MySqlIncrementalSourceFactory().optionRule()));
    }

    @Test
    public void testOptionRuleRejectsMixedStartupWithMultipleIncrementalReaders() {
        Map<String, Object> options = mixedOptions();
        options.put(SourceOptions.INCREMENTAL_PARALLELISM.key(), 2);

        Assertions.assertThrows(
                OptionValidationException.class,
                () ->
                        ConfigValidator.of(ReadonlyConfig.fromMap(options))
                                .validate(new MySqlIncrementalSourceFactory().optionRule()));
    }

    @Test
    public void testCreateMixedStartupConfigUsesSpecificOffset() {
        StartupConfig startupConfig =
                MySqlIncrementalSource.createStartupConfig(
                        config(
                                SourceOptions.STARTUP_MODE_KEY,
                                "mixed",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                "mysql-bin.000123",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                456789L,
                                // Mixed mode requires exactly_once=true (see
                                // MySqlIncrementalSource#createStartupConfig); this test targets
                                // specific-offset parsing, so it must still satisfy that
                                // precondition to reach the code under test.
                                SourceOptions.EXACTLY_ONCE.key(),
                                true));

        Offset startupOffset = startupConfig.getStartupOffset(new TestOffsetFactory());

        Assertions.assertEquals(
                "mysql-bin.000123",
                startupOffset.getOffset().get(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY));
        Assertions.assertEquals(
                "456789", startupOffset.getOffset().get(BinlogOffset.BINLOG_POSITION_OFFSET_KEY));
    }

    @Test
    public void testResolveMixedSnapshotTablesUsesCapturedTableCase() {
        Map<String, Object> options = requiredOptions();
        options.put(
                MySqlIncrementalSourceOptions.STARTUP_SNAPSHOT_TABLE_NAMES.key(),
                Collections.singletonList("TEST.TABLE1"));

        Set<TableId> snapshotTables =
                MySqlIncrementalSource.resolveMixedSnapshotTables(
                        ReadonlyConfig.fromMap(options),
                        Arrays.asList(TableId.parse("test.table1"), TableId.parse("test.table2")),
                        false);

        Assertions.assertEquals(
                Collections.singleton(TableId.parse("test.table1")), snapshotTables);
    }

    @Test
    public void testCreateStartupConfigWithGtidSetAndSkipFields() {
        StartupConfig startupConfig =
                MySqlIncrementalSource.createStartupConfig(
                        config(
                                SourceOptions.STARTUP_MODE_KEY,
                                "specific",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                "mysql-bin.000123",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                456789L,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET
                                        .key(),
                                GTID_SET,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS
                                        .key(),
                                3L,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS
                                        .key(),
                                10L));

        Offset startupOffset = startupConfig.getStartupOffset(new TestOffsetFactory());

        Assertions.assertEquals(
                "mysql-bin.000123",
                startupOffset.getOffset().get(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY));
        Assertions.assertEquals(
                "456789", startupOffset.getOffset().get(BinlogOffset.BINLOG_POSITION_OFFSET_KEY));
        Assertions.assertEquals(GTID_SET, startupOffset.getOffset().get(BinlogOffset.GTID_SET_KEY));
        Assertions.assertEquals(
                "3", startupOffset.getOffset().get(BinlogOffset.EVENTS_TO_SKIP_OFFSET_KEY));
        Assertions.assertEquals(
                "10", startupOffset.getOffset().get(BinlogOffset.ROWS_TO_SKIP_OFFSET_KEY));
    }

    @Test
    public void testCreateStartupConfigWithFilePositionAndSkipFields() {
        StartupConfig startupConfig =
                MySqlIncrementalSource.createStartupConfig(
                        config(
                                SourceOptions.STARTUP_MODE_KEY,
                                "specific",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                "mysql-bin.000123",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                456789L,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS
                                        .key(),
                                2L));

        Offset startupOffset = startupConfig.getStartupOffset(new TestOffsetFactory());

        Assertions.assertEquals(
                "mysql-bin.000123",
                startupOffset.getOffset().get(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY));
        Assertions.assertEquals(
                "456789", startupOffset.getOffset().get(BinlogOffset.BINLOG_POSITION_OFFSET_KEY));
        Assertions.assertEquals(
                "0", startupOffset.getOffset().get(BinlogOffset.EVENTS_TO_SKIP_OFFSET_KEY));
        Assertions.assertEquals(
                "2", startupOffset.getOffset().get(BinlogOffset.ROWS_TO_SKIP_OFFSET_KEY));
    }

    @Test
    public void testSpecificStartupOffsetLoadsThroughDebeziumOffsetLoader() {
        StartupConfig startupConfig =
                MySqlIncrementalSource.createStartupConfig(
                        config(
                                SourceOptions.STARTUP_MODE_KEY,
                                "specific",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                "mysql-bin.000123",
                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                456789L,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET
                                        .key(),
                                GTID_SET,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS
                                        .key(),
                                3L,
                                MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS
                                        .key(),
                                10L));

        Offset startupOffset = startupConfig.getStartupOffset(new TestOffsetFactory());
        MySqlOffsetContext offsetContext =
                new MySqlOffsetContext.Loader(debeziumConfig()).load(startupOffset.getOffset());

        Assertions.assertEquals("mysql-bin.000123", offsetContext.getSource().binlogFilename());
        Assertions.assertEquals(456789L, offsetContext.getSource().binlogPosition());
        Assertions.assertEquals(GTID_SET, offsetContext.gtidSet());
        Assertions.assertEquals(3L, offsetContext.eventsToSkipUponRestart());
        Assertions.assertEquals(10, offsetContext.rowsToSkipUponRestart());
    }

    @Test
    public void testCreateStartupConfigRejectsGtidSetWithoutFilePosition() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        config(
                                                SourceOptions.STARTUP_MODE_KEY,
                                                "specific",
                                                MySqlIncrementalSourceOptions
                                                        .STARTUP_SPECIFIC_OFFSET_GTID_SET
                                                        .key(),
                                                GTID_SET)));

        Assertions.assertTrue(
                exception.getMessage().contains(SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key()));
    }

    @Test
    public void testCreateStartupConfigRejectsMissingSpecificOffset() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        config(SourceOptions.STARTUP_MODE_KEY, "specific")));

        Assertions.assertTrue(exception.getMessage().contains("requires"));
    }

    @Test
    public void testCreateStartupConfigRejectsSkipOutsideSpecificMode() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        config(
                                                SourceOptions.STARTUP_MODE_KEY,
                                                "latest",
                                                MySqlIncrementalSourceOptions
                                                        .STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS
                                                        .key(),
                                                1L)));

        Assertions.assertTrue(exception.getMessage().contains("startup.specific-offset.*"));
    }

    @Test
    public void testCreateStartupConfigRejectsMalformedGtidSet() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        config(
                                                SourceOptions.STARTUP_MODE_KEY,
                                                "specific",
                                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                                "mysql-bin.000123",
                                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                                456789L,
                                                MySqlIncrementalSourceOptions
                                                        .STARTUP_SPECIFIC_OFFSET_GTID_SET
                                                        .key(),
                                                "bad-gtid")));

        Assertions.assertTrue(exception.getMessage().contains("Invalid"));
    }

    @Test
    public void testCreateStartupConfigRejectsNegativeSkipRows() {
        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                MySqlIncrementalSource.createStartupConfig(
                                        config(
                                                SourceOptions.STARTUP_MODE_KEY,
                                                "specific",
                                                SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                                                "mysql-bin.000123",
                                                SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                                                456789L,
                                                MySqlIncrementalSourceOptions
                                                        .STARTUP_SPECIFIC_OFFSET_GTID_SET
                                                        .key(),
                                                GTID_SET,
                                                MySqlIncrementalSourceOptions
                                                        .STARTUP_SPECIFIC_OFFSET_SKIP_ROWS
                                                        .key(),
                                                -1L)));

        Assertions.assertTrue(exception.getMessage().contains("greater than or equal to 0"));
    }

    private static ReadonlyConfig config(Object... keysAndValues) {
        Map<String, Object> options = new HashMap<>();
        for (int i = 0; i < keysAndValues.length; i += 2) {
            options.put((String) keysAndValues[i], keysAndValues[i + 1]);
        }
        return ReadonlyConfig.fromMap(options);
    }

    private static MySqlConnectorConfig debeziumConfig() {
        return new MySqlConnectorConfig(
                Configuration.create()
                        .with(MySqlConnectorConfig.SERVER_NAME, "test_server")
                        .with(MySqlConnectorConfig.HOSTNAME, "localhost")
                        .with(MySqlConnectorConfig.USER, "test")
                        .with(MySqlConnectorConfig.PASSWORD, "test")
                        .build());
    }

    private static Map<String, Object> requiredOptions() {
        Map<String, Object> options = new HashMap<>();
        options.put(MySqlIncrementalSourceOptions.USERNAME.key(), "mysqluser");
        options.put(MySqlIncrementalSourceOptions.PASSWORD.key(), "mysqlpw");
        options.put(MySqlIncrementalSourceOptions.URL.key(), "jdbc:mysql://localhost:3306/test");
        options.put(
                MySqlIncrementalSourceOptions.TABLE_NAMES.key(),
                Collections.singletonList("test.table1"));
        return options;
    }

    private static Map<String, Object> mixedOptions() {
        Map<String, Object> options = requiredOptions();
        options.put(SourceOptions.STARTUP_MODE_KEY, "mixed");
        options.put(
                MySqlIncrementalSourceOptions.STARTUP_SNAPSHOT_TABLE_NAMES.key(),
                Collections.singletonList("test.table1"));
        options.put(SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(), "mysql-bin.000123");
        options.put(SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(), 456789L);
        options.put(SourceOptions.EXACTLY_ONCE.key(), true);
        return options;
    }

    private static class TestOffsetFactory extends OffsetFactory {
        @Override
        public Offset earliest() {
            return new TestOffset(Collections.emptyMap());
        }

        @Override
        public Offset neverStop() {
            return new TestOffset(Collections.emptyMap());
        }

        @Override
        public Offset latest() {
            return new TestOffset(Collections.emptyMap());
        }

        @Override
        public Offset specific(Map<String, String> offset) {
            return new TestOffset(offset);
        }

        @Override
        public Offset specific(String filename, Long position) {
            Map<String, String> offset = new HashMap<>();
            offset.put(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY, filename);
            offset.put(BinlogOffset.BINLOG_POSITION_OFFSET_KEY, String.valueOf(position));
            return new TestOffset(offset);
        }

        @Override
        public Offset timestamp(long timestamp) {
            return new TestOffset(Collections.emptyMap());
        }
    }

    private static class TestOffset extends Offset {
        TestOffset(Map<String, String> offset) {
            this.offset = offset;
        }

        @Override
        public int compareTo(Offset offset) {
            return 0;
        }
    }
}
