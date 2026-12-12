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
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.cdc.debezium.DeserializeFormat;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.relational.TableId;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class MySqlIncrementalSourceStartupConfigTest {

    private static final String GTID_SET = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10";

    @Test
    public void testHybridRestoreDoesNotSnapshotPreviouslyAdmittedRuntimeTable() throws Exception {
        TableId startup = new TableId("db1", null, "old_table");
        TableId runtime = new TableId("db1", null, "new_table");
        TableId fresh = new TableId("db1", null, "fresh_table");
        Map<String, Object> options = new HashMap<>();
        options.put(
                MySqlIncrementalSourceOptions.SCAN_BINLOG_NEWLY_ADDED_TABLE_ENABLED.key(), true);
        RestoreTestSource source = new RestoreTestSource(ReadonlyConfig.fromMap(options));
        Mockito.when(source.dialect().discoverDataCollections(Mockito.any()))
                .thenReturn(Arrays.asList(startup, runtime, fresh));
        TablePath runtimePath = TablePath.of("db1", "new_table");
        Mockito.when(source.dialect().toTableId(runtimePath)).thenReturn(runtime);
        SnapshotPhaseState snapshot =
                new SnapshotPhaseState(
                        new ArrayList<>(Collections.singletonList(startup)),
                        new ArrayList<>(),
                        new HashMap<>(),
                        new HashMap<>(),
                        true,
                        new ArrayList<>(),
                        true,
                        true);
        HybridPendingSplitsState checkpoint =
                new HybridPendingSplitsState(snapshot, new IncrementalPhaseState(null, null, true));
        SourceSplitEnumerator.Context<SourceSplitBase> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(1);
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator =
                source.restoreEnumerator(context, checkpoint);
        HybridPendingSplitsState missingReaderState =
                new HybridPendingSplitsState(
                        new SnapshotPhaseState(
                                new ArrayList<>(Collections.singletonList(startup)),
                                new ArrayList<>(),
                                new HashMap<>(),
                                new HashMap<>(),
                                true,
                                new ArrayList<>(),
                                true,
                                true),
                        new IncrementalPhaseState(null, null, true));
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> missingReader =
                source.restoreEnumerator(context, missingReaderState);
        IllegalStateException missingSplit =
                Assertions.assertThrows(IllegalStateException.class, missingReader::run);
        Assertions.assertTrue(missingSplit.getMessage().contains("no reader returned it"));

        CatalogTable admitted =
                CatalogTable.of(
                        TableIdentifier.of("MySQL", runtimePath),
                        TableSchema.builder().build(),
                        Collections.singletonMap("seatunnel.cdc.binlog-created-table", "true"),
                        Collections.emptyList(),
                        null);
        enumerator.addSplitsBack(
                Collections.singletonList(
                        new IncrementalSplit(
                                "incremental-0",
                                Collections.singletonList(startup),
                                new TestOffset(Collections.emptyMap()),
                                null,
                                Collections.emptyList(),
                                Collections.singletonList(admitted),
                                Collections.emptyMap())),
                0);

        HybridPendingSplitsState restored = (HybridPendingSplitsState) enumerator.snapshotState(2L);
        Assertions.assertEquals(
                Collections.singletonList(fresh),
                restored.getSnapshotPhaseState().getRemainingTables());
        Assertions.assertFalse(restored.getSnapshotPhaseState().isAssignerCompleted());
    }

    @Test
    public void testRuntimeAdmissionRejectsUnsupportedSourceModes() {
        Map<String, Object> options = new HashMap<>();
        options.put(
                MySqlIncrementalSourceOptions.SCAN_BINLOG_NEWLY_ADDED_TABLE_ENABLED.key(), true);
        options.put(SourceOptions.EXACTLY_ONCE.key(), true);
        OptionValidationException exactlyOnce =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                new MySqlIncrementalSource<>(
                                        ReadonlyConfig.fromMap(options), Collections.emptyList()));
        Assertions.assertTrue(exactlyOnce.getMessage().contains("exactly_once = false"));

        options.remove(SourceOptions.EXACTLY_ONCE.key());
        options.put(SourceOptions.FORMAT.key(), DeserializeFormat.COMPATIBLE_DEBEZIUM_JSON.name());
        OptionValidationException json =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                new MySqlIncrementalSource<>(
                                        ReadonlyConfig.fromMap(options), Collections.emptyList()));
        Assertions.assertTrue(
                json.getMessage().contains("requires the default SeaTunnel row format"));
        options.remove(SourceOptions.FORMAT.key());
        options.put(
                MySqlIncrementalSourceOptions.STARTUP_MODE.key(), StartupMode.SNAPSHOT_ONLY.name());
        OptionValidationException snapshot =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                new MySqlIncrementalSource<>(
                                        ReadonlyConfig.fromMap(options), Collections.emptyList()));
        Assertions.assertTrue(snapshot.getMessage().contains("requires a binlog phase"));
    }

    /**
     * Existing hybrid checkpoints must still snapshot newly matched tables unless explicitly opted
     * out; runtime binlog discovery remains disabled in this legacy configuration.
     */
    @Test
    public void testRestorePreservesNewTableDiscoveryDefault() throws Exception {
        TableId oldTable = new TableId("db1", null, "old_table");
        TableId newTable = new TableId("db1", null, "new_table");
        for (Boolean enabled : Arrays.asList(null, Boolean.TRUE, Boolean.FALSE)) {
            Map<String, Object> options = new HashMap<>();
            if (enabled != null) {
                options.put(
                        MySqlIncrementalSourceOptions.SCAN_NEWLY_ADDED_TABLE_ENABLED.key(),
                        enabled);
            }
            RestoreTestSource source = new RestoreTestSource(ReadonlyConfig.fromMap(options));
            SnapshotPhaseState snapshot =
                    new SnapshotPhaseState(
                            new ArrayList<>(Collections.singletonList(oldTable)),
                            new ArrayList<>(),
                            new HashMap<>(),
                            new HashMap<>(),
                            true,
                            new ArrayList<>(),
                            true,
                            true);
            HybridPendingSplitsState checkpoint =
                    new HybridPendingSplitsState(snapshot, new IncrementalPhaseState());
            SourceSplitEnumerator.Context<SourceSplitBase> context =
                    Mockito.mock(SourceSplitEnumerator.Context.class);
            Mockito.when(context.currentParallelism()).thenReturn(1);
            SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator =
                    source.restoreEnumerator(context, checkpoint);
            HybridPendingSplitsState restored =
                    (HybridPendingSplitsState) enumerator.snapshotState(1L);
            Assertions.assertEquals(
                    Boolean.FALSE.equals(enabled)
                            ? Collections.emptyList()
                            : Collections.singletonList(newTable),
                    restored.getSnapshotPhaseState().getRemainingTables());
            Assertions.assertEquals(
                    Boolean.FALSE.equals(enabled),
                    restored.getSnapshotPhaseState().isAssignerCompleted());
            Assertions.assertEquals(
                    Collections.singletonList(oldTable),
                    restored.getSnapshotPhaseState().getAlreadyProcessedTables());
        }
    }

    /**
     * Replaces database I/O only; restoreEnumerator and its checkpoint transformation remain real.
     */
    private static class RestoreTestSource extends MySqlIncrementalSource<SeaTunnelRow> {
        RestoreTestSource(ReadonlyConfig options) {
            super(options, Collections.emptyList());
        }

        DataSourceDialect<JdbcSourceConfig> dialect() {
            return dataSourceDialect;
        }

        @Override
        public SourceConfig.Factory<JdbcSourceConfig> createSourceConfigFactory(
                ReadonlyConfig options) {
            JdbcSourceConfig config = Mockito.mock(JdbcSourceConfig.class);
            Mockito.when(config.getStartupConfig()).thenReturn(createStartupConfig(options));
            Mockito.when(config.getStopConfig())
                    .thenReturn(new StopConfig(StopMode.NEVER, null, null, null));
            return index -> config;
        }

        @Override
        public DataSourceDialect<JdbcSourceConfig> createDataSourceDialect(ReadonlyConfig options) {
            DataSourceDialect<JdbcSourceConfig> dialect = Mockito.mock(DataSourceDialect.class);
            Mockito.when(dialect.discoverDataCollections(Mockito.any()))
                    .thenReturn(
                            Arrays.asList(
                                    new TableId("db1", null, "old_table"),
                                    new TableId("db1", null, "new_table")));
            return dialect;
        }

        @Override
        public DebeziumDeserializationSchema<SeaTunnelRow> createDebeziumDeserializationSchema(
                ReadonlyConfig options) {
            return Mockito.mock(DebeziumDeserializationSchema.class);
        }

        @Override
        public OffsetFactory createOffsetFactory(ReadonlyConfig options) {
            return new TestOffsetFactory();
        }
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
