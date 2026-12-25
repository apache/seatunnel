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

package org.apache.seatunnel.connectors.seatunnel.paimon.config;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Appender;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonSinkConfigDynamicWritePropsTest {

    @Test
    void testDynamicOptionsPassThroughAndImmutableOptionsAreSkipped(@TempDir Path tempDir)
            throws Exception {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "dynamic_filter_table");
        CatalogTable catalogTable = createCatalogTable(tablePath);

        Map<String, String> createProps = new HashMap<>();
        createProps.put(CoreOptions.BUCKET.key(), "4");
        createProps.put(CoreOptions.FILE_FORMAT.key(), "orc");
        FileStoreTable existingTable =
                createAndLoadTable(warehouse, tablePath, catalogTable, createProps);

        Map<String, String> writeProps = new HashMap<>();
        writeProps.put(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "32");
        writeProps.put(CoreOptions.WRITE_BUFFER_SIZE.key(), "256mb");
        writeProps.put(CoreOptions.COMMIT_FORCE_COMPACT.key(), "false");
        writeProps.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "1");
        writeProps.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "1");
        writeProps.put(CoreOptions.SNAPSHOT_TIME_RETAINED.key(), "30min");
        writeProps.put(CoreOptions.SNAPSHOT_EXPIRE_LIMIT.key(), "20");
        writeProps.put(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "15");
        writeProps.put(CoreOptions.FILE_FORMAT.key(), "parquet");
        writeProps.put(CoreOptions.FILE_COMPRESSION.key(), "zstd");
        // Arbitrary future/N+1 dynamic option must pass through without allowlist maintenance
        writeProps.put("custom.future.dynamic.option", "enabled");

        // All Paimon immutable options, bucket, and SeaTunnel-scoped keys must be skipped cleanly
        for (String immutableKey : CoreOptions.IMMUTABLE_OPTIONS) {
            writeProps.put(immutableKey, "ignored_val");
        }
        writeProps.put(CoreOptions.BUCKET.key(), "12");
        writeProps.put(CoreOptions.CHANGELOG_PRODUCER.key(), "full-compaction");
        writeProps.put(PaimonSinkOptions.CHANGELOG_TMP_PATH, "/tmp/changelog");

        PaimonSinkConfig config =
                new PaimonSinkConfig(buildSinkConfig(warehouse, tablePath, writeProps));
        FileStoreTable overlaid = config.applyDynamicWriteProps(existingTable);

        Map<String, String> options = overlaid.options();
        Assertions.assertEquals(
                "32", options.get(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key()));
        Assertions.assertEquals("256mb", options.get(CoreOptions.WRITE_BUFFER_SIZE.key()));
        Assertions.assertEquals("false", options.get(CoreOptions.COMMIT_FORCE_COMPACT.key()));
        Assertions.assertEquals(1, overlaid.coreOptions().snapshotNumRetainMin());
        Assertions.assertEquals(1, overlaid.coreOptions().snapshotNumRetainMax());
        Assertions.assertEquals("30min", options.get(CoreOptions.SNAPSHOT_TIME_RETAINED.key()));
        Assertions.assertEquals("20", options.get(CoreOptions.SNAPSHOT_EXPIRE_LIMIT.key()));
        Assertions.assertEquals("15", options.get(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key()));
        Assertions.assertEquals("parquet", options.get(CoreOptions.FILE_FORMAT.key()));
        Assertions.assertEquals("zstd", options.get(CoreOptions.FILE_COMPRESSION.key()));
        Assertions.assertEquals("enabled", options.get("custom.future.dynamic.option"));

        for (String immutableKey : CoreOptions.IMMUTABLE_OPTIONS) {
            Assertions.assertNotEquals(
                    "ignored_val",
                    options.get(immutableKey),
                    "Immutable key must be skipped: " + immutableKey);
        }
        Assertions.assertEquals(4, overlaid.coreOptions().bucket());
        Assertions.assertEquals(
                CoreOptions.ChangelogProducer.NONE, overlaid.coreOptions().changelogProducer());
        Assertions.assertFalse(options.containsKey(PaimonSinkOptions.CHANGELOG_TMP_PATH));
    }

    @Test
    void testApplyDynamicWritePropsOnExistingTableSaveModeAndSchemaReload(@TempDir Path tempDir)
            throws Exception {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "pk_table");
        CatalogTable catalogTable = createCatalogTable(tablePath);

        Map<String, String> createProps = new HashMap<>();
        createProps.put(CoreOptions.BUCKET.key(), "4");
        createProps.put(CoreOptions.FILE_FORMAT.key(), "orc");
        createAndLoadTable(warehouse, tablePath, catalogTable, createProps);

        Map<String, String> runtimeWriteProps = new HashMap<>();
        runtimeWriteProps.put(CoreOptions.WRITE_BUFFER_SIZE.key(), "128mb");
        runtimeWriteProps.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "2");
        runtimeWriteProps.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "5");
        runtimeWriteProps.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "10");
        runtimeWriteProps.put(CoreOptions.COMMIT_FORCE_COMPACT.key(), "false");
        runtimeWriteProps.put("custom.future.dynamic.option", "v1");
        runtimeWriteProps.put(CoreOptions.BUCKET.key(), "8");
        runtimeWriteProps.put(CoreOptions.BUCKET_KEY.key(), "id");
        runtimeWriteProps.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        runtimeWriteProps.put(CoreOptions.CHANGELOG_PRODUCER.key(), "full-compaction");
        runtimeWriteProps.put(PaimonSinkOptions.CHANGELOG_TMP_PATH, "/tmp/ignored");

        ReadonlyConfig sinkConfig = buildSinkConfig(warehouse, tablePath, runtimeWriteProps);
        PaimonSink sink = new PaimonSink(sinkConfig, catalogTable);
        sink.setJobContext(new JobContext(1L));

        FileStoreTable loaded = (FileStoreTable) sink.getLoadTable();
        assertPrimaryKeyRuntimeOptions(loaded);

        // SaveMode reload via setLoadTable must re-apply dynamic options (and tolerate null)
        sink.setLoadTable(null);
        Assertions.assertNull(sink.getLoadTable());
        try (PaimonCatalog catalog = PaimonCatalog.loadPaimonCatalog(sinkConfig)) {
            catalog.open();
            sink.setLoadTable(catalog.getPaimonTable(tablePath));
        }
        assertPrimaryKeyRuntimeOptions((FileStoreTable) sink.getLoadTable());

        // Schema-change reopen in PaimonSinkWriter must preserve dynamic options
        PaimonSinkWriter writer = sink.createWriter(noopWriterContext());
        try {
            writer.applySchemaChange(new RestoreTableSchemaEvent(catalogTable));
            Field tableField = PaimonSinkWriter.class.getDeclaredField("paimonTable");
            tableField.setAccessible(true);
            FileStoreTable reopened = (FileStoreTable) tableField.get(writer);
            assertPrimaryKeyRuntimeOptions(reopened);
        } finally {
            writer.close();
        }
    }

    @Test
    void testBranchTablePreservesDynamicWriteProps(@TempDir Path tempDir) throws Exception {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "branch_table");
        CatalogTable catalogTable = createCatalogTable(tablePath);

        FileStoreTable table =
                createAndLoadTable(warehouse, tablePath, catalogTable, Collections.emptyMap());
        table.createBranch("feature");

        Map<String, String> runtimeWriteProps = new HashMap<>();
        runtimeWriteProps.put(CoreOptions.WRITE_BUFFER_SIZE.key(), "64mb");
        runtimeWriteProps.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "3");

        Map<String, Object> rawConfig = new HashMap<>();
        rawConfig.put(PaimonSinkOptions.WAREHOUSE.key(), warehouse);
        rawConfig.put(PaimonSinkOptions.DATABASE.key(), tablePath.getDatabaseName());
        rawConfig.put(PaimonSinkOptions.TABLE.key(), tablePath.getTableName());
        rawConfig.put(PaimonSinkOptions.BRANCH.key(), "feature");
        rawConfig.put(PaimonSinkOptions.WRITE_PROPS.key(), runtimeWriteProps);

        PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(rawConfig), catalogTable);
        FileStoreTable loaded = (FileStoreTable) sink.getLoadTable();

        Assertions.assertEquals("feature", loaded.coreOptions().branch());
        Assertions.assertEquals("64mb", loaded.options().get(CoreOptions.WRITE_BUFFER_SIZE.key()));
        Assertions.assertEquals(3, loaded.coreOptions().snapshotNumRetainMin());
    }

    @Test
    void testApplyDynamicWritePropsLogsKeysWithoutValues(@TempDir Path tempDir) {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "log_redaction_table");
        CatalogTable catalogTable = createCatalogTable(tablePath);
        FileStoreTable existingTable =
                createAndLoadTable(
                        warehouse,
                        tablePath,
                        catalogTable,
                        Collections.singletonMap(CoreOptions.BUCKET.key(), "2"));

        String sentinelDynamicValue = "sentinel-dynamic-value-do-not-log";
        String sentinelSkippedValue = "sentinel-skipped-value-do-not-log";
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("custom.dynamic.option", sentinelDynamicValue);
        writeProps.put(CoreOptions.FILE_FORMAT.key(), "parquet");
        writeProps.put(CoreOptions.BUCKET_KEY.key(), sentinelSkippedValue);
        PaimonSinkConfig config =
                new PaimonSinkConfig(buildSinkConfig(warehouse, tablePath, writeProps));

        Logger logger = (Logger) LogManager.getLogger(PaimonSinkConfig.class);
        Level previousLevel = logger.getLevel();
        Appender appender = mock(Appender.class);
        when(appender.getName()).thenReturn("paimon-write-props-log-test");
        when(appender.isStarted()).thenReturn(true);
        logger.addAppender(appender);
        logger.setLevel(Level.INFO);
        try {
            config.applyDynamicWriteProps(existingTable);
            ArgumentCaptor<LogEvent> eventCaptor = ArgumentCaptor.forClass(LogEvent.class);
            verify(appender, atLeastOnce()).append(eventCaptor.capture());
            List<String> messages =
                    eventCaptor.getAllValues().stream()
                            .map(event -> event.getMessage().getFormattedMessage())
                            .collect(Collectors.toList());
            Assertions.assertTrue(
                    messages.stream()
                            .anyMatch(
                                    msg ->
                                            msg.contains("custom.dynamic.option")
                                                    && msg.contains(CoreOptions.FILE_FORMAT.key())
                                                    && msg.contains(existingTable.name())),
                    "Expected applied option keys and table name in INFO logs: " + messages);
            Assertions.assertTrue(
                    messages.stream()
                            .anyMatch(
                                    msg ->
                                            msg.contains(CoreOptions.BUCKET_KEY.key())
                                                    && msg.contains(existingTable.name())),
                    "Expected skipped option key and table name in INFO logs: " + messages);
            for (String msg : messages) {
                Assertions.assertFalse(
                        msg.contains(sentinelDynamicValue),
                        "Dynamic write-prop value must not appear in logs: " + msg);
                Assertions.assertFalse(
                        msg.contains(sentinelSkippedValue),
                        "Skipped write-prop value must not appear in logs: " + msg);
                Assertions.assertFalse(
                        msg.contains("parquet"),
                        "Dynamic file.format value must not appear in logs: " + msg);
            }
        } finally {
            logger.removeAppender(appender);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void testDynamicWritePropsTakeEffectBeforeAndAfterReopenWithoutAlteringMetastore(
            @TempDir Path tempDir) throws Exception {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "dynamic_reopen_write_table");
        CatalogTable catalogTable = createCatalogTable(tablePath);

        Map<String, String> createProps = new HashMap<>();
        createProps.put(CoreOptions.BUCKET.key(), "2");
        createProps.put(CoreOptions.FILE_FORMAT.key(), "orc");
        createAndLoadTable(warehouse, tablePath, catalogTable, createProps);

        Map<String, String> runtimeWriteProps = new HashMap<>();
        runtimeWriteProps.put(CoreOptions.FILE_FORMAT.key(), "parquet");
        runtimeWriteProps.put(CoreOptions.BUCKET.key(), "8");

        ReadonlyConfig sinkConfig = buildSinkConfig(warehouse, tablePath, runtimeWriteProps);
        PaimonSink sink = new PaimonSink(sinkConfig, catalogTable);
        JobContext jobContext = new JobContext(1L);
        jobContext.setJobMode(JobMode.BATCH);
        sink.setJobContext(jobContext);

        SinkAggregatedCommitter<PaimonCommitInfo, PaimonAggregatedCommitInfo> committer =
                sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
        PaimonSinkWriter writer = sink.createWriter(noopWriterContext());
        try {
            // Write and commit before planned schema-change reopen
            writer.write(new SeaTunnelRow(new Object[] {1L, "before-reopen"}));
            Optional<PaimonCommitInfo> commit1 = writer.prepareCommit(1L);
            Assertions.assertTrue(commit1.isPresent());
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(commit1.get()))));

            FileStoreTable persistedAfterFirst = loadPersistedTable(sinkConfig, tablePath);
            Assertions.assertEquals(
                    "orc", persistedAfterFirst.options().get(CoreOptions.FILE_FORMAT.key()));
            Assertions.assertEquals(2, persistedAfterFirst.coreOptions().bucket());
            long snapshot1 = persistedAfterFirst.snapshotManager().latestSnapshotId();
            List<String> snapshot1Formats = deltaFileFormats(persistedAfterFirst, snapshot1);
            Assertions.assertFalse(snapshot1Formats.isEmpty());
            Assertions.assertTrue(
                    snapshot1Formats.stream().allMatch("parquet"::equalsIgnoreCase),
                    "Expected parquet files before reopen, got: " + snapshot1Formats);

            // Trigger planned reload via schema change (PaimonSinkWriter#reOpenTableWrite)
            writer.applySchemaChange(
                    AlterTableAddColumnEvent.add(
                            catalogTable.getTableId(),
                            PhysicalColumn.of(
                                    "note", BasicType.STRING_TYPE, 64L, true, null, "note")));
            writer.write(new SeaTunnelRow(new Object[] {2L, "after-reopen", "ok"}));
            Optional<PaimonCommitInfo> commit2 = writer.prepareCommit(2L);
            Assertions.assertTrue(commit2.isPresent());
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(commit2.get()))));

            FileStoreTable persistedAfterReopen = loadPersistedTable(sinkConfig, tablePath);
            Assertions.assertEquals(
                    "orc", persistedAfterReopen.options().get(CoreOptions.FILE_FORMAT.key()));
            Assertions.assertEquals(2, persistedAfterReopen.coreOptions().bucket());
            long snapshot2 = persistedAfterReopen.snapshotManager().latestSnapshotId();
            Assertions.assertTrue(snapshot2 > snapshot1);
            List<String> snapshot2Formats = deltaFileFormats(persistedAfterReopen, snapshot2);
            Assertions.assertFalse(snapshot2Formats.isEmpty());
            Assertions.assertTrue(
                    snapshot2Formats.stream().allMatch("parquet"::equalsIgnoreCase),
                    "Expected parquet files after reopen, got: " + snapshot2Formats);

            Map<Long, String> rows = new HashMap<>();
            ReadBuilder readBuilder = persistedAfterReopen.newReadBuilder();
            try (RecordReader<InternalRow> reader =
                    readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
                reader.forEachRemaining(
                        row ->
                                rows.put(
                                        row.getLong(0),
                                        row.getString(1).toString()
                                                + "|"
                                                + (row.isNullAt(2)
                                                        ? "null"
                                                        : row.getString(2).toString())));
            }
            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals("before-reopen|null", rows.get(1L));
            Assertions.assertEquals("after-reopen|ok", rows.get(2L));
        } finally {
            writer.close();
            committer.close();
        }
    }

    private static FileStoreTable loadPersistedTable(
            ReadonlyConfig sinkConfig, TablePath tablePath) {
        try (PaimonCatalog catalog = PaimonCatalog.loadPaimonCatalog(sinkConfig)) {
            catalog.open();
            return (FileStoreTable) catalog.getPaimonTable(tablePath);
        }
    }

    private static List<String> deltaFileFormats(FileStoreTable table, long snapshotId) {
        return table.newSnapshotReader().withMode(ScanMode.DELTA).withSnapshot(snapshotId).read()
                .dataSplits().stream()
                .flatMap(split -> split.dataFiles().stream())
                .map(DataFileMeta::fileFormat)
                .collect(Collectors.toList());
    }

    private static FileStoreTable createAndLoadTable(
            String warehouse,
            TablePath tablePath,
            CatalogTable catalogTable,
            Map<String, String> createProps) {
        try (PaimonCatalog catalog =
                PaimonCatalog.loadPaimonCatalog(
                        buildSinkConfig(warehouse, tablePath, createProps))) {
            catalog.open();
            catalog.createDatabase(tablePath, true);
            catalog.createTable(tablePath, catalogTable, false);
            return (FileStoreTable) catalog.getPaimonTable(tablePath);
        }
    }

    private static void assertPrimaryKeyRuntimeOptions(FileStoreTable table) {
        Assertions.assertEquals("128mb", table.options().get(CoreOptions.WRITE_BUFFER_SIZE.key()));
        Assertions.assertEquals(2, table.coreOptions().snapshotNumRetainMin());
        Assertions.assertEquals(5, table.coreOptions().snapshotNumRetainMax());
        Assertions.assertEquals(
                "10", table.options().get(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key()));
        Assertions.assertFalse(table.coreOptions().commitForceCompact());
        Assertions.assertEquals("v1", table.options().get("custom.future.dynamic.option"));
        // Immutable / changelog-producer options on the existing table must stay untouched
        Assertions.assertEquals(4, table.coreOptions().bucket());
        Assertions.assertEquals(
                CoreOptions.ChangelogProducer.NONE, table.coreOptions().changelogProducer());
        Assertions.assertFalse(table.options().containsKey(PaimonSinkOptions.CHANGELOG_TMP_PATH));
    }

    private static ReadonlyConfig buildSinkConfig(
            String warehouse, TablePath tablePath, Map<String, String> writeProps) {
        Map<String, Object> config = new HashMap<>();
        config.put(PaimonSinkOptions.WAREHOUSE.key(), warehouse);
        config.put(PaimonSinkOptions.DATABASE.key(), tablePath.getDatabaseName());
        config.put(PaimonSinkOptions.TABLE.key(), tablePath.getTableName());
        config.put(PaimonSinkOptions.WRITE_PROPS.key(), writeProps);
        return ReadonlyConfig.fromMap(config);
    }

    private static CatalogTable createCatalogTable(TablePath tablePath) {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 8L, false, null, "pk"))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 64L, true, null, "name"))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("paimon_catalog", tablePath),
                tableSchema,
                Collections.emptyMap(),
                new ArrayList<>(),
                "test table");
    }

    private static SinkWriter.Context noopWriterContext() {
        return new SinkWriter.Context() {
            @Override
            public int getIndexOfSubtask() {
                return 0;
            }

            @Override
            public MetricsContext getMetricsContext() {
                return null;
            }

            @Override
            public EventListener getEventListener() {
                return null;
            }
        };
    }
}
