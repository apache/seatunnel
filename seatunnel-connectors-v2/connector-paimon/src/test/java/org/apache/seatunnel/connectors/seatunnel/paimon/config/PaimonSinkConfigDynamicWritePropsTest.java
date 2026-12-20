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
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FileStoreTable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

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
