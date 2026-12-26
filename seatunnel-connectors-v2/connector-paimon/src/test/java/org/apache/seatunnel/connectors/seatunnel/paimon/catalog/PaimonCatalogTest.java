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

package org.apache.seatunnel.connectors.seatunnel.paimon.catalog;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SaveModeHandler;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.TableNotExistException;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Slf4j
public class PaimonCatalogTest {

    private PaimonCatalog paimonCatalog;
    private TableSchema.Builder schemaBuilder;
    private final String CATALOG_NAME = "paimon_catalog";
    private final String DATABASE_NAME = "default";
    private final String TABLE_NAME = "test_table";

    @BeforeEach
    public void before() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "-1");
        writeProps.put("bucket-key", "c_string");
        properties.put("paimon.table.write-props", writeProps);
        ReadonlyConfig config = ReadonlyConfig.fromMap(properties);
        paimonCatalog = new PaimonCatalog(CATALOG_NAME, config);
        paimonCatalog.open();
        paimonCatalog.createDatabase(TablePath.of(DATABASE_NAME, TABLE_NAME), false);
        this.schemaBuilder =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "c_map",
                                        new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .column(
                                PhysicalColumn.of(
                                        "c_array",
                                        ArrayType.STRING_ARRAY_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_array"))
                        .column(
                                PhysicalColumn.of(
                                        "c_string",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_string"))
                        .column(
                                PhysicalColumn.of(
                                        "c_boolean",
                                        BasicType.BOOLEAN_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_boolean"))
                        .column(
                                PhysicalColumn.of(
                                        "c_tinyint",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_tinyint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_smallint",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_smallint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_int",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_int"))
                        .column(
                                PhysicalColumn.of(
                                        "c_bigint",
                                        BasicType.LONG_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_bigint"))
                        .column(
                                PhysicalColumn.of(
                                        "c_float",
                                        BasicType.FLOAT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_float"))
                        .column(
                                PhysicalColumn.of(
                                        "c_double",
                                        BasicType.DOUBLE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_double"))
                        .column(
                                PhysicalColumn.of(
                                        "c_decimal",
                                        new DecimalType(10, 2),
                                        (Long) null,
                                        false,
                                        null,
                                        "c_decimal"))
                        .column(
                                PhysicalColumn.of(
                                        "c_bytes",
                                        BasicType.BYTE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_bytes"))
                        .column(
                                PhysicalColumn.of(
                                        "c_date",
                                        LocalTimeType.LOCAL_DATE_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_date"))
                        .column(
                                PhysicalColumn.of(
                                        "c_timestamp",
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_timestamp"))
                        .column(
                                PhysicalColumn.of(
                                        "c_time",
                                        LocalTimeType.LOCAL_TIME_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        "c_time"));
    }

    @Test
    public void primaryDataTypeError() {
        TableSchema tableSchema =
                schemaBuilder
                        .primaryKey(
                                PrimaryKey.of("pk", Arrays.asList("c_map", "c_array", "c_string")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> {
                    try {
                        paimonCatalog.createTable(
                                TablePath.of("default.default.default"), catalogTable, true);
                    } catch (Exception e) {
                        Assertions.assertTrue(
                                e.getMessage()
                                        .contains(
                                                PaimonConnectorErrorCode
                                                        .UNSUPPORTED_PRIMARY_DATATYPE
                                                        .getCode()));
                        throw e;
                    }
                });
    }

    @Test
    public void bucketKeyError() {
        TableSchema tableSchema =
                schemaBuilder
                        .primaryKey(PrimaryKey.of("pk", Arrays.asList("c_string", "c_bigint")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> {
                    try {
                        paimonCatalog.createTable(
                                TablePath.of("default.default.default"), catalogTable, false);
                    } catch (Exception e) {
                        Assertions.assertTrue(
                                e.getMessage()
                                        .contains(
                                                PaimonConnectorErrorCode
                                                        .WRITE_PROPS_BUCKET_KEY_ERROR
                                                        .getCode()));
                        throw e;
                    }
                });
    }

    @Test
    public void alterTableShouldRespectIgnoreIfNotExists() {
        Identifier identifier = Identifier.create(DATABASE_NAME, "missing_table");
        SchemaChange change = SchemaChange.addColumn("new_column", DataTypes.STRING());

        Assertions.assertThrows(
                TableNotExistException.class,
                () -> paimonCatalog.alterTable(identifier, change, false));
        Assertions.assertDoesNotThrow(() -> paimonCatalog.alterTable(identifier, change, true));

        Assertions.assertThrows(
                TableNotExistException.class,
                () ->
                        paimonCatalog.alterTable(
                                identifier, Collections.singletonList(change), false));
        Assertions.assertDoesNotThrow(
                () ->
                        paimonCatalog.alterTable(
                                identifier, Collections.singletonList(change), true));
    }

    @Test
    public void truncateTableShouldUseOverwriteCommitAndPreserveMetadata(@TempDir Path tempDir)
            throws Exception {
        String db = "truncate_db";
        String tbl = "truncate_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl)) {
            catalog.open();
            catalog.createDatabase(tablePath, false);

            TableSchema schema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "id",
                                            BasicType.LONG_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "name",
                                            BasicType.STRING_TYPE,
                                            (Long) null,
                                            true,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                            .build();
            CatalogTable catalogTable =
                    CatalogTable.of(
                            TableIdentifier.of(CATALOG_NAME, db, tbl),
                            schema,
                            new HashMap<>(),
                            new ArrayList<>(),
                            "truncate test");
            catalog.createTable(tablePath, catalogTable, false);

            // Advance schema id from 0 to 1 to verify schema evolution history is preserved
            catalog.alterTable(
                    Identifier.create(db, tbl),
                    SchemaChange.addColumn("extra", DataTypes.STRING()),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Assertions.assertEquals(1L, table.schema().id());

            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    1L, BinaryString.fromString("a"), BinaryString.fromString("x")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("b"),
                                    BinaryString.fromString("y"))));
            table.createTag("v1", 1L);
            table.createBranch("feature");
            Assertions.assertEquals(2, readTableRows(table).size());

            catalog.truncateTable(tablePath, false);

            FileStoreTable afterTruncate = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Assertions.assertEquals(1L, afterTruncate.schema().id());
            Assertions.assertTrue(afterTruncate.tagManager().tagExists("v1"));
            Assertions.assertTrue(afterTruncate.branchManager().branchExists("feature"));
            Snapshot latest = afterTruncate.snapshotManager().latestSnapshot();
            Assertions.assertNotNull(latest);
            Assertions.assertEquals(2L, latest.id());
            Assertions.assertEquals(Snapshot.CommitKind.OVERWRITE, latest.commitKind());
            Assertions.assertTrue(readTableRows(afterTruncate).isEmpty());

            // Verify table remains writable after truncate
            writeBatchRows(
                    afterTruncate,
                    Collections.singletonList(
                            GenericRow.of(
                                    3L,
                                    BinaryString.fromString("c"),
                                    BinaryString.fromString("z"))));
            Assertions.assertEquals(
                    Collections.singletonMap(3L, "c"), readTableRows(afterTruncate));
        }
    }

    @Test
    public void truncateTableOnEmptyTableShouldSkipSnapshot(@TempDir Path tempDir) {
        String db = "empty_truncate_db";
        String tbl = "empty_truncate_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl)) {
            catalog.open();
            catalog.createDatabase(tablePath, false);

            TableSchema schema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "id",
                                            BasicType.LONG_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                            .build();
            CatalogTable catalogTable =
                    CatalogTable.of(
                            TableIdentifier.of(CATALOG_NAME, db, tbl),
                            schema,
                            new HashMap<>(),
                            new ArrayList<>(),
                            "empty truncate test");
            catalog.createTable(tablePath, catalogTable, false);

            catalog.truncateTable(tablePath, false);
            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Assertions.assertNull(table.snapshotManager().latestSnapshotId());
        }
    }

    @Test
    public void truncateTableShouldRespectIgnoreIfNotExists(@TempDir Path tempDir) {
        String db = "missing_truncate_db";
        TablePath missingTable = TablePath.of(db, "missing_table");
        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, "missing_table")) {
            catalog.open();
            catalog.createDatabase(missingTable, false);

            Assertions.assertThrows(
                    TableNotExistException.class, () -> catalog.truncateTable(missingTable, false));
            Assertions.assertDoesNotThrow(() -> catalog.truncateTable(missingTable, true));
        }
    }

    @Test
    public void dropDataSaveModeShouldPreserveMetadataAndWriteReplacementRows(@TempDir Path tempDir)
            throws Exception {
        String db = "save_mode_truncate_db";
        String tbl = "save_mode_truncate_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        TableSchema initialSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "name",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        CatalogTable initialCatalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, db, tbl),
                        initialSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "save mode truncate test");

        long snapshotBeforeTruncate;
        long schemaIdBeforeTruncate;
        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl)) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, initialCatalogTable, false);
            catalog.alterTable(
                    Identifier.create(db, tbl),
                    SchemaChange.addColumn("extra", DataTypes.STRING()),
                    false);

            FileStoreTable existing = (FileStoreTable) catalog.getPaimonTable(tablePath);
            schemaIdBeforeTruncate = existing.schema().id();
            Assertions.assertEquals(1L, schemaIdBeforeTruncate);

            writeBatchRows(
                    existing,
                    Arrays.asList(
                            GenericRow.of(
                                    1L, BinaryString.fromString("a"), BinaryString.fromString("x")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("b"),
                                    BinaryString.fromString("y"))));
            snapshotBeforeTruncate = existing.snapshotManager().latestSnapshotId();
            existing.createTag("before_drop_data", snapshotBeforeTruncate);
            existing.createBranch("history_branch");
        }

        TableSchema evolvedSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "name",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .column(
                                PhysicalColumn.of(
                                        "extra",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        CatalogTable sinkCatalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, db, tbl),
                        evolvedSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "save mode truncate test");

        Map<String, Object> sinkProps = new HashMap<>();
        sinkProps.put("warehouse", tempDir.toUri().toString());
        sinkProps.put("database", db);
        sinkProps.put("table", tbl);
        sinkProps.put(
                PaimonSinkOptions.SCHEMA_SAVE_MODE.key(),
                SchemaSaveMode.CREATE_SCHEMA_WHEN_NOT_EXIST);
        sinkProps.put(PaimonSinkOptions.DATA_SAVE_MODE.key(), DataSaveMode.DROP_DATA);

        PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(sinkProps), sinkCatalogTable);
        JobContext jobContext = new JobContext(1L);
        jobContext.setJobMode(JobMode.BATCH);
        sink.setJobContext(jobContext);

        SaveModeHandler saveModeHandler =
                sink.getSaveModeHandler().orElseThrow(AssertionError::new);
        try {
            saveModeHandler.open();
            saveModeHandler.handleSaveMode();
        } finally {
            saveModeHandler.close();
        }

        SinkAggregatedCommitter<PaimonCommitInfo, PaimonAggregatedCommitInfo> committer =
                sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
        PaimonSinkWriter writer =
                sink.createWriter(
                        new SinkWriter.Context() {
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
                        });
        try {
            writer.write(new SeaTunnelRow(new Object[] {10L, "replaced", "z"}));
            Optional<PaimonCommitInfo> commitInfo = writer.prepareCommit(1L);
            Assertions.assertTrue(commitInfo.isPresent());
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(commitInfo.get()))));
        } finally {
            writer.close();
            committer.close();
        }

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl)) {
            catalog.open();
            FileStoreTable afterJob = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Assertions.assertEquals(schemaIdBeforeTruncate, afterJob.schema().id());
            Assertions.assertTrue(afterJob.tagManager().tagExists("before_drop_data"));
            Assertions.assertTrue(afterJob.branchManager().branchExists("history_branch"));
            Assertions.assertNotNull(afterJob.snapshotManager().snapshot(snapshotBeforeTruncate));

            Long latestSnapshotId = afterJob.snapshotManager().latestSnapshotId();
            Assertions.assertNotNull(latestSnapshotId);
            boolean hasOverwriteCommit = false;
            for (long id = snapshotBeforeTruncate + 1; id <= latestSnapshotId; id++) {
                if (afterJob.snapshotManager().snapshot(id).commitKind()
                        == Snapshot.CommitKind.OVERWRITE) {
                    hasOverwriteCommit = true;
                    break;
                }
            }
            Assertions.assertTrue(
                    hasOverwriteCommit,
                    "Expected an OVERWRITE snapshot from DROP_DATA save-mode truncation");
            Assertions.assertEquals(
                    Collections.singletonMap(10L, "replaced"), readTableRows(afterJob));
        }
    }

    private PaimonCatalog newLocalCatalog(Path tempDir, String db, String tbl) {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", tempDir.toUri().toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", db);
        properties.put("table", tbl);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "1");
        properties.put("paimon.table.write-props", writeProps);
        return new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
    }

    private void writeBatchRows(FileStoreTable table, List<InternalRow> rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private Map<Long, String> readTableRows(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        Map<Long, String> result = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> result.put(row.getLong(0), row.getString(1).toString()));
        }
        return result;
    }

    @AfterEach
    public void after() {
        paimonCatalog.dropDatabase(TablePath.of(DATABASE_NAME, TABLE_NAME), false);
        paimonCatalog.close();
    }
}
