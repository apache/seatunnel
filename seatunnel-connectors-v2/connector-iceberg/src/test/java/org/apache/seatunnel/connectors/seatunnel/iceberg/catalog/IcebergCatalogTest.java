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

package org.apache.seatunnel.connectors.seatunnel.iceberg.catalog;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCatalogType;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.SourceTableConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.IcebergSource;
import org.apache.seatunnel.connectors.seatunnel.iceberg.source.reader.IcebergFileScanTaskReader;

import org.apache.avro.file.DataFileConstants;
import org.apache.avro.file.DataFileWriter;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import static org.apache.seatunnel.api.table.type.LocalTimeType.LOCAL_DATE_TIME_TYPE;
import static org.apache.seatunnel.api.table.type.LocalTimeType.LOCAL_DATE_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCatalogType.HADOOP;

@DisabledOnOs(OS.WINDOWS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class IcebergCatalogTest {
    private static final String CATALOG_NAME = "seatunnel";
    private static final IcebergCatalogType CATALOG_TYPE = HADOOP;
    private static final String CATALOG_DIR = "/tmp/seatunnel/iceberg/hadoop-test/";
    private static final String WAREHOUSE = "file://" + CATALOG_DIR;

    private static IcebergCatalog icebergCatalog;

    private static String databaseName = "default";
    private static String tableName = "tbl6";

    private TablePath tablePath = TablePath.of(databaseName, null, tableName);
    private TableIdentifier tableIdentifier =
            TableIdentifier.of(CATALOG_NAME, databaseName, null, tableName);

    @BeforeAll
    static void setUpBeforeClass() throws Exception {
        Map<String, Object> configs = new HashMap<>();
        // build catalog props
        Map<String, Object> catalogProps = new HashMap<>();
        catalogProps.put("type", CATALOG_TYPE.getType());
        catalogProps.put("warehouse", WAREHOUSE);
        configs.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), CATALOG_NAME);
        configs.put(IcebergCommonOptions.CATALOG_PROPS.key(), catalogProps);
        configs.put(IcebergSinkOptions.TABLE_DEFAULT_PARTITION_KEYS.key(), "dt_col");
        // hadoop config directory
        configs.put(IcebergCommonOptions.HADOOP_CONF_PATH_PROP.key(), "/tmp/hadoop/conf");
        // hadoop kerberos config
        //        configs.put(CommonConfig.KERBEROS_PRINCIPAL.key(), "hive/xxxx@xxxx.COM");
        //        configs.put(
        //                CommonConfig.KERBEROS_KEYTAB_PATH.key(),
        // "/tmp/hadoop/conf/hive.service.keytab");
        //        configs.put(CommonConfig.KRB5_PATH.key(), "/tmp/hadoop/conf/krb5.conf");
        icebergCatalog = new IcebergCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(configs));
        icebergCatalog.open();
    }

    @AfterAll
    static void tearDownAfterClass() throws Exception {
        icebergCatalog.close();
    }

    @Test
    @Order(1)
    void getDefaultDatabase() {
        Assertions.assertEquals(icebergCatalog.getDefaultDatabase(), databaseName);
    }

    @Test
    @Order(2)
    void createTable() {
        CatalogTable catalogTable = buildAllTypesTable(tableIdentifier);
        icebergCatalog.createTable(tablePath, catalogTable, true);
        Assertions.assertTrue(icebergCatalog.tableExists(tablePath));
    }

    @Test
    @Order(3)
    void databaseExists() {
        Assertions.assertTrue(icebergCatalog.databaseExists(databaseName));
        Assertions.assertFalse(icebergCatalog.databaseExists("sssss"));
    }

    @Test
    @Order(4)
    void listDatabases() {
        icebergCatalog.listDatabases().forEach(System.out::println);
        Assertions.assertTrue(icebergCatalog.listDatabases().contains(databaseName));
    }

    @Test
    @Order(5)
    void listTables() {
        Assertions.assertTrue(icebergCatalog.listTables(databaseName).contains(tableName));
    }

    @Test
    @Order(6)
    void tableExists() {
        Assertions.assertTrue(icebergCatalog.tableExists(tablePath));
        Assertions.assertFalse(icebergCatalog.tableExists(TablePath.of(databaseName, "ssssss")));
    }

    @Test
    @Order(7)
    void getTable() {
        CatalogTable table = icebergCatalog.getTable(tablePath);
        CatalogTable templateTable = buildAllTypesTable(tableIdentifier);
        Assertions.assertEquals(table.toString(), templateTable.toString());
    }

    @Test
    @Order(8)
    void executeDeleteSQL() {
        CatalogTable table = icebergCatalog.getTable(tablePath);
        icebergCatalog.executeSql(
                tablePath,
                "DELETE FROM "
                        + tablePath.getFullName()
                        + " WHERE id > 1 and timestamp_col = '2024-01-01 01:01:01.999'");
    }

    @Test
    @Order(9)
    void dropTable() {
        icebergCatalog.dropTable(tablePath, false);
        Assertions.assertFalse(icebergCatalog.tableExists(tablePath));
    }

    @Test
    void exposesOnlyExplicitlySelectedV3RowLineageColumns() throws Exception {
        Schema icebergSchema =
                new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        Namespace namespace = Namespace.of("lineage");
        try (InMemoryCatalog catalog = new InMemoryCatalog()) {
            catalog.initialize("lineage", Map.of("warehouse", "memory://iceberg-lineage-tests"));
            catalog.createNamespace(namespace);
            Table v3 =
                    catalog.createTable(
                            org.apache.iceberg.catalog.TableIdentifier.of(namespace, "events"),
                            icebergSchema,
                            PartitionSpec.unpartitioned(),
                            Map.of("format-version", "3"));
            Table v2 =
                    catalog.createTable(
                            org.apache.iceberg.catalog.TableIdentifier.of(namespace, "legacy"),
                            icebergSchema,
                            PartitionSpec.unpartitioned(),
                            Map.of("format-version", "2"));

            Assertions.assertArrayEquals(
                    new String[] {"id"}, sourceSchema(v3, "select * from table").getFieldNames());
            Assertions.assertArrayEquals(
                    new String[] {"id"}, sourceSchema(v2, null).getFieldNames());
            TableSchema projected =
                    sourceSchema(v3, "select _last_updated_sequence_number from table");
            Assertions.assertArrayEquals(
                    new String[] {"_last_updated_sequence_number"}, projected.getFieldNames());
            Assertions.assertEquals(
                    BasicType.LONG_TYPE, projected.getColumns().get(0).getDataType());
            Assertions.assertEquals(
                    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.isOptional(),
                    projected.getColumns().get(0).isNullable());
            Assertions.assertThrows(
                    IcebergConnectorException.class,
                    () -> sourceSchema(v2, "select _row_id from table"));

            ReadonlyConfig config =
                    Mockito.spy(
                            ReadonlyConfig.fromMap(
                                    Map.of(
                                            IcebergCommonOptions.KEY_NAMESPACE.key(),
                                            "lineage",
                                            IcebergSourceOptions.KEY_TABLE_LIST.key(),
                                            List.of(
                                                    Map.of(
                                                            "table",
                                                            "events",
                                                            "query",
                                                            "select id, _row_id from table"),
                                                    Map.of(
                                                            "table",
                                                            "other.events",
                                                            "query",
                                                            "select id, _last_updated_sequence_number from table")))));
            List<SourceTableConfig> tables = config.get(IcebergSourceOptions.KEY_TABLE_LIST);
            tables.get(0).setNamespace("original");
            Mockito.doReturn(tables).when(config).get(IcebergSourceOptions.KEY_TABLE_LIST);
            IcebergCatalog multiTableCatalog = new IcebergCatalog(CATALOG_NAME, config);
            Assertions.assertArrayEquals(
                    new String[] {"id", "_row_id"},
                    multiTableCatalog
                            .toCatalogTable(v3, TablePath.of("lineage", "events"))
                            .getTableSchema()
                            .getFieldNames());
            Assertions.assertArrayEquals(
                    new String[] {"id", "_last_updated_sequence_number"},
                    multiTableCatalog
                            .toCatalogTable(v3, TablePath.of("other", "events"))
                            .getTableSchema()
                            .getFieldNames());
            Assertions.assertEquals("original", tables.get(0).getNamespace());
            Assertions.assertNull(tables.get(1).getNamespace());
        }
    }

    @Test
    void readsInheritedRowIdsFromNonzeroAvroSplit(@TempDir Path warehouse) throws Exception {
        Table table = newLineageTable(warehouse, "3");
        Path file = warehouse.resolve("two-blocks.avro");
        var avroSchema = AvroSchemaUtil.convert(table.schema(), "lineage");
        long secondBlock;
        try (var writer = new DataFileWriter<>(new GenericDatumWriter<GenericData.Record>())) {
            writer.create(avroSchema, file.toFile());
            appendAvroId(writer, avroSchema, 100L);
            appendAvroId(writer, avroSchema, 101L);
            // Avro seeks from the start of the sync marker preceding the selected block.
            secondBlock = writer.sync() - DataFileConstants.SYNC_SIZE;
            appendAvroId(writer, avroSchema, 102L);
            appendAvroId(writer, avroSchema, 103L);
        }
        DataFile dataFile =
                DataFiles.builder(table.spec())
                        .withPath(file.toUri().toString())
                        .withFormat(FileFormat.AVRO)
                        .withFileSizeInBytes(Files.size(file))
                        .withRecordCount(4)
                        .build();
        table.newAppend().appendFile(dataFile).commit();

        FileScanTask fileTask = scanTasks(table, table.currentSnapshot().snapshotId()).get(0);
        Assertions.assertEquals(0L, fileTask.file().firstRowId());
        // Plan a split small enough to start at this file's second sync marker.
        List<FileScanTask> splits = new ArrayList<>();
        fileTask.split(secondBlock).forEach(splits::add);
        FileScanTask split =
                splits.stream()
                        .filter(task -> task.start() == secondBlock)
                        .findFirst()
                        .orElseThrow();
        List<Record> rows = readLineage(table, split);
        Assertions.assertEquals(List.of(102L, 103L), columnValues(rows, "id"));
        Assertions.assertEquals(List.of(2L, 3L), columnValues(rows, "_row_id"));
        Assertions.assertEquals(
                List.of(1L, 1L), columnValues(rows, "_last_updated_sequence_number"));
    }

    @Test
    void rewrittenParquetKeepsStoredSequenceAndInheritsDataSequence(@TempDir Path warehouse)
            throws Exception {
        Table table = newLineageTable(warehouse, "3");
        Schema schema = table.schema();
        table.newAppend()
                .appendFile(writeLineageFile(table, schema, FileFormat.AVRO, 0, new long[] {100}))
                .commit();
        DataFile original =
                writeLineageFile(
                        table, schema, FileFormat.PARQUET, 1, new long[] {201}, new long[] {202});
        table.newAppend().appendFile(original).commit();
        DataFile rewritten =
                writeLineageFile(
                        table,
                        MetadataColumns.schemaWithRowLineage(schema),
                        FileFormat.PARQUET,
                        2,
                        new long[] {201, 1, 1},
                        new long[] {202, 2});
        table.newRewrite().rewriteFiles(Set.of(original), Set.of(rewritten), 2).commit();

        FileScanTask task =
                scanTasks(table, table.currentSnapshot().snapshotId()).stream()
                        .filter(candidate -> candidate.file().format() == FileFormat.PARQUET)
                        .findFirst()
                        .orElseThrow();
        Assertions.assertEquals(3L, task.file().fileSequenceNumber());
        Assertions.assertEquals(2L, task.file().dataSequenceNumber());
        List<Record> rows = readLineage(table, task);
        Assertions.assertEquals(List.of(201L, 202L), columnValues(rows, "id"));
        Assertions.assertEquals(List.of(1L, 2L), columnValues(rows, "_row_id"));
        Assertions.assertEquals(
                List.of(1L, 2L), columnValues(rows, "_last_updated_sequence_number"));
        List<Record> sequences =
                readRows(table, task, new Schema(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER));
        Assertions.assertEquals(
                List.of(1L, 2L), columnValues(sequences, "_last_updated_sequence_number"));
    }

    @Test
    void retainedPreV3SnapshotHasNullLineage(@TempDir Path warehouse) throws Exception {
        Table table = newLineageTable(warehouse, "2");
        table.newAppend()
                .appendFile(
                        writeLineageFile(
                                table, table.schema(), FileFormat.AVRO, 0, new long[] {101}))
                .commit();
        table.newAppend()
                .appendFile(
                        writeLineageFile(
                                table, table.schema(), FileFormat.PARQUET, 1, new long[] {202}))
                .commit();
        long preV3Snapshot = table.currentSnapshot().snapshotId();
        table.updateProperties().set("format-version", "3").commit();
        table.newAppend()
                .appendFile(
                        writeLineageFile(
                                table, table.schema(), FileFormat.AVRO, 2, new long[] {303}))
                .commit();
        Assertions.assertNotEquals(preV3Snapshot, table.currentSnapshot().snapshotId());

        List<FileScanTask> tasks = scanTasks(table, preV3Snapshot);
        Assertions.assertEquals(2, tasks.size());
        for (FileScanTask task : tasks) {
            Assertions.assertNull(task.file().firstRowId());
            boolean avro = task.file().format() == FileFormat.AVRO;
            long expectedSequence = avro ? 1L : 2L;
            Assertions.assertEquals(expectedSequence, task.file().dataSequenceNumber());
            List<Record> rows = readLineage(table, task);
            Assertions.assertEquals(List.of(avro ? 101L : 202L), columnValues(rows, "id"));
            Assertions.assertNull(rows.get(0).getField("_row_id"));
            Assertions.assertNull(rows.get(0).getField("_last_updated_sequence_number"));

            Schema sequenceOnly = new Schema(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER);
            List<Record> sequences = readRows(table, task, sequenceOnly);
            Assertions.assertEquals(1, sequences.size());
            Assertions.assertNull(sequences.get(0).getField("_last_updated_sequence_number"));
        }
    }

    @Test
    void readsPhysicalLineageNames(@TempDir Path warehouse) throws Exception {
        Table table = newLineageTable(warehouse, "2");
        table.updateSchema()
                .addColumn("_row_id", Types.LongType.get())
                .addColumn("_last_updated_sequence_number", Types.LongType.get())
                .commit();
        table.newAppend()
                .appendFile(
                        writeLineageFile(
                                table,
                                table.schema(),
                                FileFormat.AVRO,
                                0,
                                new long[] {101, 41, 71}))
                .appendFile(
                        writeLineageFile(
                                table,
                                table.schema(),
                                FileFormat.PARQUET,
                                1,
                                new long[] {202, 42, 72}))
                .commit();

        TableSchema selected =
                sourceSchema(table, "select _row_id, _last_updated_sequence_number from table");
        Assertions.assertArrayEquals(
                new String[] {"_row_id", "_last_updated_sequence_number"},
                selected.getFieldNames());
        Schema projection = table.schema().select(selected.getFieldNames());
        List<FileScanTask> tasks = scanTasks(table, table.currentSnapshot().snapshotId());
        Assertions.assertEquals(2, tasks.size());
        for (FileScanTask task : tasks) {
            boolean avro = task.file().format() == FileFormat.AVRO;
            List<Record> rows = readRows(table, task, projection);
            Assertions.assertEquals(List.of(avro ? 41L : 42L), columnValues(rows, "_row_id"));
            Assertions.assertEquals(
                    List.of(avro ? 71L : 72L), columnValues(rows, "_last_updated_sequence_number"));
        }
    }

    @Test
    void sourceRejectsOrcFileWhenLineageIsProjected(@TempDir Path warehouse) throws Exception {
        Table table = newLineageTable(warehouse, "3");
        table.newAppend()
                .appendFile(
                        writeLineageFile(
                                table, table.schema(), FileFormat.ORC, 0, new long[] {100}))
                .commit();
        FileScanTask task = scanTasks(table, table.currentSnapshot().snapshotId()).get(0);
        IcebergConnectorException unsupported =
                Assertions.assertThrows(
                        IcebergConnectorException.class, () -> readLineage(table, task));
        Assertions.assertTrue(unsupported.getMessage().contains("unavailable for ORC data files"));
    }

    @Test
    void sourceRejectsExplicitSchemaAndStreamingForLineage(@TempDir Path warehouse)
            throws Exception {
        Namespace namespace = Namespace.of("lineage");
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), "lineage");
        config.put(
                IcebergCommonOptions.CATALOG_PROPS.key(),
                Map.of("type", "hadoop", "warehouse", warehouse.toUri().toString()));
        config.put(IcebergCommonOptions.KEY_NAMESPACE.key(), "lineage");
        config.put(IcebergCommonOptions.KEY_TABLE.key(), "events");
        config.put(IcebergSourceOptions.QUERY.key(), "select id, _row_id from table");
        CatalogTable projection;
        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(namespace);
            Table table =
                    catalog.createTable(
                            org.apache.iceberg.catalog.TableIdentifier.of(namespace, "events"),
                            lineageSchema(),
                            PartitionSpec.unpartitioned(),
                            Map.of("format-version", "3"));
            projection =
                    new IcebergCatalog("lineage", ReadonlyConfig.fromMap(config))
                            .toCatalogTable(table, TablePath.of("lineage", "events"));
        }
        IcebergSource source =
                new IcebergSource(
                        new IcebergSourceConfig(ReadonlyConfig.fromMap(config)),
                        List.of(projection));
        source.setJobContext(new JobContext().setJobMode(JobMode.BATCH));
        IcebergConnectorException streaming =
                Assertions.assertThrows(
                        IcebergConnectorException.class,
                        () -> source.setJobContext(new JobContext().setJobMode(JobMode.STREAMING)));
        Assertions.assertTrue(streaming.getMessage().contains("requires a batch job"));

        config.put(
                ConnectorCommonOptions.SCHEMA.key(),
                Map.of("fields", Map.of("id", "bigint", "_row_id", "bigint")));
        IcebergConnectorException explicit =
                Assertions.assertThrows(
                        IcebergConnectorException.class,
                        () ->
                                new IcebergSource(
                                        new IcebergSourceConfig(ReadonlyConfig.fromMap(config)),
                                        List.of(projection)));
        Assertions.assertTrue(explicit.getMessage().contains("an inferred schema"));
    }

    private static Schema lineageSchema() {
        return new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    }

    private static Table newLineageTable(Path warehouse, String version) {
        return new HadoopTables(new Configuration())
                .create(
                        lineageSchema(),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Map.of("format-version", version),
                        warehouse.resolve("events").toUri().toString());
    }

    private static void appendAvroId(
            DataFileWriter<GenericData.Record> writer, org.apache.avro.Schema schema, long id)
            throws IOException {
        var row = new GenericData.Record(schema);
        row.put("id", id);
        writer.append(row);
    }

    private static DataFile writeLineageFile(
            Table table, Schema schema, FileFormat format, int fileNumber, long[]... rows)
            throws IOException {
        var output = OutputFileFactory.builderFor(table, 0, fileNumber).format(format).build();
        var writer =
                new GenericAppenderFactory(schema)
                        .newDataWriter(output.newOutputFile(), format, null);
        try (writer) {
            for (long[] values : rows) {
                GenericRecord row = GenericRecord.create(schema);
                for (int column = 0; column < values.length; column++) {
                    row.set(column, values[column]);
                }
                writer.write(row);
            }
        }
        return writer.toDataFile();
    }

    private static List<FileScanTask> scanTasks(Table table, long snapshot) throws IOException {
        List<FileScanTask> tasks = new ArrayList<>();
        try (CloseableIterable<FileScanTask> planned =
                table.newScan().useSnapshot(snapshot).planFiles()) {
            planned.forEach(tasks::add);
        }
        return tasks;
    }

    private static List<Record> readLineage(Table table, FileScanTask task) throws IOException {
        return readRows(table, task, MetadataColumns.schemaWithRowLineage(table.schema()));
    }

    private static List<Record> readRows(Table table, FileScanTask task, Schema projection)
            throws IOException {
        try (IcebergFileScanTaskReader reader =
                        IcebergFileScanTaskReader.builder()
                                .fileIO(new HadoopFileIO(new Configuration()))
                                .tableSchema(table.schema())
                                .projectedSchema(projection)
                                .build();
                CloseableIterator<Record> records = reader.open(task)) {
            List<Record> rows = new ArrayList<>();
            records.forEachRemaining(rows::add);
            return rows;
        }
    }

    private static List<Object> columnValues(List<Record> rows, String name) {
        return rows.stream().map(row -> row.getField(name)).collect(Collectors.toList());
    }

    private TableSchema sourceSchema(Table table, String query) {
        Map<String, Object> config = new HashMap<>();
        config.put(IcebergCommonOptions.KEY_TABLE.key(), "events");
        if (query != null) {
            config.put(IcebergSourceOptions.QUERY.key(), query);
        }
        return new IcebergCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(config))
                .toCatalogTable(table, TablePath.of("lineage", "events"))
                .getTableSchema();
    }

    CatalogTable buildAllTypesTable(TableIdentifier tableIdentifier) {
        TableSchema.Builder builder = TableSchema.builder();
        builder.column(
                PhysicalColumn.of(
                        "id", BasicType.INT_TYPE, (Long) null, false, null, "id comment"));
        builder.column(
                PhysicalColumn.of(
                        "boolean_col", BasicType.BOOLEAN_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of(
                        "integer_col", BasicType.INT_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of("long_col", BasicType.LONG_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of(
                        "float_col", BasicType.FLOAT_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of(
                        "double_col", BasicType.DOUBLE_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of("date_col", LOCAL_DATE_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of(
                        "timestamp_col", LOCAL_DATE_TIME_TYPE, (Long) null, true, null, null));
        builder.column(PhysicalColumn.of("string_col", STRING_TYPE, (Long) null, true, null, null));
        builder.column(
                PhysicalColumn.of(
                        "binary_col",
                        PrimitiveByteArrayType.INSTANCE,
                        (Long) null,
                        true,
                        null,
                        null));
        builder.column(
                PhysicalColumn.of(
                        "decimal_col", new DecimalType(38, 18), (Long) null, true, null, null));
        builder.column(PhysicalColumn.of("dt_col", STRING_TYPE, (Long) null, true, null, null));
        builder.primaryKey(
                PrimaryKey.of(
                        tableIdentifier.getTableName() + "_pk", Collections.singletonList("id")));

        TableSchema schema = builder.build();
        HashMap<String, String> options = new HashMap<>();
        options.put("write.parquet.compression-codec", "zstd");
        options.put("comment", "test");
        return CatalogTable.of(
                tableIdentifier, schema, options, Collections.singletonList("dt_col"), "test");
    }
}
