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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink.writer;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceReader;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceSplitGenerator;
import org.apache.seatunnel.connectors.seatunnel.paimon.utils.RowTypeConverter;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.io.IndexIncrement;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

public class PaimonWriteTest {

    private PaimonCatalog paimonCatalog;
    private TableSchema.Builder schemaBuilder;
    private final String CATALOG_NAME = "paimon_catalog";
    private final String DATABASE_NAME = "test_default";
    private final String TABLE_NAME = "test_table";
    private PaimonSinkWriter paimonSinkWriter;
    private ReadonlyConfig readonlyConfig;
    private SinkWriter.Context context;
    private final String commitUser = UUID.randomUUID().toString();

    @BeforeEach
    public void before() {

        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("write-only", "true");
        properties.put("paimon.table.write-props", writeProps);
        readonlyConfig = ReadonlyConfig.fromMap(properties);
        paimonCatalog = new PaimonCatalog(CATALOG_NAME, readonlyConfig);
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
        paimonCatalog.createTable(
                TablePath.of(DATABASE_NAME, TABLE_NAME),
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        schemaBuilder.build(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table"),
                false);

        context =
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
                };
    }

    @Test
    void testWriterStateSerializerIsRegistered() throws Exception {
        assertWriterStateRoundTrip(Collections.emptyList(), 0L);
    }

    @Test
    void testWriterStateSerializerPreservesDataFiles() throws Exception {
        CommitMessageImpl message = dataCommitMessage("partition-a", 1, "data");
        Assertions.assertFalse(message.isEmpty());
        assertWriterStateRoundTrip(Collections.singletonList(message), 42L);
    }

    @Test
    void testWriterStateSerializerPreservesCompactionFiles() throws Exception {
        CommitMessageImpl message =
                new CommitMessageImpl(
                        BinaryRow.singleColumn("partition-b"),
                        2,
                        4,
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(
                                Collections.singletonList(dataFile("before.parquet")),
                                Collections.singletonList(dataFile("after.parquet")),
                                Collections.singletonList(dataFile("compact-changelog.parquet"))));
        Assertions.assertFalse(message.isEmpty());
        assertWriterStateRoundTrip(Collections.singletonList(message), 43L);
    }

    @Test
    void testWriterStateSerializerPreservesIndexFiles() throws Exception {
        CommitMessageImpl message =
                new CommitMessageImpl(
                        BinaryRow.EMPTY_ROW,
                        0,
                        null,
                        DataIncrement.emptyIncrement(),
                        CompactIncrement.emptyIncrement(),
                        new IndexIncrement(
                                Collections.singletonList(
                                        new IndexFileMeta("hash", "new.index", 128L, 10L)),
                                Collections.singletonList(
                                        new IndexFileMeta("hash", "old.index", 64L, 5L))));
        Assertions.assertFalse(message.isEmpty());
        assertWriterStateRoundTrip(Collections.singletonList(message), 44L);
    }

    @Test
    void testWriterStateSerializerPreservesMultipleMessagesAndCheckpointBoundary()
            throws Exception {
        List<CommitMessage> messages =
                new ArrayList<>(
                        Arrays.asList(
                                dataCommitMessage("partition-a", 0, "first"),
                                dataCommitMessage("partition-a", 1, "second"),
                                dataCommitMessage("partition-b", 0, "third")));
        PaimonSinkState restored =
                assertWriterStateRoundTrip(messages, (long) Integer.MAX_VALUE + 1L);

        // Restoring a checkpoint must not share the mutable message list with the original state.
        messages.clear();
        Assertions.assertEquals(3, restored.getCommitTables().size());
        assertWriterStateRoundTrip(restored.getCommitTables(), restored.getCheckpointId());
    }

    private PaimonSinkState assertWriterStateRoundTrip(
            List<CommitMessage> messages, long checkpointId) throws Exception {
        PaimonSink sink =
                new PaimonSink(
                        readonlyConfig,
                        CatalogTable.of(
                                TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                                schemaBuilder.build(),
                                new HashMap<>(),
                                new ArrayList<>(),
                                "test table"));
        Assertions.assertTrue(sink.getWriterStateSerializer().isPresent());
        Serializer<PaimonSinkState> serializer = sink.getWriterStateSerializer().get();
        PaimonSinkState state = new PaimonSinkState(messages, "commit-user", checkpointId);
        PaimonSinkState restored = serializer.deserialize(serializer.serialize(state));
        Assertions.assertNotSame(state, restored);
        Assertions.assertEquals(state.getCommitUser(), restored.getCommitUser());
        Assertions.assertEquals(checkpointId, restored.getCheckpointId());
        Assertions.assertEquals(messages.size(), restored.getCommitTables().size());
        for (int i = 0; i < messages.size(); i++) {
            CommitMessageImpl expected = (CommitMessageImpl) messages.get(i);
            CommitMessageImpl actual = (CommitMessageImpl) restored.getCommitTables().get(i);
            Assertions.assertNotSame(expected, actual);
            Assertions.assertEquals(expected.partition(), actual.partition());
            Assertions.assertEquals(expected.bucket(), actual.bucket());
            Assertions.assertEquals(expected.totalBuckets(), actual.totalBuckets());
            Assertions.assertEquals(expected.newFilesIncrement(), actual.newFilesIncrement());
            Assertions.assertEquals(expected.compactIncrement(), actual.compactIncrement());
            Assertions.assertEquals(expected.indexIncrement(), actual.indexIncrement());
        }
        return restored;
    }

    private CommitMessageImpl dataCommitMessage(String partition, int bucket, String prefix) {
        return new CommitMessageImpl(
                BinaryRow.singleColumn(partition),
                bucket,
                4,
                new DataIncrement(
                        Collections.singletonList(dataFile(prefix + "-new.parquet")),
                        Collections.singletonList(dataFile(prefix + "-deleted.parquet")),
                        Collections.singletonList(dataFile(prefix + "-changelog.parquet"))),
                CompactIncrement.emptyIncrement());
    }

    private DataFileMeta dataFile(String name) {
        return DataFileMeta.forAppend(
                name,
                128L,
                10L,
                SimpleStats.EMPTY_STATS,
                1L,
                10L,
                0L,
                Collections.emptyList(),
                null,
                FileSource.APPEND,
                Collections.emptyList(),
                null);
    }

    @Test
    void testWaitCompaction() throws Exception {

        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.STREAMING);
        TablePath tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        paimonSinkWriter =
                new PaimonSinkWriter(
                        context,
                        readonlyConfig,
                        paimonCatalog.getTable(tablePath),
                        paimonCatalog.getPaimonTable(tablePath),
                        commitUser,
                        jobContext,
                        new PaimonSinkConfig(readonlyConfig),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
        Assertions.assertFalse(paimonSinkWriter.waitCompaction());

        jobContext.setJobMode(JobMode.BATCH);
        paimonSinkWriter =
                new PaimonSinkWriter(
                        context,
                        readonlyConfig,
                        paimonCatalog.getTable(tablePath),
                        paimonCatalog.getPaimonTable(tablePath),
                        commitUser,
                        jobContext,
                        new PaimonSinkConfig(readonlyConfig),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
        Assertions.assertTrue(paimonSinkWriter.waitCompaction());

        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("changelog-producer", "lookup");
        properties.put("paimon.table.write-props", writeProps);
        readonlyConfig = ReadonlyConfig.fromMap(properties);
        paimonSinkWriter =
                new PaimonSinkWriter(
                        context,
                        readonlyConfig,
                        paimonCatalog.getTable(tablePath),
                        paimonCatalog.getPaimonTable(tablePath),
                        commitUser,
                        jobContext,
                        new PaimonSinkConfig(readonlyConfig),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
        Assertions.assertTrue(paimonSinkWriter.waitCompaction());

        writeProps.put("changelog-producer", "full-compaction");
        readonlyConfig = ReadonlyConfig.fromMap(properties);
        paimonSinkWriter =
                new PaimonSinkWriter(
                        context,
                        readonlyConfig,
                        paimonCatalog.getTable(tablePath),
                        paimonCatalog.getPaimonTable(tablePath),
                        commitUser,
                        jobContext,
                        new PaimonSinkConfig(readonlyConfig),
                        new PaimonHadoopConfiguration(),
                        new PaimonBucketAssignerFactory());
        Assertions.assertTrue(paimonSinkWriter.waitCompaction());
    }

    @Test
    void testWriteReorderedColumnsAndRefreshMappingOnSchemaChange() throws Exception {
        String reorderedTableName = "reordered_test_table";
        TablePath reorderedTablePath = TablePath.of(DATABASE_NAME, reorderedTableName);
        TableIdentifier tableIdentifier =
                TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, reorderedTableName);

        SeaTunnelRowType targetBuyerType =
                new SeaTunnelRowType(
                        new String[] {"buyer_id", "name"},
                        new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE, BasicType.STRING_TYPE});
        TableSchema targetTableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "pk_id", BasicType.LONG_TYPE, (Long) null, false, null, ""))
                        .column(
                                PhysicalColumn.of(
                                        "first_label",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        ""))
                        .column(
                                PhysicalColumn.of(
                                        "second_label",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        ""))
                        .column(
                                PhysicalColumn.of(
                                        "buyer", targetBuyerType, (Long) null, true, null, ""))
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("pk_id")))
                        .build();
        Map<String, String> targetTableOptions = new HashMap<>();
        targetTableOptions.put("bucket", "1");
        paimonCatalog.createTable(
                reorderedTablePath,
                CatalogTable.of(
                        tableIdentifier,
                        targetTableSchema,
                        targetTableOptions,
                        Collections.emptyList(),
                        "reordered target table"),
                false);

        SeaTunnelRowType sourceBuyerType =
                new SeaTunnelRowType(
                        new String[] {"name", "buyer_id"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.LONG_TYPE});
        TableSchema sourceTableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "second_label",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        ""))
                        .column(
                                PhysicalColumn.of(
                                        "buyer", sourceBuyerType, (Long) null, true, null, ""))
                        .column(
                                PhysicalColumn.of(
                                        "first_label",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        ""))
                        .column(
                                PhysicalColumn.of(
                                        "pk_id", BasicType.LONG_TYPE, (Long) null, false, null, ""))
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("pk_id")))
                        .build();
        CatalogTable sourceCatalogTable =
                CatalogTable.of(
                        tableIdentifier,
                        sourceTableSchema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "reordered source table");

        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", "/tmp/paimon");
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", reorderedTableName);
        ReadonlyConfig sinkConfig = ReadonlyConfig.fromMap(properties);
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.BATCH);

        FileStoreTable paimonTable =
                (FileStoreTable) paimonCatalog.getPaimonTable(reorderedTablePath);
        PaimonHadoopConfiguration hadoopConfig = new PaimonHadoopConfiguration();
        PaimonSinkWriter writer =
                new PaimonSinkWriter(
                        context,
                        sinkConfig,
                        sourceCatalogTable,
                        paimonTable,
                        commitUser,
                        jobContext,
                        new PaimonSinkConfig(sinkConfig),
                        hadoopConfig,
                        new PaimonBucketAssignerFactory());
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(paimonTable, hadoopConfig);
        try {
            writer.write(
                    new SeaTunnelRow(
                            new Object[] {
                                "second-1",
                                new SeaTunnelRow(new Object[] {"Alice", 1001L}),
                                "first-1",
                                1L
                            }));
            writer.write(new SeaTunnelRow(new Object[] {"second-2", null, "first-2", 2L}));
            Optional<PaimonCommitInfo> commit1 = writer.prepareCommit(1L);
            Assertions.assertTrue(commit1.isPresent());
            PaimonAggregatedCommitInfo agg1 =
                    committer.combine(Collections.singletonList(commit1.get()));
            Assertions.assertTrue(committer.commit(Collections.singletonList(agg1)).isEmpty());

            // Verify schema evolution invalidates and refreshes the cached field mapping
            writer.applySchemaChange(
                    AlterTableAddColumnEvent.add(
                            tableIdentifier,
                            PhysicalColumn.of(
                                    "extra_col",
                                    BasicType.STRING_TYPE,
                                    (Long) null,
                                    true,
                                    null,
                                    "")));
            writer.write(
                    new SeaTunnelRow(
                            new Object[] {
                                "second-3",
                                new SeaTunnelRow(new Object[] {"Bob", 1003L}),
                                "first-3",
                                3L,
                                "extra-3"
                            }));
            Optional<PaimonCommitInfo> commit2 = writer.prepareCommit(2L);
            Assertions.assertTrue(commit2.isPresent());
            PaimonAggregatedCommitInfo agg2 =
                    committer.combine(Collections.singletonList(commit2.get()));
            Assertions.assertTrue(committer.commit(Collections.singletonList(agg2)).isEmpty());

            FileStoreTable refreshedTable;
            try (PaimonCatalog readCatalog = PaimonCatalog.loadPaimonCatalog(sinkConfig)) {
                readCatalog.open();
                refreshedTable = (FileStoreTable) readCatalog.getPaimonTable(reorderedTablePath);
            }
            Assertions.assertEquals(
                    Arrays.asList("pk_id", "first_label", "second_label", "buyer", "extra_col"),
                    refreshedTable.schema().fieldNames());
            ReadBuilder readBuilder = refreshedTable.newReadBuilder();
            Map<Long, List<Object>> actualByPk = new HashMap<>();
            try (RecordReader<InternalRow> reader =
                            readBuilder.newRead().createReader(readBuilder.newScan().plan());
                    RecordReaderIterator<InternalRow> iterator =
                            new RecordReaderIterator<>(reader)) {
                while (iterator.hasNext()) {
                    InternalRow row = iterator.next();
                    Long pk = row.getLong(0);
                    String firstLabel = row.getString(1).toString();
                    String secondLabel = row.getString(2).toString();
                    Object buyer =
                            row.isNullAt(3)
                                    ? null
                                    : Arrays.asList(
                                            row.getRow(3, 2).getLong(0),
                                            row.getRow(3, 2).getString(1).toString());
                    String extraCol = row.isNullAt(4) ? null : row.getString(4).toString();
                    actualByPk.put(pk, Arrays.asList(firstLabel, secondLabel, buyer, extraCol));
                }
            }
            Assertions.assertEquals(3, actualByPk.size());
            Assertions.assertEquals(
                    Arrays.asList("first-1", "second-1", Arrays.asList(1001L, "Alice"), null),
                    actualByPk.get(1L));
            Assertions.assertEquals(
                    Arrays.asList("first-2", "second-2", null, null), actualByPk.get(2L));
            Assertions.assertEquals(
                    Arrays.asList("first-3", "second-3", Arrays.asList(1003L, "Bob"), "extra-3"),
                    actualByPk.get(3L));
        } finally {
            writer.close();
            committer.close();
            paimonCatalog.dropTable(reorderedTablePath, true);
        }
    }

    @Test
    void testSinkWriteCheckpointRestoreAndSourceReaderPreservesTimestampTzPrecision(
            @TempDir Path tempDir) throws Exception {
        OffsetDateTime firstMicros =
                OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_456_000, ZoneOffset.UTC);
        OffsetDateTime firstNanos =
                OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 123_456_789, ZoneOffset.UTC);
        OffsetDateTime secondPreEpoch =
                OffsetDateTime.of(1969, 12, 31, 23, 59, 59, 123_456_000, ZoneOffset.UTC);

        for (String format : Arrays.asList("parquet", "avro")) {
            int highPrecision = "avro".equals(format) ? 6 : 9;
            OffsetDateTime firstHighPrecision =
                    "avro".equals(format)
                            ? OffsetDateTime.of(2024, 2, 29, 0, 0, 0, 654_321_000, ZoneOffset.UTC)
                            : firstNanos;
            String warehouseUri = tempDir.resolve("warehouse_" + format).toUri().toString();
            String dbName = "ts_recovery_db";
            String tableName = "ts_ltz_table";
            TablePath tablePath = TablePath.of(dbName, tableName);

            Options catalogOptions = new Options();
            catalogOptions.set("warehouse", warehouseUri);
            try (Catalog nativeCatalog =
                    CatalogFactory.createCatalog(CatalogContext.create(catalogOptions))) {
                nativeCatalog.createDatabase(dbName, true);
                nativeCatalog.createTable(
                        Identifier.create(dbName, tableName),
                        Schema.newBuilder()
                                .column("pk_id", DataTypes.BIGINT().notNull())
                                .column("ts_micros", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                                .column(
                                        "ts_high_precision",
                                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(highPrecision))
                                .primaryKey("pk_id")
                                .option("bucket", "1")
                                .option("file.format", format)
                                .build(),
                        false);
            }

            Map<String, Object> properties = new HashMap<>();
            properties.put("warehouse", warehouseUri);
            properties.put("plugin_name", "Paimon");
            properties.put("database", dbName);
            properties.put("table", tableName);
            ReadonlyConfig config = ReadonlyConfig.fromMap(properties);

            try (PaimonCatalog catalog = PaimonCatalog.loadPaimonCatalog(config)) {
                catalog.open();
                CatalogTable catalogTable = catalog.getTable(tablePath);
                JobContext streamingContext = new JobContext();
                streamingContext.setJobMode(JobMode.STREAMING);

                PaimonSink initialSink = new PaimonSink(config, catalogTable);
                initialSink.setJobContext(streamingContext);
                Serializer<PaimonSinkState> stateSerializer =
                        initialSink.getWriterStateSerializer().get();
                List<PaimonSinkState> restoredStates = new ArrayList<>();

                // Write batch 1, checkpoint it, then simulate interruption before committer runs.
                PaimonSinkWriter initialWriter = initialSink.createWriter(context);
                try {
                    initialWriter.write(
                            new SeaTunnelRow(new Object[] {1L, firstMicros, firstHighPrecision}));
                    Assertions.assertTrue(initialWriter.prepareCommit(1L).isPresent());
                    for (PaimonSinkState state : initialWriter.snapshotState(1L)) {
                        restoredStates.add(
                                stateSerializer.deserialize(stateSerializer.serialize(state)));
                    }
                } finally {
                    initialWriter.close();
                }

                // Restore from checkpoint 1 (recommits batch 1), then write and commit batch 2.
                PaimonSink recoveredSink = new PaimonSink(config, catalogTable);
                recoveredSink.setJobContext(streamingContext);
                SinkWriter<SeaTunnelRow, PaimonCommitInfo, PaimonSinkState> recoveredWriter =
                        recoveredSink.restoreWriter(context, restoredStates);
                PaimonAggregatedCommitter committer =
                        (PaimonAggregatedCommitter) recoveredSink.createAggregatedCommitter().get();
                try {
                    recoveredWriter.write(
                            new SeaTunnelRow(new Object[] {2L, secondPreEpoch, null}));
                    Optional<PaimonCommitInfo> commit2 = recoveredWriter.prepareCommit(2L);
                    Assertions.assertTrue(commit2.isPresent());
                    PaimonAggregatedCommitInfo agg2 =
                            committer.combine(Collections.singletonList(commit2.get()));
                    Assertions.assertTrue(
                            committer.commit(Collections.singletonList(agg2)).isEmpty());
                } finally {
                    recoveredWriter.close();
                    committer.close();
                }

                FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
                SeaTunnelRowType seaTunnelRowType = RowTypeConverter.convert(table.rowType(), null);
                ReadBuilder readBuilder = table.newReadBuilder();
                String tableKey = tablePath.toString();
                boolean[] noMoreElements = new boolean[] {false};
                SourceReader.Context readerContext =
                        new SourceReader.Context() {
                            @Override
                            public int getIndexOfSubtask() {
                                return 0;
                            }

                            @Override
                            public Boundedness getBoundedness() {
                                return Boundedness.BOUNDED;
                            }

                            @Override
                            public void signalNoMoreElement() {
                                noMoreElements[0] = true;
                            }

                            @Override
                            public void sendSplitRequest() {}

                            @Override
                            public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

                            @Override
                            public MetricsContext getMetricsContext() {
                                return null;
                            }

                            @Override
                            public EventListener getEventListener() {
                                return null;
                            }
                        };

                Map<Long, SeaTunnelRow> actualById = new HashMap<>();
                Collector<SeaTunnelRow> collector =
                        new Collector<SeaTunnelRow>() {
                            private final Object lock = new Object();

                            @Override
                            public void collect(SeaTunnelRow record) {
                                actualById.put((Long) record.getField(0), record);
                            }

                            @Override
                            public Object getCheckpointLock() {
                                return lock;
                            }
                        };

                try (PaimonSourceReader reader =
                        new PaimonSourceReader(
                                readerContext,
                                Collections.singletonMap(tableKey, table),
                                Collections.singletonMap(tableKey, seaTunnelRowType),
                                Collections.singletonMap(tableKey, readBuilder))) {
                    reader.addSplits(
                            new PaimonSourceSplitGenerator()
                                    .createSplits(tableKey, readBuilder.newScan().plan()));
                    reader.handleNoMoreSplits();
                    while (!noMoreElements[0]) {
                        reader.pollNext(collector);
                    }
                }

                Assertions.assertEquals(2, actualById.size(), "format=" + format);
                Assertions.assertEquals(
                        firstMicros, actualById.get(1L).getField(1), "format=" + format);
                Assertions.assertEquals(
                        firstHighPrecision, actualById.get(1L).getField(2), "format=" + format);
                Assertions.assertEquals(
                        secondPreEpoch, actualById.get(2L).getField(1), "format=" + format);
                Assertions.assertNull(actualById.get(2L).getField(2), "format=" + format);
            }
        }
    }

    @AfterEach
    public void after() {
        paimonCatalog.dropDatabase(TablePath.of(DATABASE_NAME, TABLE_NAME), false);
        paimonCatalog.close();
    }
}
