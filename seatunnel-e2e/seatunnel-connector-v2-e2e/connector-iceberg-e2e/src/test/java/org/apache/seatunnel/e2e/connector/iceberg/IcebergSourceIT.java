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

package org.apache.seatunnel.e2e.connector.iceberg;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.iceberg.IcebergCatalogLoader;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCatalogType;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergSourceConfig;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.hadoop.HadoopInputFile;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileAppenderFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.utility.MountableFile;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.FileVisitResult;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.iceberg.config.IcebergCatalogType.HADOOP;

@Slf4j
public class IcebergSourceIT extends TestSuiteBase implements TestResource {

    private static final TableIdentifier TABLE =
            TableIdentifier.of(Namespace.of("database1"), "source");
    private static final Schema SCHEMA =
            new Schema(
                    Types.NestedField.optional(1, "f1", Types.LongType.get()),
                    Types.NestedField.optional(2, "f2", Types.BooleanType.get()),
                    Types.NestedField.optional(3, "f3", Types.IntegerType.get()),
                    Types.NestedField.optional(4, "f4", Types.LongType.get()),
                    Types.NestedField.optional(5, "f5", Types.FloatType.get()),
                    Types.NestedField.optional(6, "f6", Types.DoubleType.get()),
                    Types.NestedField.optional(7, "f7", Types.DateType.get()),
                    Types.NestedField.optional(8, "f8", Types.TimeType.get()),
                    Types.NestedField.optional(9, "f9", Types.TimestampType.withZone()),
                    Types.NestedField.optional(10, "f10", Types.TimestampType.withoutZone()),
                    Types.NestedField.optional(11, "f11", Types.StringType.get()),
                    Types.NestedField.optional(12, "f12", Types.FixedType.ofLength(10)),
                    Types.NestedField.optional(13, "f13", Types.BinaryType.get()),
                    Types.NestedField.optional(14, "f14", Types.DecimalType.of(19, 9)),
                    Types.NestedField.optional(
                            15, "f15", Types.ListType.ofOptional(100, Types.IntegerType.get())),
                    Types.NestedField.optional(
                            16,
                            "f16",
                            Types.MapType.ofOptional(
                                    200, 300, Types.StringType.get(), Types.IntegerType.get())),
                    Types.NestedField.optional(
                            17,
                            "f17",
                            Types.StructType.of(
                                    Types.NestedField.required(
                                            400, "f17_a", Types.StringType.get()))));

    private static final String CATALOG_NAME = "seatunnel";
    private static final IcebergCatalogType CATALOG_TYPE = HADOOP;
    private static final String CATALOG_DIR = "/tmp/seatunnel/iceberg/hadoop/";
    private static final String WAREHOUSE = "file://" + CATALOG_DIR;
    private static Catalog CATALOG;

    private static final int ROWS_PER_SNAPSHOT = 10;
    private static final int SNAPSHOT_COUNT = 10;

    /** Snapshot ids of the seeded appends, captured in commit order. */
    private static final List<Long> APPEND_SNAPSHOT_IDS = new ArrayList<>();

    /** Prefix of every row printed by the {@code Console} sink of the snapshot jobs. */
    private static final String ROW_MARKER = "SeaTunnelRow#kind=INSERT : ";

    /** Number of trailing container-log lines used to locate the snapshot taken before the job. */
    private static final int LOG_ANCHOR_LINES = 20;

    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container -> {
                container.copyFileToContainer(MountableFile.forHostPath(CATALOG_DIR), CATALOG_DIR);
            };

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        initializeIcebergTable();
        batchInsertData();
        createV3LineageTable();
        Table orc = newV3LineageTable("lineage_orc");
        DataFile orcFile = writeLineageFile(orc, orc.schema(), FileFormat.ORC, 0, new long[] {404});
        orc.newAppend().appendFile(orcFile).commit();
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {}

    @AfterAll
    public void clean() {
        // clean the catalog dir
        Path catalogPath = Paths.get(CATALOG_DIR);
        if (java.nio.file.Files.exists(catalogPath)) {
            try {
                java.nio.file.Files.walkFileTree(
                        catalogPath,
                        new SimpleFileVisitor<Path>() {
                            @Override
                            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                                    throws IOException {
                                java.nio.file.Files.delete(file);
                                return FileVisitResult.CONTINUE;
                            }

                            @Override
                            public FileVisitResult postVisitDirectory(Path dir, IOException exc)
                                    throws IOException {
                                java.nio.file.Files.delete(dir);
                                return FileVisitResult.CONTINUE;
                            }
                        });
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @TestTemplate
    public void testIcebergSource(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/iceberg/iceberg_source.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testAllFilesAtLatestSnapshot(TestContainer container)
            throws IOException, InterruptedException {
        long latestId = APPEND_SNAPSHOT_IDS.get(APPEND_SNAPSHOT_IDS.size() - 1);
        String logsBefore = container.getServerLogs();
        Container.ExecResult result =
                container.executeJob(
                        "/iceberg/iceberg_snapshot_use_snapshot_id.conf",
                        Collections.singletonList("snapshot_id=" + latestId));
        assertEmittedRowIds(
                container,
                logsBefore,
                result,
                range(0, ROWS_PER_SNAPSHOT * SNAPSHOT_COUNT),
                "A bounded read must deliver every row from all snapshot files exactly once");
    }

    @TestTemplate
    public void testFilterIcebergSourceSingleTable(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/iceberg/filter_iceberg_source.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testFilterIcebergSourceTables(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/iceberg/filter_iceberg_source_tables.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testIcebergV3BatchLineageProjection(TestContainer container)
            throws IOException, InterruptedException {
        for (List<String> variables :
                Arrays.asList(
                        Arrays.asList(
                                "lineage_table=lineage",
                                "lineage_id=101",
                                "row_id=0",
                                "sequence=1"),
                        Arrays.asList(
                                "lineage_table=lineage",
                                "lineage_id=111",
                                "row_id=1",
                                "sequence=2"),
                        Arrays.asList(
                                "lineage_table=lineage",
                                "lineage_id=202",
                                "row_id=2",
                                "sequence=1"),
                        Arrays.asList(
                                "lineage_table=lineage",
                                "lineage_id=303",
                                "row_id=3",
                                "sequence=2"),
                        Arrays.asList(
                                "lineage_table=lineage",
                                "lineage_id=606",
                                "row_id=5",
                                "sequence=3"))) {
            Container.ExecResult result =
                    container.executeJob("/iceberg/iceberg_v3_row_lineage.conf", variables);
            Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        }
    }

    @TestTemplate
    public void testIcebergV3OrcLineageIsRejected(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult result =
                container.executeJob(
                        "/iceberg/iceberg_v3_row_lineage.conf",
                        Arrays.asList(
                                "lineage_table=lineage_orc",
                                "lineage_id=404",
                                "row_id=0",
                                "sequence=1"));
        Assertions.assertNotEquals(0, result.getExitCode());
        Assertions.assertTrue(
                result.getStderr()
                        .contains(
                                "Iceberg row lineage projection is unavailable for ORC data files"),
                result.getStderr());
    }

    @TestTemplate
    public void testIcebergV3ExplicitSchemaLineageIsRejected(TestContainer container)
            throws Exception {
        Container.ExecResult result =
                container.executeJob("/iceberg/iceberg_v3_explicit_schema_lineage.conf");
        String output = result.getStdout() + result.getStderr();
        Assertions.assertNotEquals(0, result.getExitCode(), output);
        Assertions.assertTrue(output.contains("an inferred schema for table"), output);
    }

    private Table newV3LineageTable(String name) {
        Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
        return CATALOG.createTable(
                TableIdentifier.of(TABLE.namespace(), name),
                schema,
                PartitionSpec.unpartitioned(),
                Collections.singletonMap("format-version", "3"));
    }

    private void createV3LineageTable() throws IOException {
        Table table = newV3LineageTable("lineage");
        Schema schema = table.schema();
        DataFile original =
                writeLineageFile(
                        table, schema, FileFormat.AVRO, 0, new long[] {101}, new long[] {111});
        table.newAppend().appendFile(original).commit();
        DataFile parquet =
                writeLineageFile(
                        table, schema, FileFormat.PARQUET, 1, new long[] {202}, new long[] {303});
        table.newAppend().appendFile(parquet).commit();
        DataFile avro =
                writeLineageFile(
                        table, schema, FileFormat.AVRO, 2, new long[] {505}, new long[] {606});
        table.newAppend().appendFile(avro).commit();

        // The rewritten rows keep their IDs. One keeps a stored sequence, one inherits it.
        DataFile rewritten =
                writeLineageFile(
                        table,
                        MetadataColumns.schemaWithRowLineage(schema),
                        FileFormat.AVRO,
                        3,
                        new long[] {111, 1},
                        new long[] {101, 0, 1});
        table.newRewrite().rewriteFiles(Set.of(original), Set.of(rewritten), 2).commit();

        DataFile rewrittenParquet =
                writeLineageFile(
                        table,
                        MetadataColumns.schemaWithRowLineage(schema),
                        FileFormat.PARQUET,
                        4,
                        new long[] {202, 2, 1},
                        new long[] {303, 3});
        table.newRewrite().rewriteFiles(Set.of(parquet), Set.of(rewrittenParquet), 2).commit();
    }

    private DataFile writeLineageFile(
            Table table, Schema schema, FileFormat format, int taskId, long[]... rows)
            throws IOException {
        var files = OutputFileFactory.builderFor(table, 0, taskId).format(format).build();
        var writer =
                new GenericAppenderFactory(schema)
                        .newDataWriter(files.newOutputFile(), format, null);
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

    /**
     * Reads the table through the snapshot-locating options. The seed routine appends one snapshot
     * per ten rows in ascending {@code f1} order, so each snapshot holds a known row range (0..9,
     * 10..19, 20..29, ...) and the ids are the ones returned by the real commits rather than a
     * position in the table's snapshot iteration.
     *
     * <p>Both jobs are checked-in templates: the snapshot ids are runtime values, so they are
     * passed as {@code -i} variables instead of being written into a classpath resource. Each job
     * prints its rows through the {@code Console} sink and the emitted {@code f1} values are
     * compared with the exact expected list. A duplicate id in place of a missing one keeps the row
     * count and the minimum and maximum inside the expected range, so only an exact multiset
     * comparison proves that the time travel and incremental bounds return the intended rows. The
     * rows are attributed to the job that printed them: the container log is read before the submit
     * and only the lines appended afterwards are asserted, because the wrappers return the whole
     * container log and both jobs run in the same container.
     */
    @TestTemplate
    public void testIcebergSourceSnapshotOptions(TestContainer container)
            throws IOException, InterruptedException {
        Assertions.assertTrue(
                APPEND_SNAPSHOT_IDS.size() >= 3,
                "expected the seed routine to commit at least three append snapshots");
        long firstId = APPEND_SNAPSHOT_IDS.get(0);
        long thirdId = APPEND_SNAPSHOT_IDS.get(2);

        // use_snapshot_id: reading as of the first snapshot returns exactly f1 0..9.
        String logsBeforeSnapshotJob = container.getServerLogs();
        Container.ExecResult useSnapshotIdResult =
                container.executeJob(
                        "/iceberg/iceberg_snapshot_use_snapshot_id.conf",
                        Collections.singletonList("snapshot_id=" + firstId));
        assertEmittedRowIds(
                container,
                logsBeforeSnapshotJob,
                useSnapshotIdResult,
                range(0, ROWS_PER_SNAPSHOT),
                "use_snapshot_id must return every f1 id 0..9 exactly once");

        // start_snapshot_id (exclusive) + end_snapshot_id (inclusive): the appends of the second
        // and third snapshots, i.e. f1 10..29.
        String logsBeforeIncrementalJob = container.getServerLogs();
        Container.ExecResult incrementalRangeResult =
                container.executeJob(
                        "/iceberg/iceberg_snapshot_incremental_range.conf",
                        Arrays.asList("start_id=" + firstId, "end_id=" + thirdId));
        assertEmittedRowIds(
                container,
                logsBeforeIncrementalJob,
                incrementalRangeResult,
                range(ROWS_PER_SNAPSHOT, 3 * ROWS_PER_SNAPSHOT),
                "the incremental range must return every f1 id 10..29 exactly once");
    }

    /** The seeded {@code f1} ids of a contiguous row range, in ascending order. */
    private static List<Long> range(long fromInclusive, long toExclusive) {
        List<Long> ids = new ArrayList<>();
        for (long id = fromInclusive; id < toExclusive; id++) {
            ids.add(id);
        }
        return ids;
    }

    /**
     * Asserts that the job emitted exactly the expected {@code f1} ids, each exactly once.
     *
     * <p>The rows are printed by the {@code Console} sink. Depending on the engine the lines land
     * in the job output or in the container log, so both are checked. Only the container-log lines
     * appended while this job ran are considered, because the wrappers return container-wide logs
     * (the Flink wrapper concatenates the JobManager and TaskManager logs) and both jobs share the
     * container; {@code logsBefore} was read before the submit. Comparing lists instead of sets
     * keeps a duplicated id from replacing a missing one.
     */
    private static void assertEmittedRowIds(
            TestContainer container,
            String logsBefore,
            Container.ExecResult result,
            List<Long> expected,
            String message) {
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
        List<Long> fromJobOutput = parseRowIds(result.getStdout() + result.getStderr());
        List<Long> fromJobLogs =
                parseRowIds(logsAppendedSince(logsBefore, container.getServerLogs()));
        Assertions.assertTrue(
                expected.equals(fromJobOutput) || expected.equals(fromJobLogs),
                () ->
                        message
                                + ", but the job output returned "
                                + fromJobOutput
                                + " and this job's container-log lines returned "
                                + fromJobLogs);
    }

    /**
     * Returns the container-log tail appended after {@code logsBefore}, or an empty string when the
     * earlier snapshot cannot be located in the current log.
     *
     * <p>The Flink wrapper concatenates the JobManager log, then the TaskManager log, so a
     * JobManager line appended while the job runs is inserted before the previous TaskManager
     * portion instead of at the end. The complete old snapshot is therefore not necessarily a
     * prefix of the current log. The last lines of the snapshot are stable (the JobManager keeps
     * appending after its own tail, while the TaskManager tail stays where it was), so they are
     * used as an anchor and everything after the anchor is the content this job added. An empty
     * result means the anchor was not found, and the assertion then relies on the job output
     * instead of matching rows that this job did not print.
     */
    private static String logsAppendedSince(String logsBefore, String currentLogs) {
        if (logsBefore == null || logsBefore.isEmpty()) {
            return currentLogs;
        }
        String anchor = lastLines(logsBefore, LOG_ANCHOR_LINES);
        int anchorStart = currentLogs.lastIndexOf(anchor);
        if (anchorStart < 0) {
            return "";
        }
        return currentLogs.substring(anchorStart + anchor.length());
    }

    /** Returns the last {@code lineCount} lines of {@code logs}, or the whole text when shorter. */
    private static String lastLines(String logs, int lineCount) {
        int start = logs.length();
        for (int i = 0; i < lineCount; i++) {
            start = logs.lastIndexOf('\n', start - 1);
            if (start < 0) {
                return logs;
            }
        }
        return logs.substring(start + 1);
    }

    /**
     * Collects and sorts the {@code f1} values printed by the {@code Console} sink.
     *
     * <p>The rows are printed in the configured source order, where the boolean {@code f2} precedes
     * the {@code f1} id, so the id is the second field of the row text.
     */
    private static List<Long> parseRowIds(String output) {
        List<Long> ids = new ArrayList<>();
        for (String line : output.split("\\R")) {
            int marker = line.indexOf(ROW_MARKER);
            if (marker < 0) {
                continue;
            }
            String row = line.substring(marker + ROW_MARKER.length());
            String[] fields = row.split(", ");
            Assertions.assertTrue(fields.length > 1, "unexpected Console row layout: " + row);
            ids.add(Long.parseLong(fields[1]));
        }
        Collections.sort(ids);
        return ids;
    }

    private void initializeIcebergTable() {

        Map<String, Object> configs = new HashMap<>();
        // build catalog props
        Map<String, Object> catalogProps = new HashMap<>();
        catalogProps.put("type", CATALOG_TYPE.getType());
        catalogProps.put("warehouse", WAREHOUSE);

        configs.put(IcebergCommonOptions.KEY_CATALOG_NAME.key(), CATALOG_NAME);
        configs.put(IcebergCommonOptions.CATALOG_PROPS.key(), catalogProps);
        configs.put(IcebergCommonOptions.KEY_TABLE.key(), TABLE.toString());

        CATALOG =
                new IcebergCatalogLoader(new IcebergSourceConfig(ReadonlyConfig.fromMap(configs)))
                        .loadCatalog();
        if (!CATALOG.tableExists(TABLE)) {
            CATALOG.createTable(TABLE, SCHEMA);
        }
    }

    private void batchInsertData() {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("f1", Long.valueOf(0));
        record.setField("f2", true);
        record.setField("f3", Integer.MAX_VALUE);
        record.setField("f4", Long.MAX_VALUE);
        record.setField("f5", Float.MAX_VALUE);
        record.setField("f6", Double.MAX_VALUE);
        record.setField("f7", LocalDate.now());
        record.setField("f8", LocalTime.now());
        record.setField("f9", OffsetDateTime.now());
        record.setField("f10", LocalDateTime.now());
        record.setField("f11", "test");
        record.setField("f12", "abcdefghij".getBytes());
        record.setField("f13", ByteBuffer.wrap("test".getBytes()));
        record.setField("f14", new BigDecimal("1000000000.000000001"));
        record.setField("f15", Arrays.asList(Integer.MAX_VALUE));
        record.setField("f16", Collections.singletonMap("key", Integer.MAX_VALUE));
        Record structRecord = GenericRecord.create(SCHEMA.findField("f17").type().asStructType());
        structRecord.setField("f17_a", "test");
        record.setField("f17", structRecord);

        Table table = CATALOG.loadTable(TABLE);
        FileAppenderFactory appenderFactory = new GenericAppenderFactory(SCHEMA);
        List<Record> records = new ArrayList<>();
        APPEND_SNAPSHOT_IDS.clear();
        for (int i = 0; i < ROWS_PER_SNAPSHOT * SNAPSHOT_COUNT; i++) {
            records.add(record.copy("f1", Long.valueOf(i)));
            if (records.size() == ROWS_PER_SNAPSHOT) {
                appendSnapshot(table, appenderFactory, records, i + 1 - ROWS_PER_SNAPSHOT);
                records.clear();
            }
        }
        Assertions.assertEquals(
                SNAPSHOT_COUNT,
                APPEND_SNAPSHOT_IDS.size(),
                "expected one append snapshot per seeded batch");
    }

    /** Appends one data file and records the snapshot id returned by the real commit. */
    private void appendSnapshot(
            Table table,
            FileAppenderFactory appenderFactory,
            List<Record> records,
            int firstRowId) {
        String externalFilePath =
                String.format(CATALOG_DIR + "external_file/datafile_%s.avro", firstRowId);
        FileAppender<Record> fileAppender =
                appenderFactory.newAppender(
                        Files.localOutput(externalFilePath),
                        FileFormat.fromFileName(externalFilePath));
        try (FileAppender<Record> fileAppenderCloseable = fileAppender) {
            fileAppenderCloseable.addAll(records);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
        DataFile datafile =
                DataFiles.builder(PartitionSpec.unpartitioned())
                        .withInputFile(
                                HadoopInputFile.fromLocation(externalFilePath, new Configuration()))
                        .withMetrics(fileAppender.metrics())
                        .build();
        table.newAppend().appendFile(datafile).commit();
        APPEND_SNAPSHOT_IDS.add(table.currentSnapshot().snapshotId());
    }
}
