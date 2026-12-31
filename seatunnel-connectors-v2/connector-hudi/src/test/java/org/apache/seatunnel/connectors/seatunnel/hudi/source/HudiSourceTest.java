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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiTableConfig;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.HudiRecordConverter;

import org.apache.avro.Schema;
import org.apache.hadoop.conf.Configuration;
import org.apache.hudi.avro.AvroSchemaUtils;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieActiveTimeline;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieCleanConfig;
import org.apache.hudi.config.HoodieCompactionConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.hudi.table.HoodieJavaTable;
import org.apache.hudi.table.action.HoodieWriteMetadata;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.AvroSchemaConverter.convertToSchema;

/** Reads back tables that are written by the Hudi Java client with the converters of the sink. */
@DisabledOnOs(
        value = OS.WINDOWS,
        disabledReason = "Local Hadoop writes require Windows native binaries")
public class HudiSourceTest {

    private static final String TABLE_NAME = "orders";

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "name", "dt"},
                    new SeaTunnelDataType[] {
                        BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                    });

    @TempDir private Path tempDir;

    private String tablePath;

    @BeforeEach
    void setUp() {
        tablePath = tempDir.resolve(TABLE_NAME).toUri().toString();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 5})
    void shouldReadLatestVersionOfEveryRowOnce(int parallelism) throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"), row(2, "b", "d1"), row(3, "c", "d2"));
            writer.upsert(row(2, "updated", "d1"), row(4, "d", "d3"));
        }

        HudiSource source = createSource();

        CatalogTable table = source.getProducedCatalogTables().get(0);
        Assertions.assertEquals(Boundedness.BOUNDED, source.getBoundedness());
        Assertions.assertEquals(ROW_TYPE, table.getSeaTunnelRowType());
        Assertions.assertEquals(Collections.singletonList("dt"), table.getPartitionKeys());
        Assertions.assertEquals("default." + TABLE_NAME, table.getTablePath().toString());
        assertRows(
                read(source, parallelism),
                row(1, "a", "d1"),
                row(2, "updated", "d1"),
                row(3, "c", "d2"),
                row(4, "d", "d3"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldReadAllTypesWrittenByTheSink(boolean threeLevelLists) throws Exception {
        SeaTunnelRowType structType =
                new SeaTunnelRowType(
                        new String[] {"code", "tags"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, ArrayType.STRING_ARRAY_TYPE});
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "id",
                            "c_bool",
                            "c_long",
                            "c_float",
                            "c_double",
                            "c_string",
                            "c_bytes",
                            "c_decimal",
                            "c_date",
                            "c_time",
                            "c_timestamp",
                            "c_ints",
                            "c_map",
                            "c_row"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.STRING_TYPE,
                            PrimitiveByteArrayType.INSTANCE,
                            new DecimalType(20, 4),
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            ArrayType.INT_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.LONG_TYPE),
                            structType
                        });
        Map<String, Long> map = new HashMap<>();
        map.put("one", 1L);
        map.put("none", null);
        Object[] values = {
            1,
            true,
            1L << 40,
            1.5f,
            2.25d,
            "text",
            new byte[] {1, 2, 3},
            new BigDecimal("-12345.6789"),
            LocalDate.of(1969, 12, 31),
            LocalTime.of(12, 34, 56, 789_000_000),
            LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123_000_000),
            new Integer[] {1, 2, 3},
            map,
            new SeaTunnelRow(new Object[] {7, new String[] {"x", "y"}})
        };
        SeaTunnelRow nulls = new SeaTunnelRow(rowType.getTotalFields());
        nulls.setField(0, 2);
        createTable(HoodieTableType.COPY_ON_WRITE, rowType, null);

        // The two-level layout, the default of parquet-avro, cannot store null elements.
        values[11] = threeLevelLists ? new Integer[] {1, null, 3} : new Integer[] {1, 2, 3};
        Configuration configuration = new Configuration();
        configuration.setBoolean("parquet.avro.write-old-list-structure", !threeLevelLists);
        try (TestWriter writer = new TestWriter(rowType, null, configuration)) {
            writer.upsert(new SeaTunnelRow(values.clone()), nulls);
        }

        HudiSource source = createSource();

        Assertions.assertEquals(
                rowType, source.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        List<SeaTunnelRow> rows = read(source, 1);
        Assertions.assertEquals(2, rows.size());
        SeaTunnelRow full = rows.get((Integer) rows.get(0).getField(0) == 1 ? 0 : 1);
        SeaTunnelRow empty = rows.get((Integer) rows.get(0).getField(0) == 1 ? 1 : 0);
        Assertions.assertTrue(
                Arrays.deepEquals(
                        Arrays.copyOf(values, values.length - 1),
                        Arrays.copyOf(full.getFields(), values.length - 1)),
                full.toString());
        SeaTunnelRow struct = (SeaTunnelRow) full.getField(values.length - 1);
        Assertions.assertEquals(7, struct.getField(0));
        Assertions.assertArrayEquals(new String[] {"x", "y"}, (String[]) struct.getField(1));
        Assertions.assertArrayEquals(nulls.getFields(), empty.getFields());
    }

    @Test
    void shouldReadOldFilesWithTheLatestSchema() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
        }
        SeaTunnelRowType evolved =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "dt", "amount"},
                        new SeaTunnelDataType[] {
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.DOUBLE_TYPE
                        });
        try (TestWriter writer = new TestWriter(evolved, "dt")) {
            writer.upsert(row(2L, "b", "d2", 1.5d));
        }

        HudiSource source = createSource();

        Assertions.assertEquals(
                evolved, source.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        assertRows(read(source, 1), row(1L, "a", "d1", null), row(2L, "b", "d2", 1.5d));
    }

    @Test
    void shouldSkipReplacedAndUncommittedFiles() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"), row(2, "b", "d2"));
            writer.insertOverwrite(row(3, "c", "d1"));
            writer.writeWithoutCommit(row(4, "d", "d1"), row(5, "e", "d3"));

            assertRows(read(createSource(), 1), row(3, "c", "d1"), row(2, "b", "d2"));
        }
    }

    @Test
    void shouldReadTheCommitThatWasLatestWhenTheJobWasCreated() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
            HudiSource source = createSource();
            writer.upsert(row(1, "later", "d1"), row(2, "later", "d2"));

            assertRows(read(source, 1), row(1, "a", "d1"));
            assertRows(read(createSource(), 1), row(1, "later", "d1"), row(2, "later", "d2"));
        }
    }

    @Test
    void shouldFailInsteadOfMissingRowsWhenTheSnapshotWasCleaned() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
            HudiSource source = createSource();
            for (int i = 0; i < 4; i++) {
                writer.upsert(row(1, "later" + i, "d1"));
            }
            writer.clean();

            HudiConnectorException exception =
                    Assertions.assertThrows(HudiConnectorException.class, () -> read(source, 1));
            Assertions.assertTrue(
                    exception.getMessage().contains("was cleaned"), exception.getMessage());
            assertRows(read(createSource(), 1), row(1, "later3", "d1"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldResumeTheCommitOfTheSavedJob(boolean planned) throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
            HudiSourceState state = save(createSource(), planned);
            writer.upsert(row(1, "later", "d1"), row(2, "later", "d2"));

            // Zeta creates the source again when a job is submitted with a savepoint.
            HudiSource resubmitted = createSource();

            assertRows(read(resubmitted, 1, state), row(1, "a", "d1"));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shouldRejectSavedJobAfterSchemaChange(boolean planned) throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
        }
        HudiSourceState state = save(createSource(), planned);
        addAmountColumn();

        HudiSource resubmitted = createSource();

        assertSchemaChanged(() -> read(resubmitted, 1, state));
    }

    @Test
    void shouldRejectSplitsOfSavedReaderAfterSchemaChange() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
        }
        List<HudiSourceSplit> splits = save(createSource(), true).getPendingSplits();
        addAmountColumn();
        List<SeaTunnelRow> rows = new ArrayList<>();
        SourceReader<SeaTunnelRow, HudiSourceSplit> reader =
                createSource().createReader(Mockito.mock(SourceReader.Context.class));
        reader.open();
        try {
            reader.addSplits(splits);

            assertSchemaChanged(() -> reader.pollNext(new ListCollector(rows)));
            Assertions.assertTrue(rows.isEmpty());
        } finally {
            reader.close();
        }
    }

    @Test
    void shouldFailToResumeCleanedCommit() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "a", "d1"));
            HudiSourceState state = save(createSource(), false);
            for (int i = 0; i < 4; i++) {
                writer.upsert(row(1, "later" + i, "d1"));
            }
            writer.clean();
            HudiSource resubmitted = createSource();

            HudiConnectorException exception =
                    Assertions.assertThrows(
                            HudiConnectorException.class, () -> read(resubmitted, 1, state));
            Assertions.assertTrue(
                    exception.getMessage().contains("was cleaned"), exception.getMessage());
        }
    }

    @Test
    void shouldResumeTableThatHadNoCommits() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        HudiSourceState state = save(createSource(), false);
        try (TestWriter writer = new TestWriter(ROW_TYPE, "dt")) {
            writer.upsert(row(1, "later", "d1"));
        }

        assertRows(read(createSource(), 1, state));
    }

    private void addAmountColumn() {
        SeaTunnelRowType evolved =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "dt", "amount"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.DOUBLE_TYPE
                        });
        try (TestWriter writer = new TestWriter(evolved, "dt")) {
            writer.upsert(row(2, "b", "d2", 1.5d));
        }
    }

    private static void assertSchemaChanged(Executable executable) {
        HudiConnectorException exception =
                Assertions.assertThrows(HudiConnectorException.class, executable);
        Assertions.assertTrue(
                exception.getMessage().contains("has changed since the saved job was created"),
                exception.getMessage());
    }

    /** Saves the job before any reader has registered. */
    @SuppressWarnings("unchecked")
    private static HudiSourceState save(HudiSource source, boolean planned) throws Exception {
        SourceSplitEnumerator.Context<HudiSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(1);
        SourceSplitEnumerator<HudiSourceSplit, HudiSourceState> enumerator =
                source.createEnumerator(context);
        if (planned) {
            enumerator.run();
        }
        HudiSourceState state = copy(enumerator.snapshotState(1L));
        Assertions.assertEquals(planned, !state.getPendingSplits().isEmpty());
        return state;
    }

    @Test
    void shouldReadNothingFromTableWithoutCommits() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");

        HudiSource source = createSource();

        Assertions.assertEquals(
                ROW_TYPE, source.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        assertRows(read(source, 2));
    }

    @Test
    void shouldRejectMergeOnReadTable() throws Exception {
        createTable(HoodieTableType.MERGE_ON_READ, ROW_TYPE, "dt");

        HudiConnectorException exception =
                Assertions.assertThrows(HudiConnectorException.class, this::createSource);
        Assertions.assertTrue(
                exception.getMessage().contains("MERGE_ON_READ"), exception.getMessage());
    }

    @Test
    void shouldReportTheFileThatCannotBeRead() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, null);
        try (TestWriter writer = new TestWriter(ROW_TYPE, null)) {
            writer.upsert(row(1, "a", "d1"));
        }
        HudiSource source = createSource();
        String schemaFingerprint = save(source, true).getSchemaFingerprint();
        SourceReader<SeaTunnelRow, HudiSourceSplit> reader =
                source.createReader(Mockito.mock(SourceReader.Context.class));
        reader.open();
        reader.addSplits(
                Collections.singletonList(
                        new HudiSourceSplit(tablePath + "/missing.parquet", 0, schemaFingerprint)));
        try {
            HudiConnectorException exception =
                    Assertions.assertThrows(
                            HudiConnectorException.class,
                            () -> reader.pollNext(new ListCollector(new ArrayList<>())));
            Assertions.assertTrue(
                    exception.getMessage().contains("missing.parquet"), exception.getMessage());
        } finally {
            reader.close();
        }
    }

    @Test
    void shouldValidateOptions() {
        HudiSourceFactory factory = new HudiSourceFactory();
        Assertions.assertEquals("Hudi", factory.factoryIdentifier());
        Assertions.assertDoesNotThrow(() -> validate(factory, "table_path", "/tmp/orders"));
        Assertions.assertThrows(OptionValidationException.class, () -> validate(factory));
        Assertions.assertThrows(
                OptionValidationException.class, () -> validate(factory, "table_path", " "));
        Assertions.assertDoesNotThrow(
                () -> validate(factory, "table_path", "/tmp/orders", "query_type", "snapshot"));
    }

    @Test
    void shouldRejectUnsupportedQueryType() throws Exception {
        createTable(HoodieTableType.COPY_ON_WRITE, ROW_TYPE, "dt");
        Map<String, Object> options = new HashMap<>();
        options.put("table_path", tablePath);
        options.put("query_type", "incremental");

        IllegalArgumentException exception =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () -> new HudiSource(ReadonlyConfig.fromMap(options)));
        Assertions.assertTrue(
                exception.getMessage().contains("incremental"), exception.getMessage());
    }

    private static void validate(HudiSourceFactory factory, String... options) {
        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < options.length; i += 2) {
            map.put(options[i], options[i + 1]);
        }
        ConfigValidator.of(ReadonlyConfig.fromMap(map)).validate(factory.optionRule());
    }

    private static SeaTunnelRow row(Object... fields) {
        return new SeaTunnelRow(fields);
    }

    private static void assertRows(List<SeaTunnelRow> actual, SeaTunnelRow... expected) {
        Assertions.assertEquals(
                Arrays.stream(expected)
                        .map(row -> Arrays.toString(row.getFields()))
                        .sorted()
                        .collect(Collectors.toList()),
                actual.stream()
                        .map(row -> Arrays.toString(row.getFields()))
                        .sorted()
                        .collect(Collectors.toList()));
        actual.forEach(row -> Assertions.assertEquals("default." + TABLE_NAME, row.getTableId()));
    }

    /** The engines ship the source to the workers, so use a deserialized copy. */
    private HudiSource createSource() throws Exception {
        return copy(
                new HudiSource(
                        ReadonlyConfig.fromMap(Collections.singletonMap("table_path", tablePath))));
    }

    @SuppressWarnings("unchecked")
    private static <T extends Serializable> T copy(T object) throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(object);
        }
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            return (T) input.readObject();
        }
    }

    private static List<SeaTunnelRow> read(HudiSource source, int parallelism) throws Exception {
        return read(source, parallelism, null);
    }

    @SuppressWarnings("unchecked")
    private static List<SeaTunnelRow> read(
            HudiSource source, int parallelism, HudiSourceState state) throws Exception {
        List<SeaTunnelRow> rows = new ArrayList<>();
        Map<Integer, SourceReader<SeaTunnelRow, HudiSourceSplit>> readers = new HashMap<>();
        Set<Integer> finished = new HashSet<>();
        SourceSplitEnumerator.Context<HudiSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.currentParallelism()).thenReturn(parallelism);
        Mockito.when(context.registeredReaders()).thenReturn(readers.keySet());
        Mockito.doAnswer(
                        invocation -> {
                            readers.get(invocation.<Integer>getArgument(0))
                                    .addSplits(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.anyInt(), Mockito.anyList());
        Mockito.doAnswer(
                        invocation -> {
                            readers.get(invocation.<Integer>getArgument(0)).handleNoMoreSplits();
                            return null;
                        })
                .when(context)
                .signalNoMoreSplits(Mockito.anyInt());

        SourceSplitEnumerator<HudiSourceSplit, HudiSourceState> enumerator =
                state == null
                        ? source.createEnumerator(context)
                        : source.restoreEnumerator(context, state);
        enumerator.open();
        for (int i = 0; i < parallelism; i++) {
            int subtask = i;
            SourceReader.Context readerContext = Mockito.mock(SourceReader.Context.class);
            Mockito.doAnswer(invocation -> finished.add(subtask))
                    .when(readerContext)
                    .signalNoMoreElement();
            SourceReader<SeaTunnelRow, HudiSourceSplit> reader = source.createReader(readerContext);
            reader.open();
            readers.put(subtask, reader);
            enumerator.registerReader(subtask);
        }
        enumerator.run();
        ListCollector collector = new ListCollector(rows);
        for (int i = 0; i < parallelism; i++) {
            while (!finished.contains(i)) {
                readers.get(i).pollNext(collector);
            }
            readers.get(i).close();
        }
        enumerator.close();
        return rows;
    }

    private static class ListCollector implements Collector<SeaTunnelRow> {
        private final List<SeaTunnelRow> rows;

        private ListCollector(List<SeaTunnelRow> rows) {
            this.rows = rows;
        }

        @Override
        public void collect(SeaTunnelRow row) {
            rows.add(row);
        }

        @Override
        public Object getCheckpointLock() {
            return this;
        }
    }

    private static Schema schemaOf(SeaTunnelRowType rowType) {
        return convertToSchema(rowType, AvroSchemaUtils.getAvroRecordQualifiedName(TABLE_NAME));
    }

    private void createTable(HoodieTableType type, SeaTunnelRowType rowType, String partitionField)
            throws Exception {
        HoodieTableMetaClient.withPropertyBuilder()
                .setTableType(type)
                .setTableName(TABLE_NAME)
                .setRecordKeyFields("id")
                .setPartitionFields(partitionField)
                .setTableCreateSchema(schemaOf(rowType).toString())
                .setPayloadClassName(HoodieAvroPayload.class.getName())
                .initTable(new HadoopStorageConfiguration(new Configuration()), tablePath);
    }

    private class TestWriter implements AutoCloseable {
        private final SeaTunnelRowType rowType;
        private final Schema schema;
        private final HudiTableConfig tableConfig;
        private final HoodieJavaWriteClient<HoodieAvroPayload> client;

        private TestWriter(SeaTunnelRowType rowType, String partitionField) {
            this(rowType, partitionField, new Configuration());
        }

        private TestWriter(
                SeaTunnelRowType rowType, String partitionField, Configuration configuration) {
            this.rowType = rowType;
            this.schema = schemaOf(rowType);
            this.tableConfig =
                    HudiTableConfig.builder()
                            .tableName(TABLE_NAME)
                            .opType(WriteOperationType.UPSERT)
                            .recordKeyFields("id")
                            .partitionFields(partitionField)
                            .build();
            this.client =
                    new HoodieJavaWriteClient<>(
                            new HoodieJavaEngineContext(
                                    new HadoopStorageConfiguration(configuration)),
                            HoodieWriteConfig.newBuilder()
                                    .withPath(tablePath)
                                    .withSchema(schema.toString())
                                    .forTable(TABLE_NAME)
                                    .withParallelism(2, 2)
                                    .withDeleteParallelism(2)
                                    .withIndexConfig(
                                            HoodieIndexConfig.newBuilder()
                                                    .withIndexType(HoodieIndex.IndexType.BLOOM)
                                                    .build())
                                    .withCleanConfig(
                                            HoodieCleanConfig.newBuilder()
                                                    .withAutoClean(false)
                                                    .retainCommits(1)
                                                    .build())
                                    // The metadata table needs HDFS classes that are not on the
                                    // test classpath.
                                    .withMetadataConfig(
                                            HoodieMetadataConfig.newBuilder().enable(false).build())
                                    // The Java client loses the rows that an overwrite adds to an
                                    // existing small file.
                                    .withCompactionConfig(
                                            HoodieCompactionConfig.newBuilder()
                                                    .compactionSmallFileSize(0)
                                                    .build())
                                    .withAutoCommit(false)
                                    .withEmbeddedTimelineServerEnabled(false)
                                    .build());
        }

        private List<HoodieRecord<HoodieAvroPayload>> convert(SeaTunnelRow... rows) {
            HudiRecordConverter converter = new HudiRecordConverter();
            return Arrays.stream(rows)
                    .map(row -> converter.convertRow(schema, rowType, row, tableConfig))
                    .collect(Collectors.toList());
        }

        private void upsert(SeaTunnelRow... rows) {
            String instant = client.startCommit();
            List<WriteStatus> statuses = client.upsert(convert(rows), instant);
            Assertions.assertTrue(client.commit(instant, statuses));
        }

        private void insertOverwrite(SeaTunnelRow... rows) {
            String instant = HoodieActiveTimeline.createNewInstantTime();
            client.startCommitWithTime(instant, HoodieTimeline.REPLACE_COMMIT_ACTION);
            HoodieWriteMetadata<List<WriteStatus>> result =
                    ((HoodieJavaTable<HoodieAvroPayload>)
                                    HoodieJavaTable.<HoodieAvroPayload>create(
                                            client.getConfig(), client.getEngineContext()))
                            .insertOverwrite(client.getEngineContext(), instant, convert(rows));
            Assertions.assertTrue(
                    client.commit(
                            instant,
                            result.getWriteStatuses(),
                            Option.empty(),
                            HoodieTimeline.REPLACE_COMMIT_ACTION,
                            result.getPartitionToReplaceFileIds()));
        }

        private void writeWithoutCommit(SeaTunnelRow... rows) {
            client.upsert(convert(rows), client.startCommit());
        }

        private void clean() {
            client.clean();
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
