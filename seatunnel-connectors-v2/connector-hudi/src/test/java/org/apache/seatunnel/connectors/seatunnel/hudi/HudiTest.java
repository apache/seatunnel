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

package org.apache.seatunnel.connectors.seatunnel.hudi;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiTableConfig;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.client.HudiWriteClientProvider;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.HudiRecordConverter;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.writer.HudiRecordWriter;
import org.apache.seatunnel.connectors.seatunnel.hudi.util.HudiUtil;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hudi.avro.AvroSchemaUtils;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.client.common.HoodieJavaEngineContext;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieAvroRecord;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;
import org.apache.hudi.common.model.HoodieTableType;
import org.apache.hudi.common.model.WriteOperationType;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.common.util.StringUtils;
import org.apache.hudi.config.HoodieArchivalConfig;
import org.apache.hudi.config.HoodieIndexConfig;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.exception.HoodieKeyException;
import org.apache.hudi.index.HoodieIndex;
import org.apache.hudi.storage.hadoop.HadoopStorageConfiguration;
import org.apache.parquet.avro.AvroParquetReader;
import org.apache.parquet.hadoop.ParquetReader;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.api.table.type.BasicType.BOOLEAN_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.FLOAT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.INT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.LONG_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.AvroSchemaConverter.convertToSchema;
import static org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.RowDataToAvroConverters.createConverter;

/**
 * Checks Hudi schema and row conversion alongside the production append-key selection. The
 * generated key regression calls the connector converter rather than the local keyed-write fixture
 * helpers.
 */
public class HudiTest {

    @Test
    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "Local Hadoop writes require Windows native binaries, as in testWriteData")
    void testRealClientWritesAndCommitsUnderReturnedIdentity() throws Exception {
        java.nio.file.Path root = tempDir.resolve("authenticated");
        Map<String, Object> options = new HashMap<>();
        options.put("table_dfs_path", root.toUri().toString());
        options.put("table_name", "orders");
        options.put("record_key_fields", "id");
        options.put("precombine_field", "id");
        options.put("index_type", "INMEMORY");
        options.put("op_type", "UPSERT");
        options.put("batch_size", 1);
        options.put("kerberos_principal", "principal");
        options.put("kerberos_keytab_path", "keytab");
        HudiSinkConfig config = HudiSinkConfig.of(ReadonlyConfig.fromMap(options));
        HudiTableConfig table = config.getTableList().get(0);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(new String[] {"id"}, new SeaTunnelDataType[] {INT_TYPE});
        String path = root.resolve("default").resolve("orders").toUri().toString();
        HoodieTableMetaClient.withPropertyBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE)
                .setTableName("orders")
                .setRecordKeyFields("id")
                .setPreCombineField("id")
                .setTableCreateSchema(
                        convertToSchema(
                                        rowType,
                                        AvroSchemaUtils.getAvroRecordQualifiedName("orders"))
                                .toString())
                .setPayloadClassName(HoodieAvroPayload.class.getName())
                .initTable(new HadoopStorageConfiguration(new Configuration()), path);
        Configuration conf = new Configuration();
        conf.set("hadoop.security.authentication", "kerberos");
        UserGroupInformation user =
                Mockito.spy(UserGroupInformation.createRemoteUser("hudi-real-client"));
        HudiWriteClientProvider provider = new HudiWriteClientProvider(config, "orders", rowType);
        HudiRecordWriter writer = new HudiRecordWriter(table, provider, rowType);
        try {
            try (MockedStatic<UserGroupInformation> login =
                            Mockito.mockStatic(UserGroupInformation.class);
                    MockedStatic<HudiUtil> util =
                            Mockito.mockStatic(HudiUtil.class, Mockito.CALLS_REAL_METHODS)) {
                login.when(
                                () ->
                                        UserGroupInformation.loginUserFromKeytabAndReturnUGI(
                                                "principal", "keytab"))
                        .thenReturn(user);
                util.when(() -> HudiUtil.getConfiguration(null)).thenReturn(conf);
                writer.open();
            }
            writer.writeRecord(new SeaTunnelRow(new Object[] {1}));
            SeaTunnelRow deleted = new SeaTunnelRow(new Object[] {1});
            deleted.setRowKind(org.apache.seatunnel.api.table.type.RowKind.DELETE);
            writer.writeRecord(deleted);
            HoodieTableMetaClient metadata =
                    HoodieTableMetaClient.builder()
                            .setConf(new HadoopStorageConfiguration(new Configuration()))
                            .setBasePath(path)
                            .build();
            Assertions.assertEquals(
                    2,
                    metadata.getActiveTimeline()
                            .getCommitsTimeline()
                            .filterCompletedInstants()
                            .countInstants());
        } finally {
            writer.close();
        }
        Mockito.verify(user, Mockito.atLeastOnce()).checkTGTAndReloginFromKeytab();
        Mockito.verify(user).logoutUserFromKeytab();
    }

    /**
     * A partitioned INSERT without {@code record_key_fields} is the combination the converter has
     * to tolerate: the partition path comes from the configured partition field while the record
     * key is generated. This drives the real sink path (config, provider, writer, commit) instead
     * of only the converter, and asserts that the commit landed in the expected partition with the
     * expected payload.
     */
    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testPartitionedInsertWithoutRecordKeyFieldsCommitsPartitionAndPayload() throws Exception {
        String partitionedTable = "orders_partitioned";
        java.nio.file.Path root = tempDir.resolve("partitioned-insert");
        Map<String, Object> options = new HashMap<>();
        options.put("table_dfs_path", root.toUri().toString());
        options.put("table_name", partitionedTable);
        options.put("partition_fields", "dt");
        options.put("op_type", "INSERT");
        options.put("batch_size", 1);
        HudiSinkConfig config = HudiSinkConfig.of(ReadonlyConfig.fromMap(options));
        HudiTableConfig table = config.getTableList().get(0);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "payload", "dt"},
                        new SeaTunnelDataType[] {INT_TYPE, STRING_TYPE, STRING_TYPE});
        String path = root.resolve("default").resolve(partitionedTable).toUri().toString();
        Schema schema =
                convertToSchema(
                        rowType, AvroSchemaUtils.getAvroRecordQualifiedName(partitionedTable));
        Configuration conf = new Configuration();
        HoodieTableMetaClient.withPropertyBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE)
                .setTableName(partitionedTable)
                .setPartitionFields("dt")
                .setTableCreateSchema(schema.toString())
                .setPayloadClassName(HoodieAvroPayload.class.getName())
                .initTable(new HadoopStorageConfiguration(conf), path);

        HudiWriteClientProvider provider =
                new HudiWriteClientProvider(config, partitionedTable, rowType);
        HudiRecordWriter writer = new HudiRecordWriter(table, provider, rowType);
        try {
            writer.open();
            writer.writeRecord(new SeaTunnelRow(new Object[] {1, "first", "2026-12-02"}));
        } finally {
            writer.close();
        }

        HoodieTableMetaClient metadata =
                HoodieTableMetaClient.builder()
                        .setConf(new HadoopStorageConfiguration(conf))
                        .setBasePath(path)
                        .build();
        Assertions.assertEquals(
                1,
                metadata.getActiveTimeline()
                        .getCommitsTimeline()
                        .filterCompletedInstants()
                        .countInstants(),
                "the partitioned INSERT must commit exactly one instant");

        java.nio.file.Path partitionDir =
                java.nio.file.Paths.get(java.net.URI.create(path)).resolve("dt=2026-12-02");
        Assertions.assertTrue(
                Files.isDirectory(partitionDir),
                "the implicit-key INSERT must commit into the partition derived from dt, but "
                        + partitionDir
                        + " does not exist");
        List<java.nio.file.Path> dataFiles;
        try (Stream<java.nio.file.Path> listed = Files.list(partitionDir)) {
            dataFiles =
                    listed.filter(file -> file.getFileName().toString().endsWith(".parquet"))
                            .collect(Collectors.toList());
        }
        Assertions.assertEquals(
                1, dataFiles.size(), "the partition must hold exactly one data file: " + dataFiles);

        try (ParquetReader<GenericRecord> reader =
                AvroParquetReader.<GenericRecord>builder(
                                new org.apache.hadoop.fs.Path(dataFiles.get(0).toUri()))
                        .withConf(conf)
                        .build()) {
            GenericRecord committed = reader.read();
            Assertions.assertNotNull(committed, "the committed file must hold the written record");
            Assertions.assertEquals(1, committed.get("id"));
            Assertions.assertEquals("first", committed.get("payload").toString());
            Assertions.assertEquals("2026-12-02", committed.get("dt").toString());
            Assertions.assertNull(
                    reader.read(), "the partitioned INSERT must commit the record exactly once");
        }
    }

    protected static @TempDir java.nio.file.Path tempDir;
    private static final String tableName = "hudi";

    protected static final String DEFAULT_PARTITION_PATH = "default";
    public static final String DEFAULT_PARTITION_PATH_SEPARATOR = "/";
    protected static final String NULL_RECORDKEY_PLACEHOLDER = "__null__";
    protected static final String EMPTY_RECORDKEY_PLACEHOLDER = "__empty__";

    private static final String recordKeyFields = "int";

    private static final String partitionFields = "date";

    private static final SeaTunnelRowType seaTunnelRowType =
            new SeaTunnelRowType(
                    new String[] {
                        "bool",
                        "int",
                        "longValue",
                        "float",
                        "name",
                        "date",
                        "time",
                        "timestamp3",
                        "map",
                        "decimal"
                    },
                    new SeaTunnelDataType[] {
                        BOOLEAN_TYPE,
                        INT_TYPE,
                        LONG_TYPE,
                        FLOAT_TYPE,
                        STRING_TYPE,
                        LocalTimeType.LOCAL_DATE_TYPE,
                        LocalTimeType.LOCAL_TIME_TYPE,
                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                        new MapType(STRING_TYPE, LONG_TYPE),
                        new DecimalType(10, 5),
                    });

    @Test
    void testSchema() {
        Assertions.assertEquals(
                "{\"type\":\"record\",\"name\":\"hudi_record\",\"namespace\":\"hoodie.hudi\",\"fields\":[{\"name\":\"bool\",\"type\":[\"null\",\"boolean\"],\"default\":null},{\"name\":\"int\",\"type\":[\"null\",\"int\"],\"default\":null},{\"name\":\"longValue\",\"type\":[\"null\",\"long\"],\"default\":null},{\"name\":\"float\",\"type\":[\"null\",\"float\"],\"default\":null},{\"name\":\"name\",\"type\":[\"null\",\"string\"],\"default\":null},{\"name\":\"date\",\"type\":[\"null\",{\"type\":\"int\",\"logicalType\":\"date\"}],\"default\":null},{\"name\":\"time\",\"type\":[\"null\",{\"type\":\"int\",\"logicalType\":\"time-millis\"}],\"default\":null},{\"name\":\"timestamp3\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}],\"default\":null},{\"name\":\"map\",\"type\":[\"null\",{\"type\":\"map\",\"values\":[\"null\",\"long\"]}],\"default\":null},{\"name\":\"decimal\",\"type\":[\"null\",{\"type\":\"fixed\",\"name\":\"fixed\",\"namespace\":\"hoodie.hudi.hudi_record.decimal\",\"size\":5,\"logicalType\":\"decimal\",\"precision\":10,\"scale\":5}],\"default\":null}]}",
                getSchema());
    }

    /**
     * Rejects the omitted-key BULK_INSERT null dereference and reused append identities by
     * requiring distinct keys from the production converter for both supported append operations.
     */
    @Test
    void testGeneratedKeysForAppendOperationsWithoutConfiguredKey() {
        SeaTunnelRow row = new SeaTunnelRow(seaTunnelRowType.getTotalFields());
        row.setField(0, true);
        row.setField(1, 1);
        Set<String> keys = new HashSet<>();
        HudiRecordConverter converter = new HudiRecordConverter();

        for (WriteOperationType opType :
                Arrays.asList(WriteOperationType.INSERT, WriteOperationType.BULK_INSERT)) {
            HudiTableConfig tableConfig =
                    HudiTableConfig.builder().tableName(tableName).opType(opType).build();
            for (int index = 0; index < 2; index++) {
                String recordKey =
                        converter.getHoodieKey(row, seaTunnelRowType, tableConfig).getRecordKey();
                Assertions.assertEquals(36, recordKey.length());
                Assertions.assertTrue(keys.add(recordKey), "Duplicate generated record key");
            }
        }
    }

    @Test
    void testConvertNullableStructField() throws IOException {
        SeaTunnelRowType structType =
                new SeaTunnelRowType(
                        new String[] {"field1", "field2"},
                        new SeaTunnelDataType[] {STRING_TYPE, INT_TYPE});
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "payload"},
                        new SeaTunnelDataType[] {INT_TYPE, structType});
        Schema schema =
                convertToSchema(rowType, AvroSchemaUtils.getAvroRecordQualifiedName(tableName));

        Assertions.assertEquals(Schema.Type.RECORD, schema.getType());
        Assertions.assertEquals(Schema.Type.UNION, schema.getField("payload").schema().getType());

        SeaTunnelRow nullStructRow = new SeaTunnelRow(2);
        nullStructRow.setField(0, 1);
        nullStructRow.setField(1, null);

        GenericRecord nullStructRecord = convertToAvroRecord(schema, rowType, nullStructRow);
        Assertions.assertNull(nullStructRecord.get("payload"));
        writeAvroRecord(schema, nullStructRecord);

        SeaTunnelRow struct = new SeaTunnelRow(2);
        struct.setField(0, "value");
        struct.setField(1, 100);

        SeaTunnelRow structRow = new SeaTunnelRow(2);
        structRow.setField(0, 2);
        structRow.setField(1, struct);

        GenericRecord structRecord = convertToAvroRecord(schema, rowType, structRow);
        GenericRecord payload = (GenericRecord) structRecord.get("payload");
        Assertions.assertEquals("value", payload.get("field1").toString());
        Assertions.assertEquals(100, payload.get("field2"));
        writeAvroRecord(schema, structRecord);
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    void testWriteData() throws IOException {
        String tablePath = tempDir.toString();
        HoodieTableMetaClient.withPropertyBuilder()
                .setTableType(HoodieTableType.COPY_ON_WRITE)
                .setTableName(tableName)
                .setPayloadClassName(HoodieAvroPayload.class.getName())
                .initTable(new HadoopStorageConfiguration(new Configuration()), tablePath);

        HoodieWriteConfig cfg =
                HoodieWriteConfig.newBuilder()
                        .withPath(tablePath)
                        .withSchema(getSchema())
                        .withParallelism(2, 2)
                        .withDeleteParallelism(2)
                        .forTable(tableName)
                        .withIndexConfig(
                                HoodieIndexConfig.newBuilder()
                                        .withIndexType(HoodieIndex.IndexType.INMEMORY)
                                        .build())
                        .withArchivalConfig(
                                HoodieArchivalConfig.newBuilder()
                                        .archiveCommitsWith(11, 25)
                                        .build())
                        .withAutoCommit(false)
                        .withEmbeddedTimelineServerEnabled(false)
                        .build();

        try (HoodieJavaWriteClient<HoodieAvroPayload> javaWriteClient =
                new HoodieJavaWriteClient<>(
                        new HoodieJavaEngineContext(
                                new HadoopStorageConfiguration(new Configuration())),
                        cfg)) {
            SeaTunnelRow expected = new SeaTunnelRow(12);
            Timestamp timestamp3 = Timestamp.valueOf("1990-10-14 12:12:43.123");
            expected.setField(0, true);
            expected.setField(1, 45536);
            expected.setField(2, 1238123899121L);
            expected.setField(3, 33.333F);
            expected.setField(4, "asdlkjasjkdla998y1122");
            expected.setField(5, LocalDate.parse("1990-10-14"));
            expected.setField(6, LocalTime.parse("12:12:43"));
            expected.setField(7, timestamp3.toLocalDateTime());
            Map<String, Long> map = new HashMap<>();
            map.put("element", 123L);
            expected.setField(8, map);
            expected.setField(9, BigDecimal.valueOf(10.121));
            String instantTime = javaWriteClient.startCommit();
            List<HoodieRecord<HoodieAvroPayload>> hoodieRecords = new ArrayList<>();
            hoodieRecords.add(convertRow(expected));
            List<WriteStatus> insert = javaWriteClient.insert(hoodieRecords, instantTime);

            javaWriteClient.commit(instantTime, insert);
        }
    }

    private String getSchema() {
        return convertToSchema(
                        seaTunnelRowType, AvroSchemaUtils.getAvroRecordQualifiedName(tableName))
                .toString();
    }

    private HoodieRecord<HoodieAvroPayload> convertRow(SeaTunnelRow element) {
        GenericRecord rec =
                new GenericData.Record(
                        new Schema.Parser()
                                .parse(
                                        convertToSchema(
                                                        seaTunnelRowType,
                                                        AvroSchemaUtils.getAvroRecordQualifiedName(
                                                                tableName))
                                                .toString()));
        for (int i = 0; i < seaTunnelRowType.getTotalFields(); i++) {
            rec.put(
                    seaTunnelRowType.getFieldNames()[i],
                    createConverter(seaTunnelRowType.getFieldType(i))
                            .convert(
                                    convertToSchema(
                                            seaTunnelRowType.getFieldType(i),
                                            AvroSchemaUtils.getAvroRecordQualifiedName(tableName)
                                                    + "."
                                                    + seaTunnelRowType.getFieldNames()[i]),
                                    element.getField(i)));
        }

        return new HoodieAvroRecord<>(
                getHoodieKey(element, seaTunnelRowType), new HoodieAvroPayload(Option.of(rec)));
    }

    private GenericRecord convertToAvroRecord(
            Schema schema, SeaTunnelRowType rowType, SeaTunnelRow element) throws IOException {
        HudiTableConfig tableConfig =
                HudiTableConfig.builder()
                        .tableName(tableName)
                        .opType(WriteOperationType.INSERT)
                        .build();
        HoodieRecord<HoodieAvroPayload> record =
                new HudiRecordConverter().convertRow(schema, rowType, element, tableConfig);
        return (GenericRecord) record.getData().getInsertValue(schema).get();
    }

    private void writeAvroRecord(Schema schema, GenericRecord record) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(schema).write(record, encoder);
        encoder.flush();
    }

    private HoodieKey getHoodieKey(SeaTunnelRow element, SeaTunnelRowType seaTunnelRowType) {
        String partitionPath = getRecordPartitionPath(element, seaTunnelRowType);
        String rowKey = getRecordKey(element, seaTunnelRowType);
        return new HoodieKey(rowKey, partitionPath);
    }

    private String getRecordKey(SeaTunnelRow element, SeaTunnelRowType seaTunnelRowType) {
        boolean keyIsNullEmpty = true;
        StringBuilder recordKey = new StringBuilder();
        for (String recordKeyField : recordKeyFields.split(",")) {
            String recordKeyValue =
                    getNestedFieldValAsString(element, seaTunnelRowType, recordKeyField);
            recordKeyField = recordKeyField.toLowerCase();
            if (recordKeyValue == null) {
                recordKey
                        .append(recordKeyField)
                        .append(":")
                        .append(NULL_RECORDKEY_PLACEHOLDER)
                        .append(",");
            } else if (recordKeyValue.isEmpty()) {
                recordKey
                        .append(recordKeyField)
                        .append(":")
                        .append(EMPTY_RECORDKEY_PLACEHOLDER)
                        .append(",");
            } else {
                recordKey.append(recordKeyField).append(":").append(recordKeyValue).append(",");
                keyIsNullEmpty = false;
            }
        }
        recordKey.deleteCharAt(recordKey.length() - 1);
        if (keyIsNullEmpty) {
            throw new HoodieKeyException(
                    "recordKey values: \""
                            + recordKey
                            + "\" for fields: "
                            + recordKeyFields
                            + " cannot be entirely null or empty.");
        }
        return recordKey.toString();
    }

    private String getRecordPartitionPath(SeaTunnelRow element, SeaTunnelRowType seaTunnelRowType) {

        StringBuilder partitionPath = new StringBuilder();
        String[] avroPartitionPathFields = partitionFields.split(",");
        for (String partitionPathField : avroPartitionPathFields) {
            String fieldVal =
                    getNestedFieldValAsString(element, seaTunnelRowType, partitionPathField);
            if (fieldVal == null || fieldVal.isEmpty()) {
                partitionPath.append(partitionPathField).append("=").append(DEFAULT_PARTITION_PATH);
            } else {
                partitionPath.append(partitionPathField).append("=").append(fieldVal);
            }
            partitionPath.append(DEFAULT_PARTITION_PATH_SEPARATOR);
        }
        partitionPath.deleteCharAt(partitionPath.length() - 1);
        return partitionPath.toString();
    }

    private String getNestedFieldValAsString(
            SeaTunnelRow element, SeaTunnelRowType seaTunnelRowType, String fieldName) {
        Object value = null;

        if (Arrays.stream(seaTunnelRowType.getFieldNames())
                .collect(Collectors.toList())
                .contains(fieldName)) {
            value = element.getField(seaTunnelRowType.indexOf(fieldName));
        }
        return StringUtils.objToString(value);
    }
}
