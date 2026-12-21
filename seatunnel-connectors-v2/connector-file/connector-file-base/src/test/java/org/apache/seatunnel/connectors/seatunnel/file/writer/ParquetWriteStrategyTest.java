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

package org.apache.seatunnel.connectors.seatunnel.file.writer;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.ParquetWriteStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.ParquetReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.util.LocalFileSystemConf;

import org.apache.avro.LogicalTypes;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

@Slf4j
public class ParquetWriteStrategyTest {
    private static final String TMP_PATH = "file:///tmp/seatunnel/parquet/int96/test";

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testCloseWriterWhenRollingFile() throws Exception {
        String tmpPath = "file:///tmp/seatunnel/parquet/rolling/test-" + System.nanoTime();
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/rolling");
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());
        writeConfig.put("batch_size", 1);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        ParquetWriteStrategy writeStrategy =
                new ParquetWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rowType));
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
        writeStrategy.init(hadoopConf, "rolling-test", "rolling-test", 0);
        writeStrategy.beginTransaction(1L);

        writeStrategy.write(new SeaTunnelRow(new Object[] {"first"}));
        writeStrategy.write(new SeaTunnelRow(new Object[] {"second"}));

        ParquetReadStrategy readStrategy = new ParquetReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(tmpPath);
        Assertions.assertEquals(1, readFiles.size());
        String rolledFile = readFiles.get(0);
        Assertions.assertTrue(rolledFile.endsWith("_0.parquet"));
        readStrategy.getSeaTunnelRowTypeInfo(rolledFile);
        List<String> values = new ArrayList<>();
        readStrategy.read(rolledFile, "test", collectorForFirstField(values));
        Assertions.assertEquals(Arrays.asList("first"), values);

        writeStrategy.finishAndCloseFile();
        writeStrategy.close();
        Assertions.assertEquals(2, readStrategy.getFileNamesByPath(tmpPath).size());
        readStrategy.close();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetWriteInt96() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/int96");
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());
        writeConfig.put("parquet_avro_write_timestamp_as_int96", "true");
        writeConfig.put("parquet_avro_write_fixed_as_int96", Arrays.asList("F3_Bytes"));

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"f1_text", "f2_timestamp", "F3_Bytes", "createTime"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            PrimitiveByteArrayType.INSTANCE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        ParquetWriteStrategy writeStrategy = new ParquetWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            "test", LocalDateTime.now(), new byte[12], LocalDateTime.now()
                        }));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        ParquetReadStrategy readStrategy = new ParquetReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(TMP_PATH);
        Assertions.assertEquals(1, readFiles.size());
        String readFilePath = readFiles.get(0);
        try (ParquetFileReader reader =
                ParquetFileReader.open(
                        HadoopInputFile.fromPath(
                                new org.apache.hadoop.fs.Path(readFilePath),
                                new Configuration()))) {
            FileMetaData metadata = reader.getFooter().getFileMetaData();
            Type f1Type = metadata.getSchema().getType("f1_text");
            Assertions.assertEquals(
                    PrimitiveType.PrimitiveTypeName.BINARY,
                    f1Type.asPrimitiveType().getPrimitiveTypeName());
            Assertions.assertEquals(
                    LogicalTypeAnnotation.stringType(), f1Type.getLogicalTypeAnnotation());

            Type f2Type = metadata.getSchema().getType("f2_timestamp");
            Assertions.assertEquals(
                    PrimitiveType.PrimitiveTypeName.INT96,
                    f2Type.asPrimitiveType().getPrimitiveTypeName());
            Type f3Type = metadata.getSchema().getType("f3_bytes");
            Assertions.assertEquals(
                    PrimitiveType.PrimitiveTypeName.INT96,
                    f3Type.asPrimitiveType().getPrimitiveTypeName());
            Type createTimeType = metadata.getSchema().getType("createtime");
            Assertions.assertEquals(
                    PrimitiveType.PrimitiveTypeName.INT96,
                    createTimeType.asPrimitiveType().getPrimitiveTypeName());
        }

        SeaTunnelRowType readRowType = readStrategy.getSeaTunnelRowTypeInfo(readFilePath);
        Assertions.assertEquals(
                BasicType.STRING_TYPE.getSqlType(), readRowType.getFieldType(0).getSqlType());
        Assertions.assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE.getSqlType(),
                readRowType.getFieldType(1).getSqlType());
        Assertions.assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE.getSqlType(),
                readRowType.getFieldType(2).getSqlType());
        Assertions.assertEquals(
                LocalTimeType.LOCAL_DATE_TIME_TYPE.getSqlType(),
                readRowType.getFieldType(3).getSqlType());
        List<SeaTunnelRow> readRows = new ArrayList<>();
        Collector<SeaTunnelRow> readCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        Assertions.assertTrue(record.getField(0) instanceof String);
                        Assertions.assertTrue(record.getField(1) instanceof LocalDateTime);
                        Assertions.assertTrue(record.getField(2) instanceof LocalDateTime);
                        Assertions.assertTrue(record.getField(3) instanceof LocalDateTime);
                        readRows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                };
        readStrategy.read(readFilePath, "test", readCollector);
        Assertions.assertEquals(1, readRows.size());
        readStrategy.close();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetWriteInt96WithMixedCaseTimestampColumn() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH + "-mixed-case");
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/int96-mixed-case");
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());
        writeConfig.put("parquet_avro_write_timestamp_as_int96", "true");

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"createTime"},
                        new SeaTunnelDataType[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        ParquetWriteStrategy writeStrategy = new ParquetWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(new SeaTunnelRow(new Object[] {LocalDateTime.now()}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        ParquetReadStrategy readStrategy = new ParquetReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(TMP_PATH + "-mixed-case");
        Assertions.assertEquals(1, readFiles.size());
        try (ParquetFileReader reader =
                ParquetFileReader.open(
                        HadoopInputFile.fromPath(
                                new org.apache.hadoop.fs.Path(readFiles.get(0)),
                                new Configuration()))) {
            FileMetaData metadata = reader.getFooter().getFileMetaData();
            Type createTimeType = metadata.getSchema().getType("createtime");
            Assertions.assertEquals(
                    PrimitiveType.PrimitiveTypeName.INT96,
                    createTimeType.asPrimitiveType().getPrimitiveTypeName());
        }
        readStrategy.close();
    }

    private static Collector<SeaTunnelRow> collectorForFirstField(List<String> values) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                values.add((String) record.getField(0));
            }

            @Override
            public Object getCheckpointLock() {
                return null;
            }
        };
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetWriteInt96IsUnaffectedByANonGregorianDefaultLocale() throws Exception {
        // INT96 is written by converting the value through java.util.Calendar. Calendar.getInstance
        // consults the default locale as well as the time zone, and the locale selects the calendar
        // system, so under a Thai default JVM locale it returns a BuddhistCalendar whose
        // get(Calendar.YEAR) is the Buddhist year. That value was previously used as a Gregorian
        // year, writing the timestamp 543 years in the future into the file with no error.
        //
        // The existing INT96 tests above cannot catch this: they assert the parquet schema types
        // and write LocalDateTime.now(), never comparing a round-tripped value.
        LocalDateTime value = LocalDateTime.of(2024, 3, 15, 13, 45, 30);
        Locale previous = Locale.getDefault();
        LocalDateTime underUs;
        LocalDateTime underTh;
        LocalDateTime underJa;
        try {
            Locale.setDefault(Locale.US);
            underUs = int96RoundTrip("locale-us", value);
            // Plain th_TH is enough; no -u-ca-buddhist extension is needed. This is what an OS
            // locale or -Duser.language=th -Duser.country=TH gives. BuddhistCalendar reports
            // get(Calendar.YEAR) as 2567 for 2024.
            Locale.setDefault(new Locale("th", "TH"));
            underTh = int96RoundTrip("locale-th", value);
            // A second, differently shaped calendar system: JapaneseImperialCalendar reports
            // get(Calendar.YEAR) as the era year, 6 for Reiwa 6, rather than an offset year.
            Locale.setDefault(Locale.forLanguageTag("ja-JP-u-ca-japanese"));
            underJa = int96RoundTrip("locale-ja", value);
        } finally {
            Locale.setDefault(previous);
        }

        Assertions.assertEquals(value, underUs, "the en_US round trip must be exact");
        Assertions.assertEquals(
                value,
                underTh,
                "the th_TH round trip must be exact; a Buddhist year written as a Gregorian one "
                        + "shifts the persisted timestamp by 543 years");
        Assertions.assertEquals(
                value,
                underJa,
                "the ja-JP-u-ca-japanese round trip must be exact; an imperial era year written "
                        + "as a Gregorian one moves the persisted timestamp to year 6");

        // The time of day travels through the same Calendar and is asserted in its own right,
        // not only as part of the value above.
        Assertions.assertEquals(value.toLocalTime(), underUs.toLocalTime(), "en_US time of day");
        Assertions.assertEquals(value.toLocalTime(), underTh.toLocalTime(), "th_TH time of day");
        Assertions.assertEquals(
                value.toLocalTime(), underJa.toLocalTime(), "ja-JP-u-ca-japanese time of day");
    }

    /** Writes one timestamp as INT96 and reads it back, returning the round-tripped value. */
    private static LocalDateTime int96RoundTrip(String tag, LocalDateTime value) throws Exception {
        String tmpPath = TMP_PATH + "-" + tag;
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/int96-" + tag);
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());
        writeConfig.put("parquet_avro_write_timestamp_as_int96", "true");

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"f2_timestamp"},
                        new SeaTunnelDataType[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        ParquetWriteStrategy writeStrategy = new ParquetWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, tag, tag, 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(new SeaTunnelRow(new Object[] {value}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        ParquetReadStrategy readStrategy = new ParquetReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(tmpPath);
        Assertions.assertEquals(1, readFiles.size());
        readStrategy.getSeaTunnelRowTypeInfo(readFiles.get(0));
        List<SeaTunnelRow> readRows = new ArrayList<>();
        readStrategy.read(
                readFiles.get(0),
                "",
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        readRows.add(record);
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                });
        readStrategy.close();
        Assertions.assertEquals(1, readRows.size());
        return (LocalDateTime) readRows.get(0).getField(0);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testReusesDataModelSkipsAllocationOnWriterCacheHitAndRemainsSerializable()
            throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH + "-cache");
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/cache");
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        ParquetWriteStrategy strategy =
                new ParquetWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rowType));
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        strategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType));
        strategy.init(hadoopConf, "cache-test", "cache-test", 0);

        Field beingWrittenWriterField =
                ParquetWriteStrategy.class.getDeclaredField("beingWrittenWriter");
        beingWrittenWriterField.setAccessible(true);
        LinkedHashMap<String, ParquetWriter<GenericRecord>> writers =
                (LinkedHashMap<String, ParquetWriter<GenericRecord>>)
                        beingWrittenWriterField.get(strategy);

        Field dataModelField = ParquetWriteStrategy.class.getDeclaredField("dataModel");
        dataModelField.setAccessible(true);

        ParquetWriter<GenericRecord> mockWriter = Mockito.mock(ParquetWriter.class);
        String cachedPath = "file:///tmp/seatunnel/parquet/cache/part-0.parquet";
        writers.put(cachedPath, mockWriter);

        // Cache hit on existing writer must not allocate GenericData
        Assertions.assertSame(mockWriter, strategy.getOrCreateOutputStream(cachedPath));
        Assertions.assertNull(
                dataModelField.get(strategy),
                "dataModel must not be allocated when returning an already-open writer");

        // Lazy initialization creates and reuses a single GenericData instance
        Method getOrCreateDataModel =
                ParquetWriteStrategy.class.getDeclaredMethod("getOrCreateDataModel");
        getOrCreateDataModel.setAccessible(true);
        GenericData firstModel = (GenericData) getOrCreateDataModel.invoke(strategy);
        GenericData secondModel = (GenericData) getOrCreateDataModel.invoke(strategy);
        Assertions.assertNotNull(firstModel);
        Assertions.assertSame(firstModel, secondModel);
        Assertions.assertNotNull(firstModel.getConversionFor(LogicalTypes.decimal(10, 2)));
        Assertions.assertNotNull(firstModel.getConversionFor(LogicalTypes.date()));
        Assertions.assertNull(firstModel.getConversionFor(LogicalTypes.localTimestampMillis()));

        // Strategy must remain Java-serializable even after dataModel has been initialized
        writers.clear();
        ParquetWriteStrategy freshStrategy =
                new ParquetWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rowType));
        getOrCreateDataModel.invoke(freshStrategy);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(freshStrategy);
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            ParquetWriteStrategy deserialized = (ParquetWriteStrategy) ois.readObject();
            Assertions.assertNull(dataModelField.get(deserialized));
            Assertions.assertNotNull(getOrCreateDataModel.invoke(deserialized));
        }

        strategy.close();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testNestedRowSchemaCachedAndClearedOnFinishAndSchemaChange() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH + "-nested");
        writeConfig.put("path", "file:///tmp/seatunnel/parquet/nested");
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());

        SeaTunnelRowType nestedType =
                new SeaTunnelRowType(
                        new String[] {"id", "UserName"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        SeaTunnelRowType rootType =
                new SeaTunnelRowType(new String[] {"user"}, new SeaTunnelDataType[] {nestedType});

        ParquetWriteStrategy strategy =
                new ParquetWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rootType));
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        strategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", rootType));
        strategy.init(hadoopConf, "nested-test", "nested-test", 0);

        Method resolveObject =
                ParquetWriteStrategy.class.getDeclaredMethod(
                        "resolveObject", String.class, Object.class, SeaTunnelDataType.class);
        resolveObject.setAccessible(true);

        GenericRecord firstRecord =
                (GenericRecord)
                        resolveObject.invoke(
                                strategy,
                                "user",
                                new SeaTunnelRow(new Object[] {1, "alice"}),
                                nestedType);
        GenericRecord secondRecord =
                (GenericRecord)
                        resolveObject.invoke(
                                strategy,
                                "user",
                                new SeaTunnelRow(new Object[] {2, "bob"}),
                                nestedType);

        Assertions.assertEquals(1, firstRecord.get("id"));
        Assertions.assertEquals("alice", firstRecord.get("username"));
        Assertions.assertEquals(2, secondRecord.get("id"));
        Assertions.assertEquals("bob", secondRecord.get("username"));
        Assertions.assertSame(
                firstRecord.getSchema(),
                secondRecord.getSchema(),
                "nested ROW Avro Schema should be reused from cache across rows");

        Field cacheField = ParquetWriteStrategy.class.getDeclaredField("nestedSchemaCache");
        cacheField.setAccessible(true);
        Map<SeaTunnelRowType, ?> cache = (Map<SeaTunnelRowType, ?>) cacheField.get(strategy);
        Assertions.assertEquals(1, cache.size());

        strategy.finishAndCloseFile();
        Assertions.assertTrue(
                cache.isEmpty(), "nestedSchemaCache must be cleared on finishAndCloseFile");

        // Re-populate and verify onSchemaChanged also clears cached nested schemas
        resolveObject.invoke(
                strategy, "user", new SeaTunnelRow(new Object[] {3, "carol"}), nestedType);
        Assertions.assertEquals(1, cache.size());

        Method onSchemaChanged = ParquetWriteStrategy.class.getDeclaredMethod("onSchemaChanged");
        onSchemaChanged.setAccessible(true);
        onSchemaChanged.invoke(strategy);
        Assertions.assertTrue(
                cache.isEmpty(), "nestedSchemaCache must be cleared on onSchemaChanged");

        strategy.close();
    }

    @Test
    public void testNestedRowDecimalDateRoundTripAcrossFileRollAndSchemaChange(
            @TempDir Path directory) throws Exception {
        String tmpPath = directory.resolve("pending").toUri().toString();
        String outputPath = directory.resolve("output").toUri().toString();

        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", tmpPath);
        writeConfig.put("path", outputPath);
        writeConfig.put("file_format_type", FileFormat.PARQUET.name());
        writeConfig.put("batch_size", 2);
        writeConfig.put("schema_evolution_enabled", true);

        SeaTunnelRowType nestedTypeV1 =
                new SeaTunnelRowType(
                        new String[] {"user_id", "UserName", "balance", "active_date"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TYPE
                        });
        SeaTunnelRowType rootTypeV1 =
                new SeaTunnelRowType(
                        new String[] {"id", "amount", "biz_date", "profile"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TYPE,
                            nestedTypeV1
                        });

        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT) {
                    @Override
                    public String getFsHdfsImpl() {
                        return OrcWriteStrategyTest.JavaLocalFileSystem.class.getName();
                    }
                };

        TableIdentifier tableId = TableIdentifier.of("test", null, null, "nested_round_trip");
        ParquetWriteStrategy strategy =
                new ParquetWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), rootTypeV1));
        strategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable(
                        "test", null, null, "nested_round_trip", rootTypeV1));
        strategy.init(hadoopConf, "nested-rt", "nested-rt", 0);
        strategy.beginTransaction(1L);

        // Phase 1: 3 rows with batch_size=2 exercises writer creation, file rolling, and
        // GenericData/nested schema reuse across files (including null nested fields).
        strategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            1,
                            new BigDecimal("12.34"),
                            LocalDate.of(2026, 1, 15),
                            new SeaTunnelRow(
                                    new Object[] {
                                        101,
                                        "alice",
                                        new BigDecimal("100.50"),
                                        LocalDate.of(2026, 1, 1)
                                    })
                        }));
        strategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            2,
                            new BigDecimal("56.78"),
                            LocalDate.of(2026, 2, 20),
                            new SeaTunnelRow(
                                    new Object[] {
                                        102,
                                        "bob",
                                        new BigDecimal("200.25"),
                                        LocalDate.of(2026, 2, 2)
                                    })
                        }));
        // Rolls to part-1 under the same strategy and transaction
        strategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            3,
                            new BigDecimal("90.10"),
                            LocalDate.of(2026, 3, 25),
                            new SeaTunnelRow(
                                    new Object[] {103, null, null, LocalDate.of(2026, 3, 3)})
                        }));

        // Phase 2: apply public schema change widening DECIMAL scale (2 -> 3) and evolving the
        // nested ROW schema to verify cache invalidation at the real write/read boundary.
        SeaTunnelRowType nestedTypeV2 =
                new SeaTunnelRowType(
                        new String[] {"user_id", "UserName", "balance", "active_date", "tier"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            new DecimalType(12, 3),
                            LocalTimeType.LOCAL_DATE_TYPE,
                            BasicType.STRING_TYPE
                        });
        PhysicalColumn widenedAmount =
                PhysicalColumn.builder()
                        .name("amount")
                        .dataType(new DecimalType(12, 3))
                        .nullable(true)
                        .build();
        PhysicalColumn evolvedProfile =
                PhysicalColumn.builder()
                        .name("profile")
                        .dataType(nestedTypeV2)
                        .nullable(true)
                        .build();
        strategy.applySchemaChange(
                new AlterTableColumnsEvent(
                        tableId,
                        Arrays.asList(
                                AlterTableModifyColumnEvent.modify(tableId, widenedAmount),
                                AlterTableModifyColumnEvent.modify(tableId, evolvedProfile))));
        strategy.beginTransaction(2L);

        strategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            4,
                            new BigDecimal("123.456"),
                            LocalDate.of(2026, 4, 10),
                            new SeaTunnelRow(
                                    new Object[] {
                                        104,
                                        "carol",
                                        new BigDecimal("300.125"),
                                        LocalDate.of(2026, 4, 4),
                                        "gold"
                                    })
                        }));
        strategy.write(
                new SeaTunnelRow(
                        new Object[] {
                            5,
                            new BigDecimal("789.012"),
                            LocalDate.of(2026, 5, 11),
                            new SeaTunnelRow(
                                    new Object[] {
                                        105,
                                        "dave",
                                        new BigDecimal("400.875"),
                                        LocalDate.of(2026, 5, 5),
                                        "silver"
                                    })
                        }));

        strategy.finishAndCloseFile();
        strategy.close();

        List<String> files;
        try (Stream<Path> paths = Files.walk(directory.resolve("pending"))) {
            files =
                    paths.filter(path -> path.toString().endsWith(".parquet"))
                            .map(path -> path.toUri().toString())
                            .collect(Collectors.toList());
        }
        Assertions.assertEquals(
                4,
                files.size(),
                "expected 4 Parquet files (2 rolled pre-ALTER files + 2 rolled post-ALTER files)");

        Map<Integer, SeaTunnelRow> rowsById = new HashMap<>();
        int preAlterFiles = 0;
        int postAlterFiles = 0;
        for (String file : files) {
            ParquetReadStrategy reader = new ParquetReadStrategy();
            reader.init(hadoopConf);
            SeaTunnelRowType fileSchema = reader.getSeaTunnelRowTypeInfo(file);
            DecimalType amountType = (DecimalType) fileSchema.getFieldType(1);
            Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, fileSchema.getFieldType(2));
            SeaTunnelRowType profileType = (SeaTunnelRowType) fileSchema.getFieldType(3);

            List<SeaTunnelRow> fileRows = new ArrayList<>();
            reader.read(
                    file,
                    "nested_round_trip",
                    new Collector<SeaTunnelRow>() {
                        @Override
                        public void collect(SeaTunnelRow record) {
                            fileRows.add(record);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return null;
                        }
                    });
            reader.close();

            if (profileType.getTotalFields() == 4) {
                preAlterFiles++;
                Assertions.assertEquals(new DecimalType(10, 2), amountType);
                Assertions.assertEquals(new DecimalType(10, 2), profileType.getFieldType(2));
                Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, profileType.getFieldType(3));
            } else {
                postAlterFiles++;
                Assertions.assertEquals(5, profileType.getTotalFields());
                Assertions.assertEquals(new DecimalType(12, 3), amountType);
                Assertions.assertEquals(new DecimalType(12, 3), profileType.getFieldType(2));
                Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, profileType.getFieldType(3));
                Assertions.assertEquals("tier", profileType.getFieldName(4));
            }

            for (SeaTunnelRow row : fileRows) {
                rowsById.put((Integer) row.getField(0), row);
            }
        }

        Assertions.assertEquals(2, preAlterFiles, "expected 2 rolled pre-ALTER Parquet files");
        Assertions.assertEquals(2, postAlterFiles, "expected 2 rolled post-ALTER Parquet files");
        Assertions.assertEquals(5, rowsById.size(), "expected all 5 rows read back");

        SeaTunnelRow row1 = rowsById.get(1);
        Assertions.assertEquals(new BigDecimal("12.34"), row1.getField(1));
        Assertions.assertEquals(LocalDate.of(2026, 1, 15), row1.getField(2));
        SeaTunnelRow profile1 = (SeaTunnelRow) row1.getField(3);
        Assertions.assertEquals(101, profile1.getField(0));
        Assertions.assertEquals("alice", profile1.getField(1));
        Assertions.assertEquals(new BigDecimal("100.50"), profile1.getField(2));
        Assertions.assertEquals(LocalDate.of(2026, 1, 1), profile1.getField(3));

        SeaTunnelRow row3 = rowsById.get(3);
        Assertions.assertEquals(new BigDecimal("90.10"), row3.getField(1));
        Assertions.assertEquals(LocalDate.of(2026, 3, 25), row3.getField(2));
        SeaTunnelRow profile3 = (SeaTunnelRow) row3.getField(3);
        Assertions.assertEquals(103, profile3.getField(0));
        Assertions.assertNull(profile3.getField(1));
        Assertions.assertNull(profile3.getField(2));
        Assertions.assertEquals(LocalDate.of(2026, 3, 3), profile3.getField(3));

        SeaTunnelRow row4 = rowsById.get(4);
        Assertions.assertEquals(new BigDecimal("123.456"), row4.getField(1));
        Assertions.assertEquals(LocalDate.of(2026, 4, 10), row4.getField(2));
        SeaTunnelRow profile4 = (SeaTunnelRow) row4.getField(3);
        Assertions.assertEquals(104, profile4.getField(0));
        Assertions.assertEquals("carol", profile4.getField(1));
        Assertions.assertEquals(new BigDecimal("300.125"), profile4.getField(2));
        Assertions.assertEquals(LocalDate.of(2026, 4, 4), profile4.getField(3));
        Assertions.assertEquals("gold", profile4.getField(4));

        SeaTunnelRow row5 = rowsById.get(5);
        Assertions.assertEquals(new BigDecimal("789.012"), row5.getField(1));
        Assertions.assertEquals(LocalDate.of(2026, 5, 11), row5.getField(2));
        SeaTunnelRow profile5 = (SeaTunnelRow) row5.getField(3);
        Assertions.assertEquals(105, profile5.getField(0));
        Assertions.assertEquals("dave", profile5.getField(1));
        Assertions.assertEquals(new BigDecimal("400.875"), profile5.getField(2));
        Assertions.assertEquals(LocalDate.of(2026, 5, 5), profile5.getField(3));
        Assertions.assertEquals("silver", profile5.getField(4));
    }
}
