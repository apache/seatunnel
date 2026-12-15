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

package org.apache.seatunnel.connectors.seatunnel.file.source.reader;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.ParquetFileSplitStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.util.LocalFileSystemConf;

import org.apache.avro.Conversions;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericArray;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSInputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.filter2.predicate.FilterApi;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetInputFormat;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.ReadSupport;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupWriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.DelegatingPositionOutputStream;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.Types;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;

@Slf4j
public class ParquetReadStrategyTest {
    @TempDir java.nio.file.Path projectionDirectory;

    @Test
    void testProjectionFixtureOutputPreservesPositionAndCreateMode() throws Exception {
        Path path = new Path(projectionDirectory.resolve("output.parquet").toUri());
        OutputFile file = new ProjectionOutputFile(path);
        try (PositionOutputStream output = file.create(0)) {
            output.write(1);
            output.write(new byte[] {2, 3, 4}, 0, 2);
            Assertions.assertEquals(3, output.getPos());
        }
        Assertions.assertThrows(FileAlreadyExistsException.class, () -> file.create(0));
        try (PositionOutputStream output = file.createOrOverwrite(0)) {
            Assertions.assertEquals(0, output.getPos());
            output.write(new byte[] {5, 6});
            Assertions.assertEquals(2, output.getPos());
        }
        Assertions.assertArrayEquals(
                new byte[] {5, 6}, Files.readAllBytes(Paths.get(path.toUri())));
    }

    /** Writes projection fixtures without Hadoop's platform-specific local permission helpers. */
    private static class ProjectionOutputFile implements OutputFile {
        private final java.nio.file.Path path;

        private ProjectionOutputFile(Path path) {
            this.path = Paths.get(path.toUri());
        }

        @Override
        public PositionOutputStream create(long blockSizeHint) throws IOException {
            return open(StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW);
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
            return open(
                    StandardOpenOption.WRITE,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING);
        }

        private PositionOutputStream open(StandardOpenOption... options) throws IOException {
            FileChannel channel = FileChannel.open(path, options);
            return new DelegatingPositionOutputStream(Channels.newOutputStream(channel)) {
                @Override
                public long getPos() throws IOException {
                    return channel.position();
                }
            };
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0;
        }
    }

    @Test
    void testProjectionRetainsAvroSchemaMetadataAndEmptyInput() throws Exception {
        Schema schema =
                new Schema.Parser()
                        .parse(
                                "{\"type\":\"record\",\"name\":\"Named\","
                                        + "\"namespace\":\"example\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},"
                                        + "{\"name\":\"text\",\"type\":\"string\",\"aliases\":[\"old_text\"]},"
                                        + "{\"name\":\"unused\",\"type\":[\"null\",\"string\"],\"default\":null}]}");
        for (boolean empty : new boolean[] {false, true}) {
            Path file = new Path(projectionDirectory.resolve("avro-" + empty + ".parquet").toUri());
            try (ParquetWriter<GenericData.Record> writer =
                    AvroParquetWriter.<GenericData.Record>builder(new ProjectionOutputFile(file))
                            .withSchema(schema)
                            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                            .build()) {
                if (!empty) {
                    GenericData.Record record = new GenericData.Record(schema);
                    record.put("id", 7);
                    record.put("text", "value");
                    record.put("unused", null);
                    writer.write(record);
                }
            }
            ParquetReadStrategy strategy = new ParquetReadStrategy();
            try {
                strategy.init(new LocalFileSystemConf.LocalConf("file:///"));
                strategy.setPluginConfig(
                        ConfigFactory.parseString(
                                "read_columns=[text,id]\nparse_partition_from_path=false"));
                strategy.getSeaTunnelRowTypeInfo(file.toString());
                TestCollector collector = new TestCollector();
                strategy.read(file.toString(), "", collector);
                Assertions.assertEquals(empty ? 0 : 1, collector.getRows().size());
                if (!empty) {
                    Assertions.assertArrayEquals(
                            new Object[] {"value", 7}, collector.getRows().get(0).getFields());
                }
            } finally {
                strategy.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectionRetainsLogicalSplitBoundaries(boolean nativeReader) throws Exception {
        String id = nativeReader ? "id-value" : "id";
        MessageType schema =
                Types.buildMessage()
                        .required(INT32)
                        .named(id)
                        .required(BINARY)
                        .named("unused")
                        .named("split");
        Path file = new Path(projectionDirectory.resolve("split.parquet").toUri());
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(file))
                        .withType(schema)
                        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .withDictionaryEncoding(false)
                        .withRowGroupSize(1024)
                        .withMinRowCountForPageSizeCheck(1)
                        .withMaxRowCountForPageSizeCheck(1)
                        .build()) {
            for (int i = 0; i < 40; i++) {
                writer.write(
                        new SimpleGroup(schema).append(id, i).append("unused", "x".repeat(1024)));
            }
        }
        List<FileSourceSplit> splits;
        try (ParquetFileReader fileReader =
                ParquetFileReader.open(HadoopInputFile.fromPath(file, new Configuration()))) {
            Assertions.assertTrue(fileReader.getFooter().getBlocks().size() > 1);
            splits = new ParquetFileSplitStrategy(1).split("table", file.toString());
        }
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(new LocalFileSystemConf.LocalConf("file:///"));
            strategy.setPluginConfig(
                    ConfigFactory.parseString(
                            "read_columns=[\""
                                    + id
                                    + "\"]\nparse_partition_from_path=false\nenable_file_split=true"));
            strategy.getSeaTunnelRowTypeInfo(file.toString());
            TestCollector collector = new TestCollector();
            for (FileSourceSplit split : splits) {
                strategy.read(split, collector);
            }
            Assertions.assertEquals(40, collector.getRows().size());
            for (int i = 0; i < 40; i++) {
                Assertions.assertEquals(i, collector.getRows().get(i).getField(0));
                Assertions.assertEquals("table", collector.getRows().get(i).getTableId());
            }
        } finally {
            strategy.close();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "parquet.avro.projection",
                "parquet.avro.read.schema",
                "parquet.read.schema"
            })
    void testProjectionPreservesExplicitReaderSchemas(String option) throws Exception {
        boolean nativeReader = option.equals(ReadSupport.PARQUET_READ_SCHEMA);
        String id = nativeReader ? "id-value" : "id";
        MessageType schema =
                Types.buildMessage()
                        .required(INT32)
                        .named(id)
                        .required(INT32)
                        .named("unused")
                        .named("explicit");
        Path file = new Path(projectionDirectory.resolve("explicit.parquet").toUri());
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(file))
                        .withType(schema)
                        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .build()) {
            writer.write(new SimpleGroup(schema).append(id, 1).append("unused", 2));
        }
        String explicit =
                nativeReader
                        ? "message explicit { required int32 unused; }"
                        : "{\"type\":\"record\",\"name\":\"explicit\",\"fields\":[{\"name\":\"unused\",\"type\":\"int\"}]}";
        boolean readSchema = option.equals("parquet.avro.read.schema");
        if (readSchema) {
            explicit =
                    "{\"type\":\"record\",\"name\":\"explicit\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"unused\",\"type\":\"int\"}]}";
        }
        LocalFileSystemConf.LocalConf conf = new LocalFileSystemConf.LocalConf("file:///");
        conf.getExtraOptions().put(option, explicit);
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(conf);
            strategy.setPluginConfig(
                    ConfigFactory.parseString(
                            "read_columns=[\"" + id + "\"]\nparse_partition_from_path=false"));
            strategy.getSeaTunnelRowTypeInfo(file.toString());
            TestCollector collector = new TestCollector();
            strategy.read(file.toString(), "", collector);
            Assertions.assertEquals(1, collector.getRows().size());
            Assertions.assertEquals(readSchema ? 1 : null, collector.getRows().get(0).getField(0));
            Assertions.assertEquals(
                    explicit, strategy.hadoopFileSystemProxy.getConfiguration().get(option));
        } finally {
            strategy.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectionPreservesFiltersOnUnselectedColumns(boolean nativeReader) throws Exception {
        String id = nativeReader ? "id-value" : "id";
        MessageType schema =
                Types.buildMessage()
                        .required(INT32)
                        .named(id)
                        .required(INT32)
                        .named("filter_column")
                        .named("filtered");
        Path file = new Path(projectionDirectory.resolve("filter.parquet").toUri());
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(file))
                        .withType(schema)
                        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .build()) {
            writer.write(new SimpleGroup(schema).append(id, 1).append("filter_column", 0));
            writer.write(new SimpleGroup(schema).append(id, 2).append("filter_column", 1));
        }
        Configuration filterConfiguration = new Configuration(false);
        ParquetInputFormat.setFilterPredicate(
                filterConfiguration, FilterApi.eq(FilterApi.intColumn("filter_column"), 1));
        LocalFileSystemConf.LocalConf conf = new LocalFileSystemConf.LocalConf("file:///");
        conf.getExtraOptions()
                .put(
                        ParquetInputFormat.FILTER_PREDICATE,
                        filterConfiguration.get(ParquetInputFormat.FILTER_PREDICATE));
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(conf);
            strategy.setPluginConfig(
                    ConfigFactory.parseString(
                            "read_columns=[\"" + id + "\"]\nparse_partition_from_path=false"));
            strategy.getSeaTunnelRowTypeInfo(file.toString());
            TestCollector collector = new TestCollector();
            strategy.read(file.toString(), "", collector);
            Assertions.assertEquals(1, collector.getRows().size());
            Assertions.assertEquals(2, collector.getRows().get(0).getField(0));
        } finally {
            strategy.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectionRetainsNestedLogicalNullAndPartitionValues(boolean nativeReader)
            throws Exception {
        String unused = nativeReader ? "unused-value" : "unused";
        MessageType schema =
                MessageTypeParser.parseMessageType(
                        "message row { required int32 id; "
                                + "optional binary nullable (UTF8); required int32 day (DATE); "
                                + "required group nested { required int32 number; required binary text (UTF8); } "
                                + "required binary "
                                + unused
                                + "; }");
        java.nio.file.Path directory =
                Files.createDirectories(projectionDirectory.resolve("region=east"));
        Path file = new Path(directory.resolve("nested.parquet").toUri());
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(file))
                        .withType(schema)
                        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .build()) {
            SimpleGroup record = new SimpleGroup(schema);
            record.append("id", 7).append("day", 1).append(unused, "discard");
            record.addGroup("nested").append("number", 3).append("text", "value");
            writer.write(record);
        }
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(new LocalFileSystemConf.LocalConf("file:///"));
            strategy.setPluginConfig(
                    ConfigFactory.parseString("read_columns = [nested, day, nullable, id]"));
            strategy.getSeaTunnelRowTypeInfo(file.toString());
            TestCollector collector = new TestCollector();
            strategy.read(new FileSourceSplit("table", file.toString()), collector);
            Assertions.assertEquals(1, collector.getRows().size());
            SeaTunnelRow row = collector.getRows().get(0);
            Assertions.assertEquals("table", row.getTableId());
            Assertions.assertEquals(5, row.getArity());
            Assertions.assertArrayEquals(
                    new Object[] {3, "value"}, ((SeaTunnelRow) row.getField(0)).getFields());
            Assertions.assertEquals(LocalDate.ofEpochDay(1), row.getField(1));
            Assertions.assertNull(row.getField(2));
            Assertions.assertEquals(7, row.getField(3));
            Assertions.assertEquals("east", row.getField(4));
        } finally {
            strategy.close();
        }
    }

    @Test
    void testProjectionIsPerFileAndPreservesMissingColumns() throws Exception {
        MessageType firstSchema =
                MessageTypeParser.parseMessageType(
                        "message first { required int32 id; required int32 first_only; }");
        MessageType secondSchema =
                MessageTypeParser.parseMessageType(
                        "message second { required int32 second_only; required int32 id; }");
        Path first = new Path(projectionDirectory.resolve("first.parquet").toUri());
        Path second = new Path(projectionDirectory.resolve("second.parquet").toUri());
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(first))
                        .withType(firstSchema)
                        .build()) {
            writer.write(new SimpleGroup(firstSchema).append("id", 1).append("first_only", 9));
        }
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(second))
                        .withType(secondSchema)
                        .build()) {
            writer.write(new SimpleGroup(secondSchema).append("id", 2).append("second_only", 8));
        }
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(new LocalFileSystemConf.LocalConf("file:///"));
            strategy.setPluginConfig(ConfigFactory.parseString("parse_partition_from_path=false"));
            SeaTunnelRowType rowType =
                    new SeaTunnelRowType(
                            new String[] {"first_only", "id", "absent"},
                            new SeaTunnelDataType[] {
                                BasicType.INT_TYPE, BasicType.INT_TYPE, BasicType.INT_TYPE
                            });
            strategy.setCatalogTable(CatalogTableUtil.getCatalogTable("table", rowType));
            Configuration shared = strategy.hadoopFileSystemProxy.getConfiguration();
            TestCollector collector = new TestCollector();
            strategy.read(first.toString(), "", collector);
            strategy.read(second.toString(), "", collector);
            Assertions.assertArrayEquals(
                    new Object[] {9, 1, null}, collector.getRows().get(0).getFields());
            Assertions.assertArrayEquals(
                    new Object[] {null, 2, null}, collector.getRows().get(1).getFields());
            strategy.setCatalogTable(
                    CatalogTableUtil.getCatalogTable(
                            "table",
                            new SeaTunnelRowType(
                                    new String[] {"absent"},
                                    new SeaTunnelDataType[] {BasicType.INT_TYPE})));
            strategy.read(second.toString(), "", collector);
            Assertions.assertArrayEquals(
                    new Object[] {null}, collector.getRows().get(2).getFields());
            Assertions.assertNull(shared.get(ReadSupport.PARQUET_READ_SCHEMA));
            Assertions.assertNull(shared.get(AvroReadSupport.AVRO_REQUESTED_PROJECTION));
            Assertions.assertNull(shared.get(AvroReadSupport.AVRO_COMPATIBILITY));
        } finally {
            strategy.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReadColumnsPrunesPhysicalColumns(boolean nativeReader) throws Exception {
        String id = nativeReader ? "id-value" : "id";
        Path file = new Path(projectionDirectory.resolve("wide.parquet").toUri());
        MessageType schema =
                Types.buildMessage()
                        .required(INT32)
                        .named(id)
                        .required(BINARY)
                        .named("unused")
                        .named("wide");
        Random random = new Random(1234);
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new ProjectionOutputFile(file))
                        .withType(schema)
                        .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                        .withDictionaryEncoding(false)
                        .build()) {
            for (int i = 0; i < 128; i++) {
                byte[] bytes = new byte[32768];
                random.nextBytes(bytes);
                writer.write(
                        new SimpleGroup(schema)
                                .append(id, i)
                                .append(
                                        "unused",
                                        org.apache.parquet.io.api.Binary.fromConstantByteArray(
                                                bytes)));
            }
        }
        LocalFileSystemConf.LocalConf conf =
                new LocalFileSystemConf.LocalConf("file:///") {
                    @Override
                    public String getFsHdfsImpl() {
                        return CountingFileSystem.class.getName();
                    }
                };
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        try {
            strategy.init(conf);
            strategy.setPluginConfig(
                    ConfigFactory.parseString(
                            "read_columns = [\"" + id + "\"]\nparse_partition_from_path = false"));
            strategy.getSeaTunnelRowTypeInfo(file.toString());
            CountingFileSystem.BYTES.set(0);
            TestCollector collector = new TestCollector();
            strategy.read(file.toString(), "", collector);
            long bytes = CountingFileSystem.BYTES.get();
            Assertions.assertEquals(128, collector.getRows().size());
            for (int i = 0; i < 128; i++) {
                Assertions.assertEquals(1, collector.getRows().get(i).getArity());
                Assertions.assertEquals(i, collector.getRows().get(i).getField(0));
            }
            long fileBytes = Files.size(projectionDirectory.resolve("wide.parquet"));
            System.out.printf(
                    "PARQUET_PROJECTION native=%s rows=128 checksum=8128 file_bytes=%d read_bytes=%d%n",
                    nativeReader, fileBytes, bytes);
            ParquetReadStrategy allColumns = new ParquetReadStrategy();
            try {
                allColumns.init(conf);
                allColumns.setPluginConfig(
                        ConfigFactory.parseString("parse_partition_from_path=false"));
                allColumns.getSeaTunnelRowTypeInfo(file.toString());
                CountingFileSystem.BYTES.set(0);
                TestCollector allCollector = new TestCollector();
                allColumns.read(file.toString(), "", allCollector);
                long fullBytes = CountingFileSystem.BYTES.get();
                Assertions.assertEquals(128, allCollector.getRows().size());
                Random expected = new Random(1234);
                for (int i = 0; i < 128; i++) {
                    SeaTunnelRow row = allCollector.getRows().get(i);
                    byte[] payload = new byte[32768];
                    expected.nextBytes(payload);
                    Assertions.assertEquals(2, row.getArity());
                    Assertions.assertEquals(i, row.getField(0));
                    Assertions.assertArrayEquals(payload, (byte[]) row.getField(1));
                }
                Assertions.assertTrue(fullBytes > fileBytes / 2);
                System.out.printf(
                        "PARQUET_ALL_COLUMNS native=%s rows=128 checksum=8128 read_bytes=%d%n",
                        nativeReader, fullBytes);
            } finally {
                allColumns.close();
            }
            Assertions.assertTrue(
                    bytes < fileBytes / 4,
                    "Unselected Parquet column was read: " + bytes + " of " + fileBytes);
        } finally {
            strategy.close();
        }
    }

    public static class CountingFileSystem extends RawLocalFileSystem {
        static final AtomicLong BYTES = new AtomicLong();

        @Override
        public FSDataInputStream open(Path path, int bufferSize) throws IOException {
            FSDataInputStream input = super.open(path, bufferSize);
            return new FSDataInputStream(
                    new FSInputStream() {
                        @Override
                        public void seek(long position) throws IOException {
                            input.seek(position);
                        }

                        @Override
                        public long getPos() throws IOException {
                            return input.getPos();
                        }

                        @Override
                        public boolean seekToNewSource(long position) throws IOException {
                            return input.seekToNewSource(position);
                        }

                        @Override
                        public int read() throws IOException {
                            int value = input.read();
                            if (value >= 0) {
                                BYTES.incrementAndGet();
                            }
                            return value;
                        }

                        @Override
                        public int read(byte[] bytes, int offset, int length) throws IOException {
                            int read = input.read(bytes, offset, length);
                            if (read > 0) {
                                BYTES.addAndGet(read);
                            }
                            return read;
                        }

                        @Override
                        public void close() throws IOException {
                            input.close();
                        }
                    });
        }
    }

    @Test
    public void testParquetRead1() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/timestamp_as_int64.parquet");
        Assertions.assertNotNull(resource);
        String path = Paths.get(resource.toURI()).toString();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        log.info(seaTunnelRowTypeInfo.toString());
        TestCollector testCollector = new TestCollector();
        // BaseFileSourceReader reads single-table splits with an empty table id
        parquetReadStrategy.read(path, "", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertFalse(rows.isEmpty());
        rows.forEach(row -> Assertions.assertEquals("", row.getTableId()));
    }

    @Test
    public void testParquetReadPreservesTableId() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/timestamp_as_int64.parquet");
        Assertions.assertNotNull(resource);
        String path = Paths.get(resource.toURI()).toString();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        // Multi-table readers (e.g. MultipleTableHiveSourceReader) pass the table path of the split
        String tableId = "my_db.my_table";
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, tableId, testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertFalse(rows.isEmpty());
        rows.forEach(row -> Assertions.assertEquals(tableId, row.getTableId()));
    }

    @Test
    public void testParquetRead2() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/hive.parquet");
        Assertions.assertNotNull(resource);
        String path = Paths.get(resource.toURI()).toString();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        log.info(seaTunnelRowTypeInfo.toString());
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, "", testCollector);
    }

    @Test
    public void testParquetReadUseSystemDefaultTimeZone() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/timestamp_as_int64.parquet");
        Assertions.assertNotNull(resource);
        String path = Paths.get(resource.toURI()).toString();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        log.info(seaTunnelRowTypeInfo.toString());
        int index = seaTunnelRowTypeInfo.indexOf("c_timestamp");
        TimeZone tz1 = TimeZone.getTimeZone("Asia/Shanghai");
        TimeZone.setDefault(tz1);
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, "", testCollector);
        LocalDateTime time1 = (LocalDateTime) testCollector.getRows().get(0).getField(index);

        TimeZone tz2 = TimeZone.getTimeZone("UTC");
        TimeZone.setDefault(tz2);
        TestCollector testCollector2 = new TestCollector();
        parquetReadStrategy.read(path, "", testCollector2);
        LocalDateTime time2 = (LocalDateTime) testCollector2.getRows().get(0).getField(index);

        Assertions.assertTrue(time1.isAfter(time2));
        Assertions.assertEquals(
                time1.atZone(tz1.toZoneId()).withZoneSameInstant(tz2.toZoneId()).toLocalDateTime(),
                time2);
    }

    @Test
    public void testParquetReadProjection1() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/timestamp_as_int96.parquet");
        URL conf = OrcReadStrategyTest.class.getResource("/test_read_parquet.conf");
        Assertions.assertNotNull(resource);
        Assertions.assertNotNull(conf);
        String path = Paths.get(resource.toURI()).toString();
        String confPath = Paths.get(conf.toURI()).toString();
        Config pluginConfig = ConfigFactory.parseFile(new File(confPath));
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        parquetReadStrategy.setPluginConfig(pluginConfig);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        log.info(seaTunnelRowTypeInfo.toString());
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, "", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        for (SeaTunnelRow row : rows) {
            Assertions.assertEquals(row.getField(0).getClass(), Long.class);
            Assertions.assertEquals(row.getField(1).getClass(), Byte.class);
            Assertions.assertEquals(row.getField(2).getClass(), Short.class);
            Assertions.assertEquals(row.getField(0), 40000000000L);
            Assertions.assertEquals(row.getField(1), (byte) 1);
            Assertions.assertEquals(row.getField(2), (short) 1);
        }
    }

    @Test
    public void testParquetReadProjection2() throws Exception {
        URL resource = ParquetReadStrategyTest.class.getResource("/hive.parquet");
        URL conf = OrcReadStrategyTest.class.getResource("/test_read_parquet2.conf");
        Assertions.assertNotNull(resource);
        Assertions.assertNotNull(conf);
        String path = Paths.get(resource.toURI()).toString();
        String confPath = Paths.get(conf.toURI()).toString();
        Config pluginConfig = ConfigFactory.parseFile(new File(confPath));
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        parquetReadStrategy.setPluginConfig(pluginConfig);
        SeaTunnelRowType seaTunnelRowTypeInfo = parquetReadStrategy.getSeaTunnelRowTypeInfo(path);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        log.info(seaTunnelRowTypeInfo.toString());
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, "", testCollector);
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadArray() throws Exception {
        AutoGenerateParquetData.generateTestData();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfo(AutoGenerateParquetData.DATA_FILE_PATH);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        Assertions.assertEquals(seaTunnelRowTypeInfo.getFieldType(3).getClass(), ArrayType.class);
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(AutoGenerateParquetData.DATA_FILE_PATH, "1", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        SeaTunnelRow seaTunnelRow = rows.get(0);
        Assertions.assertEquals(seaTunnelRow.getField(1).toString(), "Alice");
        String[] arrayData = (String[]) seaTunnelRow.getField(3);
        Assertions.assertEquals(arrayData.length, 2);
        Assertions.assertEquals(arrayData[0], "Java");
        AutoGenerateParquetData.deleteFile();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetTypeInt32WithLogicalTypeAnnotation() throws IOException {

        NativeParquetWriter.generateTestData();

        try (ParquetFileReader reader =
                ParquetFileReader.open(
                        HadoopInputFile.fromPath(
                                new Path(NativeParquetWriter.DATA_FILE_PATH),
                                new Configuration()))) {

            MessageType schema = reader.getFileMetaData().getSchema();
            LogicalTypeAnnotation type = schema.getType("id").getLogicalTypeAnnotation();
            Assertions.assertTrue(type instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation);
        }

        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfo(NativeParquetWriter.DATA_FILE_PATH);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);
        Assertions.assertEquals(seaTunnelRowTypeInfo.getFieldType(0).getTypeClass(), Integer.class);
        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(NativeParquetWriter.DATA_FILE_PATH, "", testCollector);
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadInt32AndInt64Decimal() throws Exception {
        // DECIMAL(8,2) is stored as INT32 and DECIMAL(18,2) as INT64; both must be
        // inferred as DecimalType and read back as scaled BigDecimal values instead of
        // failing schema inference (INT32) or being silently typed as BIGINT (INT64).
        MessageType schema =
                Types.buildMessage()
                        .optional(INT32)
                        .as(LogicalTypeAnnotation.decimalType(2, 8))
                        .named("dec_to_percentage")
                        .optional(INT64)
                        .as(LogicalTypeAnnotation.decimalType(2, 18))
                        .named("amount")
                        .named("DecimalRecord");
        java.nio.file.Path file = projectionDirectory.resolve("int-decimal.parquet");
        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new Path(file.toUri()))
                        .withConf(conf)
                        .withCompressionCodec(CompressionCodecName.SNAPPY)
                        .build()) {
            Group record = new SimpleGroup(schema);
            record.add("dec_to_percentage", 12345);
            record.add("amount", 1234567890123456L);
            writer.write(record);
        }

        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType rowType = parquetReadStrategy.getSeaTunnelRowTypeInfo(file.toString());
        Assertions.assertEquals(new DecimalType(8, 2), rowType.getFieldType(0));
        Assertions.assertEquals(new DecimalType(18, 2), rowType.getFieldType(1));

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(file.toString(), "", testCollector);
        Assertions.assertEquals(1, testCollector.getRows().size());
        SeaTunnelRow row = testCollector.getRows().get(0);
        Assertions.assertEquals(new BigDecimal("123.45"), row.getField(0));
        Assertions.assertEquals(new BigDecimal("12345678901234.56"), row.getField(1));
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadIntDecimalListAndNativeFallback() throws Exception {
        // LIST columns of INT32/INT64-backed decimals must infer as DECIMAL arrays
        // (previously COMMON-20 at planning time) and read back scaled, on both the
        // Avro path and the native fallback forced by an Avro-incompatible name.
        MessageType schema =
                MessageTypeParser.parseMessageType(
                        "message DecimalListRecord {"
                                + " optional group amounts (LIST) {"
                                + " repeated group list {"
                                + " optional int64 element (DECIMAL(18,2)); } }"
                                + " optional group rates (LIST) {"
                                + " repeated group list {"
                                + " optional int32 element (DECIMAL(8,2)); } }"
                                + " optional int32 dec_amount (DECIMAL(9,2)); }");
        java.nio.file.Path file = projectionDirectory.resolve("int-decimal-list.parquet");
        Configuration conf = new Configuration();
        GroupWriteSupport.setSchema(schema, conf);
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new Path(file.toUri()))
                        .withConf(conf)
                        .withCompressionCodec(CompressionCodecName.SNAPPY)
                        .build()) {
            Group record = new SimpleGroup(schema);
            Group amounts = record.addGroup("amounts");
            amounts.addGroup("list").add("element", 12345L);
            amounts.addGroup("list");
            amounts.addGroup("list").add("element", -678L);
            Group rates = record.addGroup("rates");
            rates.addGroup("list").add("element", 12345);
            record.add("dec_amount", 12345);
            writer.write(record);
        }

        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType rowType = parquetReadStrategy.getSeaTunnelRowTypeInfo(file.toString());
        Assertions.assertEquals(
                new DecimalType(18, 2),
                ((ArrayType<?, ?>) rowType.getFieldType(0)).getElementType());
        Assertions.assertEquals(
                new DecimalType(8, 2),
                ((ArrayType<?, ?>) rowType.getFieldType(1)).getElementType());
        Assertions.assertEquals(new DecimalType(9, 2), rowType.getFieldType(2));

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(file.toString(), "", testCollector);
        Assertions.assertEquals(1, testCollector.getRows().size());
        SeaTunnelRow row = testCollector.getRows().get(0);
        Assertions.assertArrayEquals(
                new BigDecimal[] {new BigDecimal("123.45"), null, new BigDecimal("-6.78")},
                (BigDecimal[]) row.getField(0));
        Assertions.assertArrayEquals(
                new BigDecimal[] {new BigDecimal("123.45")}, (BigDecimal[]) row.getField(1));
        Assertions.assertEquals(new BigDecimal("123.45"), row.getField(2));

        // Same decimals through the native Group fallback reader: the hyphenated
        // column name is not a legal Avro field name.
        MessageType nativeSchema =
                MessageTypeParser.parseMessageType(
                        "message DecimalNativeRecord {"
                                + " optional int32 dec-amount (DECIMAL(9,2));"
                                + " optional group amounts (LIST) {"
                                + " repeated group list {"
                                + " optional int64 element (DECIMAL(18,2)); } } }");
        java.nio.file.Path nativeFile = projectionDirectory.resolve("int-decimal-native.parquet");
        Configuration nativeConf = new Configuration();
        GroupWriteSupport.setSchema(nativeSchema, nativeConf);
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(new Path(nativeFile.toUri()))
                        .withConf(nativeConf)
                        .withCompressionCodec(CompressionCodecName.SNAPPY)
                        .build()) {
            Group record = new SimpleGroup(nativeSchema);
            record.add("dec-amount", 12345);
            Group amounts = record.addGroup("amounts");
            amounts.addGroup("list").add("element", 12345L);
            amounts.addGroup("list");
            writer.write(record);
            // A second row with both fields null.
            writer.write(new SimpleGroup(nativeSchema));
        }

        ParquetReadStrategy nativeStrategy = new ParquetReadStrategy();
        nativeStrategy.init(new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT));
        SeaTunnelRowType nativeRowType =
                nativeStrategy.getSeaTunnelRowTypeInfo(nativeFile.toString());
        Assertions.assertEquals(new DecimalType(9, 2), nativeRowType.getFieldType(0));
        Assertions.assertEquals(
                new DecimalType(18, 2),
                ((ArrayType<?, ?>) nativeRowType.getFieldType(1)).getElementType());

        TestCollector nativeCollector = new TestCollector();
        nativeStrategy.read(nativeFile.toString(), "", nativeCollector);
        Assertions.assertEquals(2, nativeCollector.getRows().size());
        SeaTunnelRow nativeRow = nativeCollector.getRows().get(0);
        Assertions.assertEquals(new BigDecimal("123.45"), nativeRow.getField(0));
        Assertions.assertArrayEquals(
                new BigDecimal[] {new BigDecimal("123.45"), null},
                (BigDecimal[]) nativeRow.getField(1));
        Assertions.assertNull(nativeCollector.getRows().get(1).getField(0));
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadColumnNameNotCompatibleWithAvro() throws Exception {
        NativeParquetWriterWithAvroIncompatibleColumn.generateTestData();
        try {
            ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
            LocalFileSystemConf.LocalConf localConf =
                    new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
            parquetReadStrategy.init(localConf);
            SeaTunnelRowType rowType =
                    parquetReadStrategy.getSeaTunnelRowTypeInfo(
                            NativeParquetWriterWithAvroIncompatibleColumn.DATA_FILE_PATH);
            Assertions.assertEquals("job_blue-collar", rowType.getFieldName(1));

            TestCollector testCollector = new TestCollector();
            // The Avro-incompatible column name forces the native parquet fallback reader
            String tableId = "my_db.my_table";
            parquetReadStrategy.read(
                    NativeParquetWriterWithAvroIncompatibleColumn.DATA_FILE_PATH,
                    tableId,
                    testCollector);
            Assertions.assertEquals(1, testCollector.getRows().size());
            SeaTunnelRow row = testCollector.getRows().get(0);
            Assertions.assertEquals(1, row.getField(0));
            Assertions.assertEquals("engineer", row.getField(1));
            Assertions.assertEquals(tableId, row.getTableId());
        } finally {
            NativeParquetWriterWithAvroIncompatibleColumn.deleteFile();
        }
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadColumnNameNotCompatibleWithAvroWithList() throws Exception {
        NativeParquetWriterWithAvroIncompatibleColumnAndList.generateTestData();
        try {
            ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
            LocalFileSystemConf.LocalConf localConf =
                    new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
            parquetReadStrategy.init(localConf);
            SeaTunnelRowType rowType =
                    parquetReadStrategy.getSeaTunnelRowTypeInfo(
                            NativeParquetWriterWithAvroIncompatibleColumnAndList.DATA_FILE_PATH);
            Assertions.assertEquals("job_blue-collar", rowType.getFieldName(1));
            Assertions.assertEquals("skill-tags", rowType.getFieldName(2));

            TestCollector testCollector = new TestCollector();
            parquetReadStrategy.read(
                    NativeParquetWriterWithAvroIncompatibleColumnAndList.DATA_FILE_PATH,
                    "",
                    testCollector);
            Assertions.assertEquals(1, testCollector.getRows().size());
            SeaTunnelRow row = testCollector.getRows().get(0);
            Assertions.assertEquals(1, row.getField(0));
            Assertions.assertEquals("engineer", row.getField(1));
            String[] tags = (String[]) row.getField(2);
            Assertions.assertEquals(2, tags.length);
            Assertions.assertEquals("java", tags[0]);
            Assertions.assertEquals("python", tags[1]);
        } finally {
            NativeParquetWriterWithAvroIncompatibleColumnAndList.deleteFile();
        }
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadColumnsWithNativeParquetFallback() throws Exception {
        NativeParquetWriterWithAvroIncompatibleColumn.generateTestData();
        try {
            ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
            LocalFileSystemConf.LocalConf localConf =
                    new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
            parquetReadStrategy.init(localConf);
            parquetReadStrategy.setPluginConfig(
                    ConfigFactory.parseString(
                            "read_columns = [job_blue-collar, id]\n"
                                    + "parse_partition_from_path = false"));

            SeaTunnelRowType rowType =
                    parquetReadStrategy.getSeaTunnelRowTypeInfo(
                            NativeParquetWriterWithAvroIncompatibleColumn.DATA_FILE_PATH);
            Assertions.assertEquals("job_blue-collar", rowType.getFieldName(0));
            Assertions.assertEquals("id", rowType.getFieldName(1));

            TestCollector testCollector = new TestCollector();
            parquetReadStrategy.read(
                    NativeParquetWriterWithAvroIncompatibleColumn.DATA_FILE_PATH,
                    "",
                    testCollector);
            Assertions.assertEquals(1, testCollector.getRows().size());
            SeaTunnelRow row = testCollector.getRows().get(0);
            Assertions.assertEquals("engineer", row.getField(0));
            Assertions.assertEquals(1, row.getField(1));
        } finally {
            NativeParquetWriterWithAvroIncompatibleColumn.deleteFile();
        }
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetWithUserConfigRowType() throws Exception {
        AutoGenerateParquetData.generateTestData();
        String path = AutoGenerateParquetData.DATA_FILE_PATH;

        URL conf = ParquetReadStrategyTest.class.getResource("/test_user_config_read_parquet.conf");
        Assertions.assertNotNull(conf);
        String confPath = Paths.get(conf.toURI()).toString();
        Config pluginConfig = ConfigFactory.parseFile(new File(confPath));
        CatalogTable catalogTable = CatalogTableUtil.buildWithConfig(pluginConfig);

        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);

        SeaTunnelRowType configRowType = catalogTable.getSeaTunnelRowType();
        parquetReadStrategy.getSeaTunnelRowTypeInfoWithUserConfigRowType(path, configRowType);

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(path, "default", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        SeaTunnelRow row = rows.get(0);

        // Verify whether the data type and type conversion are correct
        // id convert to String
        Assertions.assertEquals(String.class, row.getField(0).getClass());
        Assertions.assertEquals(String.class, row.getField(1).getClass());
        // salary convert to Double
        Assertions.assertEquals(Double.class, row.getField(2).getClass());
        Assertions.assertTrue(row.getField(3) instanceof String[]);
        // age convert to Long
        Assertions.assertEquals(Long.class, row.getField(4).getClass());
        Assertions.assertEquals(Boolean.class, row.getField(5).getClass());
        // score convert to Decimal
        Assertions.assertEquals(BigDecimal.class, row.getField(6).getClass());
        Assertions.assertEquals(BigDecimal.class, row.getField(7).getClass());
        Assertions.assertEquals(LocalDate.class, row.getField(8).getClass());
        Assertions.assertEquals(LocalDateTime.class, row.getField(9).getClass());
        Assertions.assertEquals(HashMap.class, row.getField(10).getClass());
        Assertions.assertEquals(byte[].class, row.getField(11).getClass());
        // binary_as_string convert to String
        Assertions.assertEquals(String.class, row.getField(12).getClass());

        Assertions.assertEquals("1", row.getField(0));
        Assertions.assertEquals("Alice", row.getField(1));
        Assertions.assertEquals(50000.0, row.getField(2));
        String[] skills = (String[]) row.getField(3);
        Assertions.assertEquals(2, skills.length);
        Assertions.assertEquals("Java", skills[0]);
        Assertions.assertEquals("Python", skills[1]);
        Assertions.assertEquals(30L, row.getField(4));
        Assertions.assertEquals(true, row.getField(5));
        Assertions.assertEquals(new BigDecimal("98.50"), row.getField(6));
        Assertions.assertEquals(new BigDecimal("1198.02"), row.getField(7));
        Assertions.assertNotNull(row.getField(8));
        Assertions.assertNotNull(row.getField(9));
        Assertions.assertTrue(((HashMap<?, ?>) row.getField(10)).containsKey("department"));
        Assertions.assertArrayEquals(
                "binary data example".getBytes(StandardCharsets.UTF_8), (byte[]) row.getField(11));
        Assertions.assertEquals("binary_as_string", row.getField(12));

        AutoGenerateParquetData.deleteFile();
    }

    public static class TestCollector implements Collector<SeaTunnelRow> {

        private final List<SeaTunnelRow> rows = new ArrayList<>();

        public List<SeaTunnelRow> getRows() {
            return rows;
        }

        @Override
        public void collect(SeaTunnelRow record) {
            log.info(record.toString());
            rows.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return null;
        }
    }

    public static class AutoGenerateParquetData {

        public static final String DATA_FILE_PATH = "/tmp/data.parquet";

        public static void generateTestData() throws IOException {
            deleteFile();

            // create schema, which includes various data types
            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":\"int\"},"
                            + "{\"name\":\"name\",\"type\":\"string\"},"
                            + "{\"name\":\"salary\",\"type\":\"float\"},"
                            + "{\"name\":\"skills\",\"type\":{\"type\":\"array\",\"items\":\"string\"}},"
                            + "{\"name\":\"age\",\"type\":\"int\"},"
                            + "{\"name\":\"active\",\"type\":\"boolean\"},"
                            + "{\"name\":\"score\",\"type\":\"double\"},"
                            + "{\"name\":\"budget\",\"type\":{\"type\":\"fixed\",\"name\":\"BudgetDecimal\",\"size\":8,\"logicalType\":\"decimal\",\"precision\":8,\"scale\":2}},"
                            + "{\"name\":\"join_date\",\"type\":{\"type\":\"int\",\"logicalType\":\"date\"}},"
                            + "{\"name\":\"created_at\",\"type\":{\"type\":\"long\",\"logicalType\":\"timestamp-millis\"}},"
                            + "{\"name\":\"properties\",\"type\":{\"type\":\"map\",\"values\":\"string\"}},"
                            + "{\"name\":\"binary_data\",\"type\":\"bytes\"},"
                            + "{\"name\":\"binary_as_string\",\"type\":\"bytes\"}"
                            + "]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();
            Path file = new Path(DATA_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            // create first record
            GenericRecord record1 = new GenericData.Record(schema);
            record1.put("id", 1);
            record1.put("name", "Alice");
            record1.put("salary", 50000.0);
            record1.put("age", 30);
            record1.put("active", true);
            record1.put("score", 98.5f);
            record1.put("created_at", System.currentTimeMillis());

            // Date type
            record1.put("join_date", 20289);

            // Decimal type
            BigDecimal budget = new BigDecimal("1198.02");
            Schema.Field budgetField = schema.getField("budget");
            Schema budgetSchema = budgetField.schema();
            Conversions.DecimalConversion decimalConversion = new Conversions.DecimalConversion();
            GenericFixed budgetFixed =
                    decimalConversion.toFixed(budget, budgetSchema, budgetSchema.getLogicalType());
            record1.put("budget", budgetFixed);

            // Array type
            GenericArray<Utf8> skills1 =
                    new GenericData.Array<>(2, schema.getField("skills").schema());
            skills1.add(new Utf8("Java"));
            skills1.add(new Utf8("Python"));
            record1.put("skills", skills1);

            // Map type
            Map<Utf8, Utf8> properties1 = new HashMap<>();
            properties1.put(new Utf8("department"), new Utf8("Engineering"));
            properties1.put(new Utf8("location"), new Utf8("Beijing"));
            record1.put("properties", properties1);

            // Binary type
            record1.put(
                    "binary_data",
                    ByteBuffer.wrap("binary data example".getBytes(StandardCharsets.UTF_8)));
            record1.put(
                    "binary_as_string",
                    ByteBuffer.wrap("binary_as_string".getBytes(StandardCharsets.UTF_8)));

            writer.write(record1);

            // create second record
            GenericRecord record2 = new GenericData.Record(schema);
            record2.put("id", 2);
            record2.put("name", "Bob");
            record2.put("salary", 60000.0);
            record2.put("age", 35);
            record2.put("active", false);
            record2.put("score", 89.2f);
            record2.put("created_at", System.currentTimeMillis() - 86400000);

            // Date type
            record2.put("join_date", 20288);

            // Decimal type
            BigDecimal budget2 = new BigDecimal("2394.13");
            Schema.Field budgetField2 = schema.getField("budget");
            Schema budgetSchema2 = budgetField2.schema();
            GenericFixed budgetFixed2 =
                    decimalConversion.toFixed(
                            budget2, budgetSchema2, budgetSchema2.getLogicalType());
            record2.put("budget", budgetFixed2);

            GenericArray<Utf8> skills2 =
                    new GenericData.Array<>(2, schema.getField("skills").schema());
            skills2.add(new Utf8("C++"));
            skills2.add(new Utf8("Go"));
            record2.put("skills", skills2);

            Map<Utf8, Utf8> properties2 = new HashMap<>();
            properties2.put(new Utf8("department"), new Utf8("Marketing"));
            properties2.put(new Utf8("location"), new Utf8("Shanghai"));
            record2.put("properties", properties2);

            record2.put(
                    "binary_data",
                    ByteBuffer.wrap("another binary example".getBytes(StandardCharsets.UTF_8)));
            record2.put(
                    "binary_as_string",
                    ByteBuffer.wrap("another binary_as_string".getBytes(StandardCharsets.UTF_8)));

            writer.write(record2);

            writer.close();
        }

        public static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
        }
    }

    /** Write data based on the Parquet native api */
    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadNestedArray() throws Exception {
        AutoGenerateParquetDataWithNestedArray.generateTestData();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfo(
                        AutoGenerateParquetDataWithNestedArray.DATA_FILE_PATH);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(
                AutoGenerateParquetDataWithNestedArray.DATA_FILE_PATH, "1", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertEquals(1, rows.size());

        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals("Alice", row.getField(1).toString());

        Object[] nestedArray = (Object[]) row.getField(2);
        Assertions.assertNotNull(nestedArray);
        Assertions.assertEquals(2, nestedArray.length);

        String[] firstArray = (String[]) nestedArray[0];
        Assertions.assertEquals(2, firstArray.length);
        Assertions.assertEquals("Java", firstArray[0]);
        Assertions.assertEquals("Python", firstArray[1]);

        String[] secondArray = (String[]) nestedArray[1];
        Assertions.assertEquals(2, secondArray.length);
        Assertions.assertEquals("C++", secondArray[0]);
        Assertions.assertEquals("Go", secondArray[1]);

        HashMap<?, ?> nestedMap = (HashMap<?, ?>) row.getField(3);
        Assertions.assertNotNull(nestedMap);
        Assertions.assertEquals(2, nestedMap.size());

        HashMap<?, ?> location1 = (HashMap<?, ?>) nestedMap.get("location1");
        Assertions.assertNotNull(location1);
        Assertions.assertEquals("Beijing", location1.get("city"));
        Assertions.assertEquals("China", location1.get("country"));

        HashMap<?, ?> location2 = (HashMap<?, ?>) nestedMap.get("location2");
        Assertions.assertNotNull(location2);
        Assertions.assertEquals("Shanghai", location2.get("city"));
        Assertions.assertEquals("China", location2.get("country"));

        AutoGenerateParquetDataWithNestedArray.deleteFile();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadNestedBytesArray() throws Exception {
        AutoGenerateParquetDataWithNestedBytesArray.generateTestData();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);

        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfo(
                        AutoGenerateParquetDataWithNestedBytesArray.DATA_FILE_PATH);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);

        Assertions.assertEquals(ArrayType.class, seaTunnelRowTypeInfo.getFieldType(0).getClass());
        ArrayType<?, ?> idType = (ArrayType<?, ?>) seaTunnelRowTypeInfo.getFieldType(0);
        Assertions.assertEquals(ArrayType.class, idType.getElementType().getClass());

        Assertions.assertEquals(ArrayType.class, seaTunnelRowTypeInfo.getFieldType(1).getClass());
        ArrayType<?, ?> id2Type = (ArrayType<?, ?>) seaTunnelRowTypeInfo.getFieldType(1);
        Assertions.assertEquals(ArrayType.class, id2Type.getElementType().getClass());

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(
                AutoGenerateParquetDataWithNestedBytesArray.DATA_FILE_PATH, "1", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertEquals(1, rows.size());

        SeaTunnelRow row = rows.get(0);

        Object[] idNestedArray = (Object[]) row.getField(0);
        Assertions.assertNotNull(idNestedArray);
        Assertions.assertEquals(1, idNestedArray.length);

        byte[][] idInnerArray = (byte[][]) idNestedArray[0];
        Assertions.assertEquals(2, idInnerArray.length);
        Assertions.assertArrayEquals(new byte[] {1, 2, 3}, idInnerArray[0]);
        Assertions.assertArrayEquals(new byte[] {4, 5, 6}, idInnerArray[1]);

        Object[] id2NestedArray = (Object[]) row.getField(1);
        Assertions.assertNotNull(id2NestedArray);
        Assertions.assertEquals(1, id2NestedArray.length);

        byte[][] id2InnerArray = (byte[][]) id2NestedArray[0];
        Assertions.assertEquals(3, id2InnerArray.length);
        Assertions.assertArrayEquals(new byte[] {13, 14}, id2InnerArray[0]);
        Assertions.assertArrayEquals(new byte[] {15, 16}, id2InnerArray[1]);
        Assertions.assertArrayEquals(new byte[] {17, 18}, id2InnerArray[2]);

        Assertions.assertEquals(Long.MAX_VALUE, row.getField(2));

        AutoGenerateParquetDataWithNestedBytesArray.deleteFile();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadNestedArrayWithUserConfigRowType() throws Exception {
        AutoGenerateParquetDataWithNestedArray.generateTestData();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);

        ArrayType<String[], String> stringArrayType = ArrayType.STRING_ARRAY_TYPE;
        ArrayType<?, ?> nestedArrayType = ArrayType.of(stringArrayType);

        MapType<?, ?> stringMapType = new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE);
        MapType<?, ?> nestedMapType = new MapType<>(BasicType.STRING_TYPE, stringMapType);

        SeaTunnelRowType configRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "nested_skills", "nested_map"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE,
                            nestedArrayType,
                            nestedMapType
                        });

        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfoWithUserConfigRowType(
                        AutoGenerateParquetDataWithNestedArray.DATA_FILE_PATH, configRowType);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);

        Assertions.assertEquals(ArrayType.class, seaTunnelRowTypeInfo.getFieldType(2).getClass());
        ArrayType<?, ?> nestedSkillsType = (ArrayType<?, ?>) seaTunnelRowTypeInfo.getFieldType(2);
        Assertions.assertEquals(ArrayType.class, nestedSkillsType.getElementType().getClass());

        Assertions.assertEquals(MapType.class, seaTunnelRowTypeInfo.getFieldType(3).getClass());
        MapType<?, ?> nestedMapFieldType = (MapType<?, ?>) seaTunnelRowTypeInfo.getFieldType(3);
        Assertions.assertEquals(MapType.class, nestedMapFieldType.getValueType().getClass());

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(
                AutoGenerateParquetDataWithNestedArray.DATA_FILE_PATH, "1", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertEquals(1, rows.size());

        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals("Alice", row.getField(1).toString());

        Object[] nestedArray = (Object[]) row.getField(2);
        Assertions.assertNotNull(nestedArray);
        Assertions.assertEquals(2, nestedArray.length);

        String[] firstArray = (String[]) nestedArray[0];
        Assertions.assertEquals(2, firstArray.length);
        Assertions.assertEquals("Java", firstArray[0]);
        Assertions.assertEquals("Python", firstArray[1]);

        String[] secondArray = (String[]) nestedArray[1];
        Assertions.assertEquals(2, secondArray.length);
        Assertions.assertEquals("C++", secondArray[0]);
        Assertions.assertEquals("Go", secondArray[1]);

        HashMap<?, ?> nestedMap = (HashMap<?, ?>) row.getField(3);
        Assertions.assertNotNull(nestedMap);
        Assertions.assertEquals(2, nestedMap.size());

        HashMap<?, ?> location1 = (HashMap<?, ?>) nestedMap.get("location1");
        Assertions.assertNotNull(location1);
        Assertions.assertEquals("Beijing", location1.get("city"));
        Assertions.assertEquals("China", location1.get("country"));

        HashMap<?, ?> location2 = (HashMap<?, ?>) nestedMap.get("location2");
        Assertions.assertNotNull(location2);
        Assertions.assertEquals("Shanghai", location2.get("city"));
        Assertions.assertEquals("China", location2.get("country"));

        AutoGenerateParquetDataWithNestedArray.deleteFile();
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetReadArrayOfMap() throws Exception {
        AutoGenerateParquetDataWithArrayOfMap.generateTestData();
        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);
        SeaTunnelRowType seaTunnelRowTypeInfo =
                parquetReadStrategy.getSeaTunnelRowTypeInfo(
                        AutoGenerateParquetDataWithArrayOfMap.DATA_FILE_PATH);
        Assertions.assertNotNull(seaTunnelRowTypeInfo);

        TestCollector testCollector = new TestCollector();
        parquetReadStrategy.read(
                AutoGenerateParquetDataWithArrayOfMap.DATA_FILE_PATH, "1", testCollector);
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertEquals(1, rows.size());

        SeaTunnelRow row = rows.get(0);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals("Bob", row.getField(1).toString());

        Object[] arrayOfMaps = (Object[]) row.getField(2);
        Assertions.assertNotNull(arrayOfMaps);
        Assertions.assertEquals(2, arrayOfMaps.length);

        HashMap<?, ?> firstMap = (HashMap<?, ?>) arrayOfMaps[0];
        Assertions.assertEquals("Engineering", firstMap.get("department"));
        Assertions.assertEquals("Beijing", firstMap.get("location"));

        HashMap<?, ?> secondMap = (HashMap<?, ?>) arrayOfMaps[1];
        Assertions.assertEquals("Marketing", secondMap.get("department"));
        Assertions.assertEquals("Shanghai", secondMap.get("location"));

        AutoGenerateParquetDataWithArrayOfMap.deleteFile();
    }

    public static class AutoGenerateParquetDataWithNestedArray {

        public static final String DATA_FILE_PATH = "/tmp/data_nested_array.parquet";

        public static void generateTestData() throws IOException {
            deleteFile();

            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":\"int\"},"
                            + "{\"name\":\"name\",\"type\":\"string\"},"
                            + "{\"name\":\"nested_skills\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"array\",\"items\":\"string\"}}},"
                            + "{\"name\":\"nested_map\",\"type\":{\"type\":\"map\",\"values\":{\"type\":\"map\",\"values\":\"string\"}}}"
                            + "]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();
            Path file = new Path(DATA_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            GenericRecord record = new GenericData.Record(schema);
            record.put("id", 1);
            record.put("name", "Alice");

            Schema nestedArraySchema = schema.getField("nested_skills").schema();
            Schema innerArraySchema = nestedArraySchema.getElementType();

            GenericArray<GenericArray<Utf8>> nestedSkills =
                    new GenericData.Array<>(2, nestedArraySchema);

            GenericArray<Utf8> skills1 = new GenericData.Array<>(2, innerArraySchema);
            skills1.add(new Utf8("Java"));
            skills1.add(new Utf8("Python"));

            GenericArray<Utf8> skills2 = new GenericData.Array<>(2, innerArraySchema);
            skills2.add(new Utf8("C++"));
            skills2.add(new Utf8("Go"));

            nestedSkills.add(skills1);
            nestedSkills.add(skills2);

            record.put("nested_skills", nestedSkills);

            Map<Utf8, Map<Utf8, Utf8>> nestedMap = new HashMap<>();

            Map<Utf8, Utf8> innerMap1 = new HashMap<>();
            innerMap1.put(new Utf8("city"), new Utf8("Beijing"));
            innerMap1.put(new Utf8("country"), new Utf8("China"));

            Map<Utf8, Utf8> innerMap2 = new HashMap<>();
            innerMap2.put(new Utf8("city"), new Utf8("Shanghai"));
            innerMap2.put(new Utf8("country"), new Utf8("China"));

            nestedMap.put(new Utf8("location1"), innerMap1);
            nestedMap.put(new Utf8("location2"), innerMap2);

            record.put("nested_map", nestedMap);

            writer.write(record);
            writer.close();
        }

        public static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
        }
    }

    public static class AutoGenerateParquetDataWithNestedBytesArray {

        public static final String DATA_FILE_PATH = "/tmp/data_nested_bytes_array.parquet";

        public static void generateTestData() throws IOException {
            deleteFile();
            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":{\"type\": \"array\", \"items\": {\"type\": \"array\", \"items\": \"bytes\"}}},{\"name\":\"id2\",\"type\":{\"type\": \"array\", \"items\": {\"type\": \"array\", \"items\": \"bytes\"}}},{\"name\":\"long\",\"type\":\"long\"}]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();

            Path file = new Path(DATA_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            GenericRecord record1 = new GenericData.Record(schema);

            Schema idSchema = schema.getField("id").schema();
            Schema innerArraySchema = idSchema.getElementType();

            GenericArray<GenericArray<ByteBuffer>> id = new GenericData.Array<>(1, idSchema);

            GenericArray<ByteBuffer> innerArray1 = new GenericData.Array<>(2, innerArraySchema);
            innerArray1.add(ByteBuffer.wrap(new byte[] {1, 2, 3}));
            innerArray1.add(ByteBuffer.wrap(new byte[] {4, 5, 6}));

            id.add(innerArray1);

            GenericArray<GenericArray<ByteBuffer>> id2 = new GenericData.Array<>(1, idSchema);

            GenericArray<ByteBuffer> innerArray2 = new GenericData.Array<>(3, innerArraySchema);
            innerArray2.add(ByteBuffer.wrap(new byte[] {13, 14}));
            innerArray2.add(ByteBuffer.wrap(new byte[] {15, 16}));
            innerArray2.add(ByteBuffer.wrap(new byte[] {17, 18}));

            id2.add(innerArray2);

            record1.put("id", id);
            record1.put("id2", id2);
            record1.put("long", Long.MAX_VALUE);
            writer.write(record1);
            writer.close();
        }

        public static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
        }
    }

    public static class AutoGenerateParquetDataWithArrayOfMap {

        public static final String DATA_FILE_PATH = "/tmp/data_array_of_map.parquet";

        public static void generateTestData() throws IOException {
            deleteFile();

            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":\"int\"},"
                            + "{\"name\":\"name\",\"type\":\"string\"},"
                            + "{\"name\":\"locations\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"map\",\"values\":\"string\"}}}"
                            + "]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();
            Path file = new Path(DATA_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            GenericRecord record = new GenericData.Record(schema);
            record.put("id", 1);
            record.put("name", "Bob");

            Schema arrayOfMapSchema = schema.getField("locations").schema();
            GenericArray<Map<Utf8, Utf8>> locations = new GenericData.Array<>(2, arrayOfMapSchema);

            Map<Utf8, Utf8> location1 = new HashMap<>();
            location1.put(new Utf8("department"), new Utf8("Engineering"));
            location1.put(new Utf8("location"), new Utf8("Beijing"));

            Map<Utf8, Utf8> location2 = new HashMap<>();
            location2.put(new Utf8("department"), new Utf8("Marketing"));
            location2.put(new Utf8("location"), new Utf8("Shanghai"));

            locations.add(location1);
            locations.add(location2);

            record.put("locations", locations);

            writer.write(record);
            writer.close();
        }

        public static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
        }
    }

    public static class NativeParquetWriter {

        public static final String DATA_FILE_PATH = "/tmp/data_native.parquet";

        public static MessageType createSchema() {
            return Types.buildMessage()
                    .required(INT32)
                    .as(LogicalTypeAnnotation.intType(32, true))
                    .named("id")
                    .named("User");
        }

        // 2. write data
        public static void generateTestData() throws IOException {
            deleteFile();
            MessageType schema = createSchema();
            Configuration conf = new Configuration();

            GroupWriteSupport.setSchema(schema, conf);

            Path file = new Path(DATA_FILE_PATH);
            try (ParquetWriter<Group> writer =
                    ExampleParquetWriter.builder(file)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build()) {

                Group record1 = new SimpleGroup(schema);
                record1.add("id", 1);

                writer.write(record1);
            }
        }

        private static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
        }
    }

    public static class NativeParquetWriterWithAvroIncompatibleColumn {

        public static final String DATA_FILE_PATH = "/tmp/data_invalid_avro_column.parquet";

        public static MessageType createSchema() {
            return Types.buildMessage()
                    .required(INT32)
                    .named("id")
                    .required(BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("job_blue-collar")
                    .named("User");
        }

        public static void generateTestData() throws IOException {
            deleteFile();
            MessageType schema = createSchema();
            Configuration conf = new Configuration();
            GroupWriteSupport.setSchema(schema, conf);

            Path file = new Path(DATA_FILE_PATH);
            try (ParquetWriter<Group> writer =
                    ExampleParquetWriter.builder(file)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build()) {
                Group record = new SimpleGroup(schema);
                record.add("id", 1);
                record.add("job_blue-collar", "engineer");
                writer.write(record);
            }
        }

        private static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
            File checksumFile = new File(DATA_FILE_PATH + ".crc");
            if (checksumFile.exists()) {
                checksumFile.delete();
            }
        }
    }

    public static class NativeParquetWriterWithAvroIncompatibleColumnAndList {

        public static final String DATA_FILE_PATH =
                "/tmp/data_invalid_avro_column_with_list.parquet";

        public static MessageType createSchema() {
            return Types.buildMessage()
                    .required(INT32)
                    .named("id")
                    .required(BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("job_blue-collar")
                    .optionalList()
                    .optionalElement(BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("skill-tags")
                    .named("User");
        }

        public static void generateTestData() throws IOException {
            deleteFile();
            MessageType schema = createSchema();
            Configuration conf = new Configuration();
            GroupWriteSupport.setSchema(schema, conf);

            Path file = new Path(DATA_FILE_PATH);
            try (ParquetWriter<Group> writer =
                    ExampleParquetWriter.builder(file)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build()) {
                Group record = new SimpleGroup(schema);
                record.add("id", 1);
                record.add("job_blue-collar", "engineer");
                Group listGroup = record.addGroup("skill-tags");
                listGroup.addGroup(0).append("element", "java");
                listGroup.addGroup(0).append("element", "python");
                writer.write(record);
            }
        }

        private static void deleteFile() {
            File parquetFile = new File(DATA_FILE_PATH);
            if (parquetFile.exists()) {
                parquetFile.delete();
            }
            File checksumFile = new File(DATA_FILE_PATH + ".crc");
            if (checksumFile.exists()) {
                checksumFile.delete();
            }
        }
    }

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetSchemaMerge() throws Exception {
        AutoGenerateParquetDataWithSchemaMerge.generateTestData();

        ParquetReadStrategy parquetReadStrategy = new ParquetReadStrategy();
        LocalFileSystemConf.LocalConf localConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        parquetReadStrategy.init(localConf);

        Map<String, Object> props = new HashMap<>();
        props.put(FileBaseSourceOptions.FILENAME_EXTENSION.key(), "parquet");
        props.put(FileBaseSourceOptions.SORT_FILES_BY_MOD_TIME.key(), true);

        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(props);

        parquetReadStrategy.setPluginConfig(readonlyConfig.toConfig());

        List<String> fileNames =
                parquetReadStrategy.getFileNamesByPath(
                        AutoGenerateParquetDataWithSchemaMerge.TMP_PATH);
        Assertions.assertNotNull(fileNames);
        Assertions.assertEquals(2, fileNames.size());

        String firstFileName = fileNames.get(0);
        Assertions.assertNotNull(firstFileName);

        SeaTunnelRowType firstFileRowType =
                parquetReadStrategy.getSeaTunnelRowTypeInfoWithUserConfigRowType(
                        firstFileName, null);
        Assertions.assertNotNull(firstFileRowType);
        String[] fieldNames = firstFileRowType.getFieldNames();
        Assertions.assertNotNull(fieldNames);
        Assertions.assertEquals(5, fieldNames.length);
        Assertions.assertEquals("id", fieldNames[0]);
        Assertions.assertEquals("name", fieldNames[1]);
        Assertions.assertEquals("age", fieldNames[2]);
        Assertions.assertEquals("salary", fieldNames[3]);
        Assertions.assertEquals("department", fieldNames[4]);

        AutoGenerateParquetDataWithSchemaMerge.deleteFiles();
    }

    public static class AutoGenerateParquetDataWithSchemaMerge {

        public static final String TMP_PATH = "/tmp/seatunnel/parquet/schemaMerge/";
        public static final String OLD_FILE_PATH = TMP_PATH + "/old_data.parquet";
        public static final String NEW_FILE_PATH = TMP_PATH + "/new_data.parquet";

        public static void generateTestData() throws IOException {
            deleteFiles();

            generateOldParquetFile();
            generateNewParquetFile();
        }

        public static void generateOldParquetFile() throws IOException {
            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":\"int\"},"
                            + "{\"name\":\"name\",\"type\":\"string\"},"
                            + "{\"name\":\"age\",\"type\":\"int\"},"
                            + "{\"name\":\"salary\",\"type\":\"float\"}"
                            + "]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();
            Path file = new Path(OLD_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            GenericRecord record = new GenericData.Record(schema);
            record.put("id", 1);
            record.put("name", "Alice");
            record.put("age", 30);
            record.put("salary", 50000.0f);

            writer.write(record);
            writer.close();
        }

        public static void generateNewParquetFile() throws IOException {
            String schemaString =
                    "{\"type\":\"record\",\"name\":\"User\",\"fields\":["
                            + "{\"name\":\"id\",\"type\":\"int\"},"
                            + "{\"name\":\"name\",\"type\":\"string\"},"
                            + "{\"name\":\"age\",\"type\":\"int\"},"
                            + "{\"name\":\"salary\",\"type\":\"float\"},"
                            + "{\"name\":\"department\",\"type\":\"string\"}"
                            + "]}";
            Schema schema = new Schema.Parser().parse(schemaString);

            Configuration conf = new Configuration();
            Path file = new Path(NEW_FILE_PATH);

            ParquetWriter<GenericRecord> writer =
                    AvroParquetWriter.<GenericRecord>builder(file)
                            .withSchema(schema)
                            .withConf(conf)
                            .withCompressionCodec(CompressionCodecName.SNAPPY)
                            .build();

            GenericRecord record = new GenericData.Record(schema);
            record.put("id", 2);
            record.put("name", "Bob");
            record.put("age", 35);
            record.put("salary", 60000.0f);
            record.put("department", "Engineering");

            writer.write(record);
            writer.close();
        }

        public static void deleteFiles() {
            File oldFile = new File(OLD_FILE_PATH);
            if (oldFile.exists()) {
                oldFile.delete();
            }
            File newFile = new File(NEW_FILE_PATH);
            if (newFile.exists()) {
                newFile.delete();
            }
        }
    }
}
