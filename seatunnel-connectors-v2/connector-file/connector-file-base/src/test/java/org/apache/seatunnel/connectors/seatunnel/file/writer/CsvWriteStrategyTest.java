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

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.CsvWriteStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.WriteStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.CsvReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.ReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.util.LocalFileSystemConf;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

@Slf4j
public class CsvWriteStrategyTest {
    private static final String TMP_PATH = "file:///tmp/seatunnel/csv/test";

    @DisabledOnOs(OS.WINDOWS)
    @Test
    public void testParquetWriteInt96() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "file:///tmp/seatunnel/csv/int96");
        writeConfig.put("file_format_type", FileFormat.CSV.name());

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "age"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                        });
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        CsvWriteStrategy writeStrategy = new CsvWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(new SeaTunnelRow(new Object[] {1, "a", 20}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        CsvReadStrategy readStrategy = new CsvReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(TMP_PATH);
        readStrategy.setPluginConfig(ConfigFactory.empty());
        readStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"id", "name", "age"},
                                new SeaTunnelDataType[] {
                                    BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                                })));
        Assertions.assertEquals(1, readFiles.size());
        String readFilePath = readFiles.get(0);
        List<SeaTunnelRow> readRows = new ArrayList<>();
        Collector<SeaTunnelRow> readCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        Assertions.assertEquals(1, record.getField(0));
                        Assertions.assertEquals("a", record.getField(1));
                        Assertions.assertEquals(20, record.getField(2));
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
    public void testCsv2() throws Exception {
        Map<String, Object> writeConfig = new HashMap<>();
        writeConfig.put("tmp_path", TMP_PATH);
        writeConfig.put("path", "file:///tmp/seatunnel/csv/int96");
        writeConfig.put("file_format_type", FileFormat.CSV.name());
        writeConfig.put("field_delimiter", ",");

        SeaTunnelRowType writeRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "age"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                        });
        FileSinkConfig writeSinkConfig =
                new FileSinkConfig(ReadonlyConfig.fromMap(writeConfig), writeRowType);
        CsvWriteStrategy writeStrategy = new CsvWriteStrategy(writeSinkConfig);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);
        writeStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable("test", null, null, "test", writeRowType));
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(new SeaTunnelRow(new Object[] {1, "a", 20}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        CsvReadStrategy readStrategy = new CsvReadStrategy();
        readStrategy.init(hadoopConf);
        List<String> readFiles = readStrategy.getFileNamesByPath(TMP_PATH);
        readStrategy.setPluginConfig(ConfigFactory.empty());
        readStrategy.setCatalogTable(
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"id", "name", "age"},
                                new SeaTunnelDataType[] {
                                    BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                                })));
        Assertions.assertEquals(1, readFiles.size());
        String readFilePath = readFiles.get(0);
        List<SeaTunnelRow> readRows = new ArrayList<>();
        Collector<SeaTunnelRow> readCollector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        Assertions.assertEquals(1, record.getField(0));
                        Assertions.assertEquals("a", record.getField(1));
                        Assertions.assertEquals(20, record.getField(2));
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

    /** Runs through the public options, before and after a schema change. */
    @DisabledOnOs(OS.WINDOWS)
    @ParameterizedTest
    @EnumSource(
            value = FileFormat.class,
            names = {"CSV", "TEXT"})
    public void testBytesEncodingOption(FileFormat format, @TempDir Path dir) throws Exception {
        byte[] notUtf8 = {(byte) 0xFF, 0, ',', '\n', (byte) 0x80};

        List<byte[]> base64 = writeAndReadBytes(format, dir.resolve("base64"), "base64", notUtf8);
        Assertions.assertEquals(2, base64.size());
        Assertions.assertArrayEquals(notUtf8, base64.get(0));
        Assertions.assertArrayEquals(notUtf8, base64.get(1));

        // Without the option the files keep plain text, also when it looks like Base64.
        byte[] text = "aGVsbG8=".getBytes(StandardCharsets.UTF_8);
        List<byte[]> plain = writeAndReadBytes(format, dir.resolve("plain"), null, text);
        Assertions.assertEquals(2, plain.size());
        Assertions.assertArrayEquals(text, plain.get(0));
        Assertions.assertArrayEquals(text, plain.get(1));
    }

    private static List<byte[]> writeAndReadBytes(
            FileFormat format, Path dir, String bytesEncoding, byte[] value) throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("tmp_path", "file://" + dir);
        options.put("path", "file://" + dir.resolveSibling(dir.getFileName() + "-target"));
        options.put("file_format_type", format.name());
        options.put("schema_evolution_enabled", true);
        if (bytesEncoding != null) {
            options.put("bytes_encoding", bytesEncoding);
        }
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "data"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE, PrimitiveByteArrayType.INSTANCE
                        });
        CatalogTable table = CatalogTableUtil.getCatalogTable("test", null, null, "test", rowType);
        LocalFileSystemConf.LocalConf hadoopConf =
                new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT);

        WriteStrategy<?> writeStrategy =
                format.getWriteStrategy(
                        new FileSinkConfig(ReadonlyConfig.fromMap(options), rowType));
        writeStrategy.setCatalogTable(table);
        writeStrategy.init(hadoopConf, "test1", "test1", 0);
        writeStrategy.beginTransaction(1L);
        writeStrategy.write(new SeaTunnelRow(new Object[] {1, value}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.beginTransaction(2L);
        writeStrategy.applySchemaChange(
                AlterTableAddColumnEvent.add(
                        table.getTableId(),
                        PhysicalColumn.of("note", BasicType.STRING_TYPE, 10L, true, null, null)));
        writeStrategy.write(new SeaTunnelRow(new Object[] {2, value, "n"}));
        writeStrategy.finishAndCloseFile();
        writeStrategy.close();

        ReadStrategy readStrategy = format.getReadStrategy();
        readStrategy.init(hadoopConf);
        readStrategy.setPluginConfig(ConfigFactory.parseMap(options));
        List<String> files = readStrategy.getFileNamesByPath("file://" + dir);
        readStrategy.setCatalogTable(table);
        Map<Integer, byte[]> values = new TreeMap<>();
        Collector<SeaTunnelRow> collector =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow row) {
                        values.put((Integer) row.getField(0), (byte[]) row.getField(1));
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return null;
                    }
                };
        for (String file : files) {
            readStrategy.read(file, "test", collector);
        }
        readStrategy.close();
        return new ArrayList<>(values.values());
    }
}
