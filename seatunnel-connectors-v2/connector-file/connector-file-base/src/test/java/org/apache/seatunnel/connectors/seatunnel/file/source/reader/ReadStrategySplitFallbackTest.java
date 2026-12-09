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

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.file.util.LocalFileSystemConf;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

public class ReadStrategySplitFallbackTest {

    private static final class ListCollector implements Collector<SeaTunnelRow> {
        private final List<SeaTunnelRow> rows;
        private final Object checkpointLock = new Object();

        private ListCollector(List<SeaTunnelRow> rows) {
            this.rows = rows;
        }

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return checkpointLock;
        }
    }

    @Test
    void testTextReadStrategyShouldSkipHeaderWhenEnableSplitButNoRangeInSplit() throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(FileBaseSourceOptions.FILE_PATH.key(), "/tmp/test");
        configMap.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), true);
        configMap.put(FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER.key(), 1L);
        Config pluginConfig = ConfigFactory.parseMap(configMap);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable catalogTable = CatalogTableUtil.getCatalogTable("test", rowType);

        List<SeaTunnelRow> rows = new ArrayList<>();
        ListCollector collector = new ListCollector(rows);
        FileSourceSplit split = new FileSourceSplit("test", "/tmp/test/e2e.txt");

        try (TextReadStrategy strategy = new TextReadStrategy()) {
            strategy.setPluginConfig(pluginConfig);
            strategy.setCatalogTable(catalogTable);

            strategy.readProcess(
                    split,
                    collector,
                    new ByteArrayInputStream("name\na\n".getBytes(StandardCharsets.UTF_8)),
                    Collections.emptyMap(),
                    "e2e.txt");
        }

        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("a", rows.get(0).getField(0));
    }

    @Test
    void testTextReadStrategyShouldHonorExplicitRangeWhenFileSplitIsDisabled() throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(FileBaseSourceOptions.FILE_PATH.key(), "test-input");
        Config pluginConfig = ConfigFactory.parseMap(configMap);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"message"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable catalogTable = CatalogTableUtil.getCatalogTable("test", rowType);

        List<SeaTunnelRow> rows = new ArrayList<>();
        ListCollector collector = new ListCollector(rows);
        FileSourceSplit split = new FileSourceSplit("test", "test-input/e2e.txt", 4L, 4L);

        try (TextReadStrategy strategy = new TextReadStrategy()) {
            strategy.setPluginConfig(pluginConfig);
            strategy.setCatalogTable(catalogTable);
            strategy.readProcess(
                    split,
                    collector,
                    new ByteArrayInputStream("old\nnew\n".getBytes(StandardCharsets.UTF_8)),
                    Collections.emptyMap(),
                    "e2e.txt");
            Assertions.assertEquals(4L, strategy.getLastReadBytes());
        }

        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("new", rows.get(0).getField(0));
    }

    @Test
    void testCsvReadStrategyShouldUseHeaderWhenEnableSplitButNoRangeInSplit() throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(FileBaseSourceOptions.FILE_PATH.key(), "/tmp/test");
        configMap.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), true);
        configMap.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), true);
        Config pluginConfig = ConfigFactory.parseMap(configMap);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable catalogTable = CatalogTableUtil.getCatalogTable("test", rowType);

        List<SeaTunnelRow> rows = new ArrayList<>();
        ListCollector collector = new ListCollector(rows);
        FileSourceSplit split = new FileSourceSplit("test", "/tmp/test/e2e.csv");

        try (CsvReadStrategy strategy = new CsvReadStrategy()) {
            strategy.setPluginConfig(pluginConfig);
            strategy.setCatalogTable(catalogTable);

            strategy.readProcess(
                    split,
                    collector,
                    new ByteArrayInputStream("id,name\n1,a\n".getBytes(StandardCharsets.UTF_8)),
                    Collections.emptyMap(),
                    "e2e.csv");
        }

        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(1, rows.get(0).getField(0));
        Assertions.assertEquals("a", rows.get(0).getField(1));
    }

    // ---- parse_error_handle_way -------------------------------------------------------------

    private static final SeaTunnelRowType ID_NAME_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "name"},
                    new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});

    private static Config parseErrorConfig(String way, Map<String, Object> extra) {
        Map<String, Object> configMap = new HashMap<>(extra);
        configMap.put(FileBaseSourceOptions.FILE_PATH.key(), "/tmp/test");
        configMap.put(FileBaseSourceOptions.PARSE_PARTITION_FROM_PATH.key(), false);
        if (way != null) {
            configMap.put(FileBaseSourceOptions.PARSE_ERROR_HANDLE_WAY.key(), way);
        }
        return ConfigFactory.parseMap(configMap);
    }

    private static List<SeaTunnelRow> readWith(
            AbstractReadStrategy strategy,
            Config config,
            String fileName,
            String content,
            Collector<SeaTunnelRow> collector,
            FileSourceSplit split)
            throws Exception {
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (AbstractReadStrategy s = strategy) {
            s.setPluginConfig(config);
            s.init(new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT));
            s.setCatalogTable(CatalogTableUtil.getCatalogTable("test", ID_NAME_TYPE));
            s.readProcess(
                    split,
                    collector == null ? new ListCollector(rows) : collector,
                    new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)),
                    Collections.emptyMap(),
                    fileName);
        }
        return rows;
    }

    private static void assertIdName(SeaTunnelRow row, int id, String name) {
        Assertions.assertEquals(id, row.getField(0));
        Assertions.assertEquals(name, row.getField(1));
    }

    private static final String TEXT_WITH_BAD_ROW = "1#a\nbad#b\n3#c\n";
    private static final String JSON_WITH_BAD_ROW =
            "{\"id\":1,\"name\":\"a\"}\n{\"id\":\"bad\",\"name\":\"b\"}\n{\"id\":3,\"name\":\"c\"}\n";
    private static final String CSV_WITH_BAD_ROW = "1,a\nbad,b\n3,c\n";

    private List<SeaTunnelRow> readBadRowContent(String format, String way, String content)
            throws Exception {
        Map<String, Object> extra = new HashMap<>();
        if ("csv".equals(format)) {
            extra.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), false);
        }
        if ("text".equals(format)) {
            extra.put(FileBaseSourceOptions.FIELD_DELIMITER.key(), "#");
        }
        AbstractReadStrategy strategy =
                "text".equals(format)
                        ? new TextReadStrategy()
                        : "json".equals(format) ? new JsonReadStrategy() : new CsvReadStrategy();
        return readWith(
                strategy,
                parseErrorConfig(way, extra),
                "e2e." + format,
                content,
                null,
                new FileSourceSplit("test", "/tmp/test/e2e." + format));
    }

    private static String badRowContent(String format) {
        return "text".equals(format)
                ? TEXT_WITH_BAD_ROW
                : "json".equals(format) ? JSON_WITH_BAD_ROW : CSV_WITH_BAD_ROW;
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "json", "csv"})
    void testSkipKeepsNeighboringRows(String format) throws Exception {
        List<SeaTunnelRow> rows = readBadRowContent(format, "SKIP", badRowContent(format));
        Assertions.assertEquals(2, rows.size());
        assertIdName(rows.get(0), 1, "a");
        assertIdName(rows.get(1), 3, "c");
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "json", "csv"})
    void testDefaultAndExplicitFailStillFail(String format) {
        Assertions.assertThrows(
                RuntimeException.class,
                () -> readBadRowContent(format, null, badRowContent(format)));
        Assertions.assertThrows(
                RuntimeException.class,
                () -> readBadRowContent(format, "FAIL", badRowContent(format)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "json", "csv"})
    void testSkipIsDeterministicWhenSameSplitIsReadAgain(String format) throws Exception {
        List<SeaTunnelRow> first = readBadRowContent(format, "SKIP", badRowContent(format));
        List<SeaTunnelRow> second = readBadRowContent(format, "SKIP", badRowContent(format));
        Assertions.assertEquals(first.size(), second.size());
        for (int i = 0; i < first.size(); i++) {
            Assertions.assertArrayEquals(first.get(i).getFields(), second.get(i).getFields());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "json", "csv"})
    void testSkippingEveryRowStillSucceedsWithoutRows(String format) throws Exception {
        String content =
                "text".equals(format)
                        ? "x#a\ny#b\n"
                        : "json".equals(format) ? "{\"id\":\"x\"}\n{\"id\":\"y\"}\n" : "x,a\ny,b\n";
        Assertions.assertTrue(readBadRowContent(format, "SKIP", content).isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"text", "json", "csv"})
    void testDownstreamFailureIsNotSwallowedUnderSkip(String format) {
        Collector<SeaTunnelRow> failing =
                new Collector<SeaTunnelRow>() {
                    @Override
                    public void collect(SeaTunnelRow record) {
                        throw new IllegalStateException("downstream");
                    }

                    @Override
                    public Object getCheckpointLock() {
                        return new Object();
                    }
                };
        Map<String, Object> extra = new HashMap<>();
        if ("csv".equals(format)) {
            extra.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), false);
        }
        if ("text".equals(format)) {
            extra.put(FileBaseSourceOptions.FIELD_DELIMITER.key(), "#");
        }
        AbstractReadStrategy strategy =
                "text".equals(format)
                        ? new TextReadStrategy()
                        : "json".equals(format) ? new JsonReadStrategy() : new CsvReadStrategy();
        RuntimeException e =
                Assertions.assertThrows(
                        RuntimeException.class,
                        () ->
                                readWith(
                                        strategy,
                                        parseErrorConfig("SKIP", extra),
                                        "e2e." + format,
                                        badRowContent(format),
                                        failing,
                                        new FileSourceSplit("test", "/tmp/test/e2e." + format)));
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        Assertions.assertEquals("downstream", root.getMessage());
    }

    @Test
    void testUnsupportedSchemaTypeStaysFatalUnderSkip() {
        // a schema type the reader cannot convert fails for every row: it is a configuration
        // problem, not a bad row, so it must not be skipped
        SeaTunnelRowType unsupported =
                new SeaTunnelRowType(
                        new String[] {"id"},
                        new SeaTunnelDataType[] {VectorType.VECTOR_BINARY_TYPE});
        Config config = parseErrorConfig("SKIP", Collections.emptyMap());
        Assertions.assertThrows(
                RuntimeException.class,
                () -> {
                    try (JsonReadStrategy strategy = new JsonReadStrategy()) {
                        strategy.setPluginConfig(config);
                        strategy.init(new LocalFileSystemConf.LocalConf(FS_DEFAULT_NAME_DEFAULT));
                        strategy.setCatalogTable(
                                CatalogTableUtil.getCatalogTable("test", unsupported));
                        strategy.readProcess(
                                new FileSourceSplit("test", "/tmp/test/e2e.json"),
                                new ListCollector(new ArrayList<>()),
                                new ByteArrayInputStream(
                                        "{\"id\":1}\n".getBytes(StandardCharsets.UTF_8)),
                                Collections.emptyMap(),
                                "e2e.json");
                    }
                });
    }

    @Test
    void testSkipDoesNotCountBlankTextLines() throws Exception {
        List<SeaTunnelRow> rows = readBadRowContent("text", "SKIP", "1#a\n\n   \nbad#b\n3#c\n");
        Assertions.assertEquals(2, rows.size());
    }

    @Test
    void testSkipAppliesToCsvRecordShorterThanHeader() throws Exception {
        Map<String, Object> extra = new HashMap<>();
        extra.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), false);
        List<SeaTunnelRow> rows =
                readWith(
                        new CsvReadStrategy(),
                        parseErrorConfig("SKIP", extra),
                        "e2e.csv",
                        "1,a\n2\n3,c\n",
                        null,
                        new FileSourceSplit("test", "/tmp/test/e2e.csv"));
        Assertions.assertEquals(2, rows.size());
        assertIdName(rows.get(0), 1, "a");
        assertIdName(rows.get(1), 3, "c");
    }

    @Test
    void testCsvParserLevelFailureStaysFatalUnderSkip() {
        Map<String, Object> extra = new HashMap<>();
        extra.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), false);
        Assertions.assertThrows(
                RuntimeException.class,
                () ->
                        readWith(
                                new CsvReadStrategy(),
                                parseErrorConfig("SKIP", extra),
                                "e2e.csv",
                                "1,a\n\"unterminated,b\n3,c\n",
                                null,
                                new FileSourceSplit("test", "/tmp/test/e2e.csv")));
    }

    @Test
    void testSkipWithByteRangeSplitDoesNotChangeOtherSplits() throws Exception {
        // split layout must not change which rows are skipped: [0,10) and [10,end) together
        // emit exactly what the whole file emits (10 is the first byte after the second line)
        String content = "1#a\nbad#b\n3#c\n4#d\n";
        Map<String, Object> extra = new HashMap<>();
        extra.put(FileBaseSourceOptions.FIELD_DELIMITER.key(), "#");
        extra.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), true);
        long total = content.getBytes(StandardCharsets.UTF_8).length;
        List<SeaTunnelRow> whole =
                readWith(
                        new TextReadStrategy(),
                        parseErrorConfig("SKIP", extra),
                        "e2e.txt",
                        content,
                        null,
                        new FileSourceSplit("test", "/tmp/test/e2e.txt", 0, total));
        List<SeaTunnelRow> parts = new ArrayList<>();
        parts.addAll(
                readWith(
                        new TextReadStrategy(),
                        parseErrorConfig("SKIP", extra),
                        "e2e.txt",
                        content,
                        null,
                        new FileSourceSplit("test", "/tmp/test/e2e.txt", 0, 10)));
        parts.addAll(
                readWith(
                        new TextReadStrategy(),
                        parseErrorConfig("SKIP", extra),
                        "e2e.txt",
                        content,
                        null,
                        new FileSourceSplit("test", "/tmp/test/e2e.txt", 10, total - 10)));
        Assertions.assertEquals(3, whole.size());
        Assertions.assertEquals(whole.size(), parts.size());
        for (int i = 0; i < whole.size(); i++) {
            Assertions.assertArrayEquals(whole.get(i).getFields(), parts.get(i).getFields());
        }
    }
}
