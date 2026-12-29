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
package org.apache.seatunnel.connectors.seatunnel.file.local;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.local.config.LocalFileHadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.local.source.split.LocalFileAccordingToSplitSizeSplitStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.CsvReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.ReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.TextReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.AccordingToSplitSizeSplitStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSourceSplit;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;

import lombok.Getter;
import lombok.SneakyThrows;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT;

public class SplitFileStrategyTest {

    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "In the Windows environment, the newline character of the text file is '\\r\\n', and the byte length and newline character are inconsistent, which will cause the test case to fail.")
    @SneakyThrows
    @Test
    public void testSplitNoSkipHeader() {
        URL url = getClass().getClassLoader().getResource("test_split_csv_data.csv");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "\n", 0L, "utf-8", 100L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(2, splits.size());
            // check split-1
            Assertions.assertEquals(0, splits.get(0).getStart());
            Assertions.assertEquals(105, splits.get(0).getLength());
            // check split-2
            Assertions.assertEquals(105, splits.get(1).getStart());
            Assertions.assertEquals(85, splits.get(1).getLength());
        }
    }

    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "In the Windows environment, the newline character of the text file is '\\r\\n', and the byte length and newline character are inconsistent, which will cause the test case to fail.")
    @SneakyThrows
    @Test
    public void testSplitSkipHeader() {
        URL url = getClass().getClassLoader().getResource("test_split_csv_data.csv");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "\n", 1L, "utf-8", 30L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(4, splits.size());
            // check split-1
            Assertions.assertEquals(21, splits.get(0).getStart());
            Assertions.assertEquals(41, splits.get(0).getLength());
            // check split-2
            Assertions.assertEquals(62, splits.get(1).getStart());
            Assertions.assertEquals(43, splits.get(1).getLength());
            // check split-3
            Assertions.assertEquals(105, splits.get(2).getStart());
            Assertions.assertEquals(43, splits.get(2).getLength());
            // check split-4
            Assertions.assertEquals(148, splits.get(3).getStart());
            Assertions.assertEquals(42, splits.get(3).getLength());
        }
    }

    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "In the Windows environment, the newline character of the text file is '\\r\\n', and the byte length and newline character are inconsistent, which will cause the test case to fail.")
    @SneakyThrows
    @Test
    public void testSplitSkipHeaderLargeSize() {
        URL url = getClass().getClassLoader().getResource("test_split_csv_data.csv");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "\n", 1L, "utf-8", 300L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(1, splits.size());
            // check split-1
            Assertions.assertEquals(21, splits.get(0).getStart());
            Assertions.assertEquals(169, splits.get(0).getLength());
        }
    }

    @DisabledOnOs(
            value = OS.WINDOWS,
            disabledReason =
                    "In the Windows environment, the newline character of the text file is '\\r\\n', and the byte length and newline character are inconsistent, which will cause the test case to fail.")
    @SneakyThrows
    @Test
    public void testSplitSkipHeaderSmallSize() {
        URL url = getClass().getClassLoader().getResource("test_split_csv_data.csv");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "\n", 1L, "utf-8", 3L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(8, splits.size());
            // check split
            Assertions.assertEquals(21, splits.get(0).getStart());
            Assertions.assertEquals(42, splits.get(1).getStart());
            Assertions.assertEquals(62, splits.get(2).getStart());
            Assertions.assertEquals(82, splits.get(3).getStart());
            Assertions.assertEquals(105, splits.get(4).getStart());
            Assertions.assertEquals(126, splits.get(5).getStart());
            Assertions.assertEquals(148, splits.get(6).getStart());
            Assertions.assertEquals(169, splits.get(7).getStart());
        }
    }

    @SneakyThrows
    @Test
    public void testSplitSkipHeaderSpecialRowDelimiter() {
        URL url =
                getClass()
                        .getClassLoader()
                        .getResource("test_split_special_row_delimiter_data.txt");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "|^|", 1L, "utf-8", 80L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(2, splits.size());
            // check split-1
            Assertions.assertEquals(23, splits.get(0).getStart());
            Assertions.assertEquals(92, splits.get(0).getLength());
            // check split-2
            Assertions.assertEquals(115, splits.get(1).getStart());
            Assertions.assertEquals(91, splits.get(1).getLength());
        }
    }

    @SneakyThrows
    @Test
    public void testSplitEmpty() {
        URL url = getClass().getClassLoader().getResource("test_split_empty_data.csv");
        String realPath = Paths.get(url.toURI()).toString();
        try (AccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(), "\n", 1L, "utf-8", 300L)) {
            final List<FileSourceSplit> splits =
                    localFileSplitStrategy.split("test.table", realPath);
            Assertions.assertEquals(0, splits.size());
        }
    }

    @Test
    public void testUtf8BomCsvSplitRead() throws Exception {
        String realPath;
        final List<FileSourceSplit> splits;
        try (LocalFileAccordingToSplitSizeSplitStrategy localFileSplitStrategy =
                new LocalFileAccordingToSplitSizeSplitStrategy("\n", 0L, "utf-8", 1024 * 5L)) {
            URL url = getClass().getClassLoader().getResource("utf8_bom_split.csv");
            realPath = Paths.get(url.toURI()).toString();
            splits = localFileSplitStrategy.split("test.table", realPath);
        }
        Assertions.assertEquals(3, splits.size());

        CatalogTable catalogTable =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {
                                    "id",
                                    "username",
                                    "email",
                                    "phone",
                                    "address",
                                    "city",
                                    "province",
                                    "country",
                                    "zip_code",
                                    "register_date",
                                    "login_time",
                                    "total_score",
                                    "avg_score",
                                    "is_active"
                                },
                                new SeaTunnelDataType[] {
                                    BasicType.INT_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    BasicType.STRING_TYPE,
                                    LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                    BasicType.INT_TYPE,
                                    BasicType.INT_TYPE,
                                    BasicType.BOOLEAN_TYPE
                                }));

        TestCollector testCollector;
        try (CsvReadStrategy csvReadStrategy = new CsvReadStrategy()) {
            LocalConf localConf = new LocalConf(FS_DEFAULT_NAME_DEFAULT);
            csvReadStrategy.init(localConf);
            csvReadStrategy.getFileNamesByPath(realPath);
            csvReadStrategy.setPluginConfig(ConfigFactory.parseMap(getCsvBomOptions()));
            csvReadStrategy.setCatalogTable(catalogTable);
            testCollector = new TestCollector();
            for (FileSourceSplit split : splits) {
                csvReadStrategy.read(split, testCollector);
            }
        }
        List<SeaTunnelRow> rows = testCollector.getRows();
        Assertions.assertEquals(100, rows.size());

        for (int rowIdx = 0; rowIdx < rows.size(); rowIdx++) {
            SeaTunnelRow currentRow = rows.get(rowIdx);
            int columnCount = currentRow.getFields().length;
            for (int colIdx = 0; colIdx < columnCount; colIdx++) {
                Object fieldValue = currentRow.getField(colIdx);
                Assertions.assertNotNull(
                        fieldValue,
                        String.format(
                                "Field value at row %d, column %d is null",
                                rowIdx + 1, colIdx + 1));
            }
        }
    }

    /** The header end is not found in these files, so each must be read as one whole file. */
    @Test
    public void testReadWholeFileWhenHeaderEndIsNotFound(@TempDir Path tempDir) throws Exception {
        String rows = "name,id\ntom,1\njerry,2\n";
        assertCsvReadAsWholeFile(tempDir, rows, "UTF-16", 1L, "1:tom", "2:jerry");
        assertCsvReadAsWholeFile(
                tempDir, rows.replace('\n', '\r'), "UTF-8", 1L, "1:tom", "2:jerry");
        assertCsvReadAsWholeFile(tempDir, "name,id", "UTF-8", 1L);
        // The second header line is the last line and has no delimiter
        assertCsvReadAsWholeFile(tempDir, "preamble\nname,id", "UTF-8", 2L);
    }

    /** The readers end the header line before the first row delimiter in these files. */
    @Test
    public void testReadWholeFileWhenHeaderHasAnotherLineEnd(@TempDir Path tempDir)
            throws Exception {
        for (String encoding : new String[] {"UTF-8", "UTF-16LE"}) {
            assertCsvReadAsWholeFile(
                    tempDir, "name,id\rtom,1\rjerry,2\r\n", encoding, 1L, "1:tom", "2:jerry");
            assertCsvReadAsWholeFile(
                    tempDir, "name,id\rtom,1\njerry,2\n", encoding, 1L, "1:tom", "2:jerry");
            assertCsvReadAsWholeFile(
                    tempDir,
                    "preamble\nname,id\rtom,1\njerry,2\n",
                    encoding,
                    2L,
                    "1:tom",
                    "2:jerry");
        }

        String file =
                Files.write(
                                tempDir.resolve("data.csv"),
                                "name,id\ntom,1\njerry,2\r\n".getBytes("UTF-8"))
                        .toString();
        List<FileSourceSplit> splits = split(file, "\r\n", "UTF-8", 1L);
        Assertions.assertEquals(1, splits.size());
        Assertions.assertEquals(-1L, splits.get(0).getLength());
        Assertions.assertEquals(
                Arrays.asList("1:tom", "2:jerry"), readCsv(file, splits.get(0), "UTF-8", 1L, true));
    }

    @Test
    public void testSplitFileWithWindowsLineEnds(@TempDir Path tempDir) throws Exception {
        for (String encoding : new String[] {"UTF-8", "UTF-16LE"}) {
            String file =
                    Files.write(
                                    tempDir.resolve("data.csv"),
                                    "id,name\r\n1,tom\r\n2,jerry\r\n".getBytes(encoding))
                            .toString();
            for (String rowDelimiter : new String[] {"\n", "\r\n"}) {
                List<FileSourceSplit> splits = split(file, rowDelimiter, encoding, 1L);
                Assertions.assertEquals(2, splits.size());
                List<String> rows = new ArrayList<>();
                for (FileSourceSplit split : splits) {
                    rows.addAll(readCsv(file, split, encoding, 1L, true));
                }
                Assertions.assertEquals(Arrays.asList("1:tom", "2:jerry"), rows);
            }
        }
    }

    @Test
    public void testHeaderOnlyFileWithDelimiterHasNoSplits(@TempDir Path tempDir) throws Exception {
        String file =
                Files.write(tempDir.resolve("data.csv"), "name,id\n".getBytes("UTF-8")).toString();
        Assertions.assertEquals(Collections.emptyList(), splitCsv(file, "UTF-8", 1L));
    }

    @Test
    public void testReadLittleEndianUtf16WithHeader(@TempDir Path tempDir) throws Exception {
        // The byte order mark, not the configured encoding, tells the byte order
        assertCsvReadAsWholeFile(
                tempDir, "\uFEFFname,id\nx,1\ny,2\n", "UTF-16LE", "UTF-16", 1L, "1:x", "2:y");
    }

    @Test
    public void testReadUtf16WhenValueEndsWithByteOrderMark(@TempDir Path tempDir)
            throws Exception {
        // U+FEFF and the line feed are the same bytes as the encoded row delimiter
        assertCsvReadAsWholeFile(
                tempDir, "id,name\n1,a\n2,b\n3,c\uFEFF\n", "UTF-16", 1L, "1:a", "2:b", "3:c\uFEFF");
    }

    /** The end of one character and the start of the next can be the bytes of a line feed. */
    @Test
    public void testDelimiterDoesNotMatchAcrossCharacters(@TempDir Path tempDir) throws Exception {
        String[] encodings = {"UTF-16LE", "UTF-16BE"};
        String[] values = {"\u0A05\u3000", "\u3000\u0A05"};
        for (int i = 0; i < encodings.length; i++) {
            String content = "id,name,v\n1,v\n2,v\n3,v\n".replace("v", "v" + values[i]);
            String file =
                    Files.write(tempDir.resolve("data.csv"), content.getBytes(encodings[i]))
                            .toString();
            List<FileSourceSplit> splits = splitCsv(file, encodings[i], 1L);
            Assertions.assertEquals(3, splits.size());
            List<String> rows = new ArrayList<>();
            for (FileSourceSplit split : splits) {
                rows.addAll(readCsv(file, split, encodings[i], 1L, true));
            }
            String value = "v" + values[i];
            Assertions.assertEquals(Arrays.asList("1:" + value, "2:" + value, "3:" + value), rows);
        }
    }

    @Test
    public void testReadTextWithCustomDelimiterWhenHeaderEndIsNotFound(@TempDir Path tempDir)
            throws Exception {
        // The encoded delimiter starts with a byte order mark, so only the reader can find it
        assertTextReadAsWholeFile(
                tempDir, "id,name||1,tom||2,jerry||", "UTF-16", "1:tom", "2:jerry");
        // The delimiter is not in the file, so the whole file is the header
        assertTextReadAsWholeFile(tempDir, "id,name\n1,tom\n2,jerry\n", "UTF-8");
    }

    /** The end of the header is a delimiter that starts inside a longer run of its first char. */
    @Test
    public void testSplitTextWhenDelimiterFollowsItsOwnPrefix(@TempDir Path tempDir)
            throws Exception {
        for (String encoding : new String[] {"UTF-8", "UTF-16LE", "UTF-16BE"}) {
            Path path = tempDir.resolve("data.txt");
            String file = Files.write(path, "id,name|||||#1,a||#".getBytes(encoding)).toString();
            Assertions.assertEquals(
                    Collections.singletonList("1:a"), readTextSplits(file, "||#", encoding, 1));

            Files.write(path, "id,name|||#1,a|||#2,b||#3,c||||#".getBytes(encoding));
            Assertions.assertEquals(
                    Arrays.asList("1:a|", "2:b", "3:c||"),
                    readTextSplits(file, "||#", encoding, 3));
        }
    }

    /** The end of a delimiter and the first char of the next row can look like a delimiter. */
    @Test
    public void testSplitTextWhenRowStartsLikeTheDelimiter(@TempDir Path tempDir) throws Exception {
        for (String encoding : new String[] {"UTF-8", "UTF-16LE", "UTF-16BE"}) {
            for (long splitSize = 1; splitSize <= 40; splitSize++) {
                Path path = tempDir.resolve("data.txt");
                String content = "id,name---1,a--2,b--";
                String file = Files.write(path, content.getBytes(encoding)).toString();
                Assertions.assertEquals(
                        Arrays.asList("-1:a", "2:b"),
                        readTextSplits(
                                file, encoding, split(file, "--", encoding, 1L, splitSize), "--"));

                Files.write(path, "id,name--1,a---2,b---3,c--".getBytes(encoding));
                Assertions.assertEquals(
                        Arrays.asList("1:a", "-2:b", "-3:c"),
                        readTextSplits(
                                file, encoding, split(file, "--", encoding, 1L, splitSize), "--"));
            }
        }
    }

    private static List<String> readTextSplits(
            String file, String rowDelimiter, String encoding, int expectedSplits)
            throws Exception {
        List<FileSourceSplit> splits = split(file, rowDelimiter, encoding, 1L);
        Assertions.assertEquals(expectedSplits, splits.size());
        return readTextSplits(file, encoding, splits, rowDelimiter);
    }

    /** Reads all splits and checks that they give the same rows as with splitting off. */
    private static List<String> readTextSplits(
            String file, String encoding, List<FileSourceSplit> splits, String rowDelimiter)
            throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), true);
        options.put(FileBaseSourceOptions.ENCODING.key(), encoding);
        options.put(FileBaseSourceOptions.FIELD_DELIMITER.key(), ",");
        options.put(FileBaseSourceOptions.ROW_DELIMITER.key(), rowDelimiter);
        options.put(FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER.key(), 1L);
        List<String> rows = new ArrayList<>();
        for (FileSourceSplit split : splits) {
            rows.addAll(read(new TextReadStrategy(), file, split, options));
        }
        options.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), false);
        Assertions.assertEquals(
                read(
                        new TextReadStrategy(),
                        file,
                        new FileSourceSplit("test.table", file),
                        options),
                rows);
        return rows;
    }

    private static void assertTextReadAsWholeFile(
            Path tempDir, String content, String encoding, String... expected) throws Exception {
        String file =
                Files.write(tempDir.resolve("data.txt"), content.getBytes(encoding)).toString();
        List<FileSourceSplit> splits = split(file, "||", encoding, 1L);
        Assertions.assertEquals(1, splits.size());
        Assertions.assertEquals(-1L, splits.get(0).getLength());

        Map<String, Object> options = new HashMap<>();
        options.put(FileBaseSourceOptions.ENCODING.key(), encoding);
        options.put(FileBaseSourceOptions.FIELD_DELIMITER.key(), ",");
        options.put(FileBaseSourceOptions.ROW_DELIMITER.key(), "||");
        options.put(FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER.key(), 1L);
        Assertions.assertEquals(
                Arrays.asList(expected),
                read(new TextReadStrategy(), file, splits.get(0), options));
    }

    private static void assertCsvReadAsWholeFile(
            Path tempDir, String content, String encoding, long headerLines, String... expected)
            throws Exception {
        assertCsvReadAsWholeFile(tempDir, content, encoding, encoding, headerLines, expected);
    }

    private static void assertCsvReadAsWholeFile(
            Path tempDir,
            String content,
            String fileEncoding,
            String configuredEncoding,
            long headerLines,
            String... expected)
            throws Exception {
        String file =
                Files.write(tempDir.resolve("data.csv"), content.getBytes(fileEncoding)).toString();
        List<FileSourceSplit> splits = splitCsv(file, configuredEncoding, headerLines);
        Assertions.assertEquals(1, splits.size());
        // A split without a byte range is the whole file
        FileSourceSplit split = splits.get(0);
        Assertions.assertEquals(0L, split.getStart());
        Assertions.assertEquals(-1L, split.getLength());

        List<String> rowsWithSplitOff =
                readCsv(file, split, configuredEncoding, headerLines, false);
        Assertions.assertEquals(Arrays.asList(expected), rowsWithSplitOff);
        Assertions.assertEquals(
                rowsWithSplitOff, readCsv(file, split, configuredEncoding, headerLines, true));
    }

    private static List<FileSourceSplit> splitCsv(String file, String encoding, long headerLines)
            throws Exception {
        return split(file, "\n", encoding, headerLines);
    }

    private static List<FileSourceSplit> split(
            String file, String rowDelimiter, String encoding, long headerLines) throws Exception {
        return split(file, rowDelimiter, encoding, headerLines, 5L);
    }

    private static List<FileSourceSplit> split(
            String file, String rowDelimiter, String encoding, long headerLines, long splitSize)
            throws Exception {
        try (AccordingToSplitSizeSplitStrategy strategy =
                new AccordingToSplitSizeSplitStrategy(
                        new LocalFileHadoopConf(),
                        rowDelimiter,
                        headerLines,
                        encoding,
                        splitSize)) {
            return strategy.split("test.table", file);
        }
    }

    private static List<String> readCsv(
            String file,
            FileSourceSplit split,
            String encoding,
            long headerLines,
            boolean enableFileSplit)
            throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), true);
        options.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), enableFileSplit);
        options.put(FileBaseSourceOptions.ENCODING.key(), encoding);
        options.put(FileBaseSourceOptions.SKIP_HEADER_ROW_NUMBER.key(), headerLines - 1);
        return read(new CsvReadStrategy(), file, split, options);
    }

    private static List<String> read(
            ReadStrategy strategy, String file, FileSourceSplit split, Map<String, Object> options)
            throws Exception {
        TestCollector collector = new TestCollector();
        try (ReadStrategy reader = strategy) {
            reader.init(new LocalConf(FS_DEFAULT_NAME_DEFAULT));
            reader.getFileNamesByPath(file);
            reader.setPluginConfig(ConfigFactory.parseMap(options));
            reader.setCatalogTable(
                    CatalogTableUtil.getCatalogTable(
                            "test",
                            new SeaTunnelRowType(
                                    new String[] {"id", "name"},
                                    new SeaTunnelDataType[] {
                                        BasicType.INT_TYPE, BasicType.STRING_TYPE
                                    })));
            reader.read(split, collector);
        }
        return collector.getRows().stream()
                .map(row -> row.getField(0) + ":" + row.getField(1))
                .collect(Collectors.toList());
    }

    private Map<String, Object> getCsvBomOptions() {
        Map<String, Object> map = new HashMap<>();
        map.put(FileBaseSourceOptions.CSV_USE_HEADER_LINE.key(), true);
        map.put(FileBaseSourceOptions.ENABLE_FILE_SPLIT.key(), true);
        map.put(FileBaseSourceOptions.FILE_SPLIT_SIZE.key(), 1024 * 5L);
        return map;
    }

    @Getter
    public static class TestCollector implements Collector<SeaTunnelRow> {

        private final List<SeaTunnelRow> rows = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return null;
        }
    }

    public static class LocalConf extends HadoopConf {
        private static final String HDFS_IMPL = "org.apache.hadoop.fs.LocalFileSystem";
        private static final String SCHEMA = "file";

        public LocalConf(String hdfsNameKey) {
            super(hdfsNameKey);
        }

        @Override
        public String getFsHdfsImpl() {
            return HDFS_IMPL;
        }

        @Override
        public String getSchema() {
            return SCHEMA;
        }
    }
}
