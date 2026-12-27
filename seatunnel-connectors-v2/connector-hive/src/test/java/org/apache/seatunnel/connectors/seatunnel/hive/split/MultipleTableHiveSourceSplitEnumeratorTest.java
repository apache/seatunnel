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

package org.apache.seatunnel.connectors.seatunnel.hive.split;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.google.common.collect.Maps;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.ParquetReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.reader.ReadStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.source.split.FileSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.file.source.state.FileSourceState;
import org.apache.seatunnel.connectors.seatunnel.hive.source.config.HiveSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.hive.source.config.MultipleTableHiveSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.hive.source.reader.MultipleTableHiveSourceReader;
import org.apache.seatunnel.connectors.seatunnel.hive.source.split.MultipleTableHiveSourceSplitEnumerator;

import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.DelegatingPositionOutputStream;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

@Slf4j
public class MultipleTableHiveSourceSplitEnumeratorTest {
    @TempDir java.nio.file.Path temporary;

    @ParameterizedTest
    @CsvSource({"false, 20000", "true, 20000", "true, 50"})
    void singleParquetFileReadExactlyOnce(boolean enabled, int rowCount) throws Exception {
        Path file = createParquetFile(rowCount);
        HadoopConf hadoop = localConf();
        ParquetReadStrategy strategy = new ParquetReadStrategy();
        Map<String, Object> options = new HashMap<>();
        options.put("enable_file_split", enabled);
        options.put("file_split_size", 32768L);
        options.put("file_format_type", "parquet");
        options.put("parse_partition_from_path", false);
        try {
            strategy.setPluginConfig(ConfigFactory.parseMap(options));
            strategy.init(hadoop);
            CatalogTable catalog =
                    CatalogTableUtil.getCatalogTable(
                            "ranges", strategy.getSeaTunnelRowTypeInfo(file.toString()));
            strategy.setCatalogTable(catalog);
            HiveSourceConfig table = Mockito.mock(HiveSourceConfig.class);
            Mockito.when(table.getCatalogTable()).thenReturn(catalog);
            Mockito.when(table.getFilePaths())
                    .thenReturn(Collections.singletonList(file.toString()));
            Mockito.when(table.getFileFormat()).thenReturn(FileFormat.PARQUET);
            Mockito.when(table.getFileSplitConfig()).thenReturn(ReadonlyConfig.fromMap(options));
            Mockito.when(table.getHadoopConf()).thenReturn(hadoop);
            Mockito.when(table.getReadStrategy()).thenReturn(strategy);
            MultipleTableHiveSourceConfig config =
                    Mockito.mock(MultipleTableHiveSourceConfig.class);
            Mockito.when(config.getHiveSourceConfigs())
                    .thenReturn(Collections.singletonList(table));
            SourceSplitEnumerator.Context<FileSourceSplit> context =
                    Mockito.mock(SourceSplitEnumerator.Context.class);
            Mockito.when(context.currentParallelism()).thenReturn(4);
            MultipleTableHiveSourceSplitEnumerator enumerator =
                    new MultipleTableHiveSourceSplitEnumerator(context, config);
            enumerator.open();
            int splitCount = enumerator.currentUnassignedSplitSize();
            if (enabled && rowCount > 50) {
                Assertions.assertTrue(
                        splitCount >= 4, "Multiple row groups must produce parallel work");
            } else {
                Assertions.assertEquals(1, splitCount);
            }
            FileSourceState beforeAssignment = enumerator.snapshotState(1);
            enumerator.run();
            Assertions.assertTrue(
                    beforeAssignment.getAssignedSplit().isEmpty(), "Snapshot must not mutate");
            ArgumentCaptor<List> batches = ArgumentCaptor.forClass(List.class);
            Mockito.verify(context, Mockito.times(4))
                    .assignSplit(Mockito.anyInt(), batches.capture());
            Collector<SeaTunnelRow> output = Mockito.mock(Collector.class);
            Mockito.when(output.getCheckpointLock()).thenReturn(new Object());
            Set<Long> ids = new HashSet<>();
            Mockito.doAnswer(
                            call -> {
                                SeaTunnelRow row = call.getArgument(0);
                                long id = ((Number) row.getField(0)).longValue();
                                Assertions.assertEquals("value-" + id, row.getField(1));
                                Assertions.assertTrue(ids.add(id), "Duplicate id: " + id);
                                return null;
                            })
                    .when(output)
                    .collect(Mockito.any(SeaTunnelRow.class));
            int activeReaders = 0;
            for (List<FileSourceSplit> splits : batches.getAllValues()) {
                if (!splits.isEmpty()) activeReaders++;
                MultipleTableHiveSourceReader reader =
                        new MultipleTableHiveSourceReader(
                                Mockito.mock(SourceReader.Context.class), config);
                reader.addSplits(splits);
                Assertions.assertEquals(splits, reader.snapshotState(1));
                if (!splits.isEmpty()) reader.pollNext(output);
                // Resume a reader after consuming one split, retaining the remaining ranges.
                List<FileSourceSplit> pending = reader.snapshotState(2);
                MultipleTableHiveSourceReader resumed =
                        new MultipleTableHiveSourceReader(
                                Mockito.mock(SourceReader.Context.class), config);
                resumed.addSplits(pending);
                for (int i = 0; i < pending.size(); i++) resumed.pollNext(output);
                Assertions.assertTrue(resumed.snapshotState(3).isEmpty());
            }
            Assertions.assertEquals(enabled && rowCount > 50 ? 4 : 1, activeReaders);
            Assertions.assertEquals(rowCount, ids.size());
            for (long id = 0; id < rowCount; id++) Assertions.assertTrue(ids.contains(id));
            SourceSplitEnumerator.Context<FileSourceSplit> restoredContext =
                    Mockito.mock(SourceSplitEnumerator.Context.class);
            Mockito.when(restoredContext.currentParallelism()).thenReturn(4);
            MultipleTableHiveSourceSplitEnumerator restored =
                    new MultipleTableHiveSourceSplitEnumerator(
                            restoredContext, config, enumerator.snapshotState(2));
            restored.open();
            Assertions.assertEquals(0, restored.currentUnassignedSplitSize());
            restored.run();
            ArgumentCaptor<List> restoredBatches = ArgumentCaptor.forClass(List.class);
            Mockito.verify(restoredContext, Mockito.times(4))
                    .assignSplit(Mockito.anyInt(), restoredBatches.capture());
            restoredBatches.getAllValues().forEach(batch -> Assertions.assertTrue(batch.isEmpty()));
            List<FileSourceSplit> returned = batches.getAllValues().get(0);
            restored.addSplitsBack(returned, 0);
            Mockito.verify(restoredContext).assignSplit(0, returned);
        } finally {
            strategy.close();
        }
    }

    private HadoopConf localConf() {
        return new HadoopConf("file:///") {
            @Override
            public String getSchema() {
                return "file";
            }

            @Override
            public String getFsHdfsImpl() {
                return "org.apache.hadoop.fs.RawLocalFileSystem";
            }
        };
    }

    private Path createParquetFile(int count) throws IOException {
        java.nio.file.Path local = temporary.resolve("single.parquet");
        MessageType schema =
                MessageTypeParser.parseMessageType(
                        "message fixture { required int64 id; required binary name (UTF8); }");
        OutputFile output =
                new OutputFile() {
                    @Override
                    public boolean supportsBlockSize() {
                        return false;
                    }

                    @Override
                    public long defaultBlockSize() {
                        return 0;
                    }

                    @Override
                    public PositionOutputStream create(long hint) throws IOException {
                        return createOrOverwrite(hint);
                    }

                    @Override
                    public PositionOutputStream createOrOverwrite(long hint) throws IOException {
                        FileChannel channel =
                                FileChannel.open(
                                        local,
                                        StandardOpenOption.CREATE_NEW,
                                        StandardOpenOption.WRITE);
                        return new DelegatingPositionOutputStream(
                                Channels.newOutputStream(channel)) {
                            @Override
                            public long getPos() throws IOException {
                                return channel.position();
                            }
                        };
                    }
                };
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(output)
                        .withType(schema)
                        .withRowGroupSize(8192)
                        .withDictionaryEncoding(false)
                        .build()) {
            for (int i = 0; i < count; i++)
                writer.write(
                        new SimpleGroup(schema)
                                .append("id", (long) i)
                                .append("name", "value-" + i));
        }
        Path file = new Path(local.toUri());
        try (ParquetFileReader reader =
                ParquetFileReader.open(
                        HadoopInputFile.fromPath(file, localConf().toConfiguration()))) {
            if (count > 50) {
                Assertions.assertTrue(reader.getFooter().getBlocks().size() > 4);
            } else {
                Assertions.assertEquals(1, reader.getFooter().getBlocks().size());
            }
        }
        return file;
    }

    @Test
    void readerPreservesSplitRange() throws Exception {
        HiveSourceConfig table = Mockito.mock(HiveSourceConfig.class);
        CatalogTable catalog =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "test", "ranges"),
                        null,
                        Maps.newHashMap(),
                        Lists.newArrayList(),
                        null);
        Mockito.when(table.getCatalogTable()).thenReturn(catalog);
        ReadStrategy strategy = Mockito.mock(ReadStrategy.class);
        Mockito.when(table.getReadStrategy()).thenReturn(strategy);
        MultipleTableHiveSourceConfig config = Mockito.mock(MultipleTableHiveSourceConfig.class);
        Mockito.when(config.getHiveSourceConfigs()).thenReturn(Arrays.asList(table));
        MultipleTableHiveSourceReader reader =
                new MultipleTableHiveSourceReader(Mockito.mock(SourceReader.Context.class), config);
        FileSourceSplit range = new FileSourceSplit("test.ranges", "file.parquet", 100, 200);
        Collector<SeaTunnelRow> output = Mockito.mock(Collector.class);
        Mockito.when(output.getCheckpointLock()).thenReturn(new Object());
        reader.addSplits(Arrays.asList(range));
        reader.pollNext(output);
        Mockito.verify(strategy).read(range, output);
        Mockito.verify(strategy, Mockito.never())
                .read(Mockito.anyString(), Mockito.anyString(), Mockito.any());
    }

    @Test
    void assignSplitRoundTest() throws Exception {
        int parallelism = 4;
        int fileSize = 50;

        MultipleTableHiveSourceConfig mockConfig =
                Mockito.mock(MultipleTableHiveSourceConfig.class);

        Map<String, List<String>> filePathMap = new HashMap<>();
        List<String> filePaths = new ArrayList<>();
        IntStream.range(0, fileSize).forEach(i -> filePaths.add("filePath" + i));
        filePathMap.put("hive_table1", filePaths);

        HiveSourceConfig mockHiveSourceConfig = Mockito.mock(HiveSourceConfig.class);
        Mockito.when(mockHiveSourceConfig.getFilePaths()).thenReturn(filePaths);
        Mockito.when(mockHiveSourceConfig.getFileFormat()).thenReturn(FileFormat.ORC);

        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("catalog", "test", "hive_table1"),
                        null,
                        Maps.newHashMap(),
                        Lists.newArrayList(),
                        null);

        Mockito.when(mockHiveSourceConfig.getCatalogTable()).thenReturn(catalogTable);

        Mockito.when(mockConfig.getHiveSourceConfigs())
                .thenReturn(Arrays.asList(mockHiveSourceConfig));

        SourceSplitEnumerator.Context<FileSourceSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);

        Mockito.when(context.currentParallelism()).thenReturn(parallelism);
        MultipleTableHiveSourceSplitEnumerator enumerator =
                new MultipleTableHiveSourceSplitEnumerator(context, mockConfig);

        enumerator.open();
        Assertions.assertEquals(50, enumerator.currentUnassignedSplitSize());
        IntStream.range(0, parallelism).forEach(enumerator::registerReader);
        enumerator.run();

        ArgumentCaptor<Integer> subtaskId = ArgumentCaptor.forClass(Integer.class);
        ArgumentCaptor<List> split = ArgumentCaptor.forClass(List.class);

        Mockito.verify(context, Mockito.times(parallelism))
                .assignSplit(subtaskId.capture(), split.capture());

        List<Integer> subTaskAllValues = subtaskId.getAllValues();
        List<List> splitAllValues = split.getAllValues();

        for (int i = 0; i < parallelism; i++) {
            Assertions.assertEquals(i, subTaskAllValues.get(i));
            Assertions.assertEquals(
                    allocateFiles(i, parallelism, fileSize), splitAllValues.get(i).size());
        }

        // check no duplicate file assigned
        Assertions.assertEquals(0, enumerator.currentUnassignedSplitSize());
    }

    /**
     * calculate the number of files assigned each time
     *
     * @param id id
     * @param parallelism parallelism
     * @param fileSize file size
     * @return
     */
    public int allocateFiles(int id, int parallelism, int fileSize) {
        int filesPerIteration = fileSize / parallelism;
        int remainder = fileSize % parallelism;

        if (id < remainder) {
            return filesPerIteration + 1;
        } else {
            return filesPerIteration;
        }
    }
}
