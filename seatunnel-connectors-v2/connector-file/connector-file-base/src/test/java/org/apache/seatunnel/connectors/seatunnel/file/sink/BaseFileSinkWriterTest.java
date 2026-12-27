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

package org.apache.seatunnel.connectors.seatunnel.file.sink;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileSinkAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.file.sink.config.FileSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.file.sink.state.FileSinkState;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.TextWriteStrategy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.writer.WriteStrategy;

import org.apache.hadoop.fs.CommonConfigurationKeysPublic;
import org.apache.hadoop.fs.Path;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

class BaseFileSinkWriterTest {

    private static final String JOB_ID = "job-1";
    private static final String UUID_PREFIX = "uuid-1";
    private static final String TRANSACTION_ID = "T_job-1_uuid-1_0_7";
    private static final String TRANSACTION_DIR = "/tmp/seatunnel/" + TRANSACTION_ID;

    @Test
    void shouldNotReplayCommittedTransactionWhenRestoringWriterState() throws Exception {
        WriteStrategy<?> writeStrategy = Mockito.mock(WriteStrategy.class);
        HadoopFileSystemProxy fileSystemProxy = Mockito.mock(HadoopFileSystemProxy.class);
        FileSinkConfig fileSinkConfig = Mockito.mock(FileSinkConfig.class);
        SinkWriter.Context context = Mockito.mock(SinkWriter.Context.class);
        FileSinkState state =
                new FileSinkState(
                        TRANSACTION_ID,
                        UUID_PREFIX,
                        7L,
                        new LinkedHashMap<>(),
                        new LinkedHashMap<>(),
                        TRANSACTION_DIR);

        Mockito.when(context.getIndexOfSubtask()).thenReturn(0);
        Mockito.when(writeStrategy.getHadoopFileSystemProxy()).thenReturn(fileSystemProxy);
        Mockito.when(writeStrategy.getFileSinkConfig()).thenReturn(fileSinkConfig);
        Mockito.when(fileSinkConfig.getTmpPath()).thenReturn("/tmp/seatunnel");
        Mockito.when(fileSystemProxy.getAllSubFiles(Mockito.anyString()))
                .thenReturn(Collections.singletonList(new Path(TRANSACTION_ID)));

        try (MockedConstruction<FileSinkAggregatedCommitter> ignored =
                Mockito.mockConstruction(FileSinkAggregatedCommitter.class)) {
            new BaseFileSinkWriter(
                    writeStrategy,
                    new HadoopConf("hdfs://dummy"),
                    context,
                    JOB_ID,
                    Collections.singletonList(state));

            Assertions.assertTrue(
                    ignored.constructed().isEmpty(),
                    "writer recovery must leave checkpoint commit replay to the aggregated committer");
        }

        Mockito.verify(writeStrategy).beginTransaction(8L);
        Mockito.verify(writeStrategy, Mockito.never()).abortPrepare(TRANSACTION_ID);
    }

    @Test
    void shouldDiscardUnpreparedTransactionAndPreserveCheckpointedTransactionOnWriterClose(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path tmpRoot = tempDir.resolve("staging");
        java.nio.file.Path outputRoot = tempDir.resolve("output");
        Files.createDirectories(tmpRoot);
        Files.createDirectories(outputRoot);

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE});
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("tmp_path", tmpRoot.toString());
        configMap.put("path", outputRoot.toString());
        configMap.put("file_format_type", FileFormat.TEXT.name());
        configMap.put("file_name_expression", "mix_${transactionId}_${uuid}");
        configMap.put("is_enable_transaction", true);
        FileSinkConfig sinkConfig =
                new FileSinkConfig(
                        ReadonlyConfig.fromConfig(ConfigFactory.parseMap(configMap)), rowType);

        TextWriteStrategy writeStrategy = new TextWriteStrategy(sinkConfig);
        writeStrategy.setCatalogTable(CatalogTableUtil.getCatalogTable("test", rowType));
        SinkWriter.Context context = Mockito.mock(SinkWriter.Context.class);
        Mockito.when(context.getIndexOfSubtask()).thenReturn(0);
        Mockito.when(context.getNumberOfParallelSubtasks()).thenReturn(1);

        BaseFileSinkWriter writer =
                new BaseFileSinkWriter(writeStrategy, new LocalHadoopConf(), context, JOB_ID);
        writer.write(new SeaTunnelRow(new Object[] {1L}));
        Optional<FileCommitInfo> checkpoint1Commit = writer.prepareCommit();
        Assertions.assertTrue(checkpoint1Commit.isPresent());
        String checkpoint1Dir = checkpoint1Commit.get().getTransactionDir();
        writer.snapshotState(1L);

        // Write uncommitted data to transaction 2, then close without prepareCommit (cancel path).
        writer.write(new SeaTunnelRow(new Object[] {2L}));
        writer.close();

        Assertions.assertTrue(
                Files.exists(java.nio.file.Paths.get(checkpoint1Dir)),
                "checkpointed transaction 1 must remain intact on writer close");
        List<java.nio.file.Path> remaining = listRegularFiles(tmpRoot);
        Assertions.assertFalse(remaining.isEmpty());
        for (java.nio.file.Path file : remaining) {
            Assertions.assertTrue(
                    file.toString().startsWith(checkpoint1Dir),
                    "only checkpointed transaction 1 files may remain, found: " + file);
        }
    }

    private static List<java.nio.file.Path> listRegularFiles(java.nio.file.Path root)
            throws IOException {
        if (!Files.exists(root)) {
            return Collections.emptyList();
        }
        try (Stream<java.nio.file.Path> stream = Files.walk(root)) {
            return stream.filter(Files::isRegularFile).collect(Collectors.toList());
        }
    }

    private static class LocalHadoopConf extends HadoopConf {
        private LocalHadoopConf() {
            super(CommonConfigurationKeysPublic.FS_DEFAULT_NAME_DEFAULT);
        }

        @Override
        public String getFsHdfsImpl() {
            return "org.apache.hadoop.fs.LocalFileSystem";
        }

        @Override
        public String getSchema() {
            return "file";
        }
    }
}
