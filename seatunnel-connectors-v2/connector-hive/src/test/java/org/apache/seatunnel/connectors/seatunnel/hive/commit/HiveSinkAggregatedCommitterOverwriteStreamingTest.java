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

package org.apache.seatunnel.connectors.seatunnel.hive.commit;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.hadoop.HadoopFileSystemProxy;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.hive.config.HiveSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.hive.utils.HiveMetaStoreCatalog;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

class HiveSinkAggregatedCommitterOverwriteStreamingTest {

    private static class TestableCommitter extends HiveSinkAggregatedCommitter
            implements AutoCloseable {
        TestableCommitter(
                ReadonlyConfig cfg, String dbName, String tableName, HadoopConf hadoopConf) {
            super(cfg, dbName, tableName, hadoopConf);
        }

        void setFileSystemProxy(HadoopFileSystemProxy proxy) {
            this.hadoopFileSystemProxy = proxy;
        }
    }

    @Test
    void shouldDeletePartitionDirectoryOnlyOnceAcrossStreamingCheckpoints() throws Exception {
        // Given
        ReadonlyConfig readonlyConfig = minimalHiveReadonlyConfig(true);
        TestableCommitter committer =
                new TestableCommitter(readonlyConfig, "db", "tbl", new HadoopConf("hdfs://dummy"));

        HiveMetaStoreCatalog hiveMetaStore = Mockito.mock(HiveMetaStoreCatalog.class);
        Mockito.doNothing()
                .when(hiveMetaStore)
                .addPartitions(Mockito.anyString(), Mockito.anyString(), Mockito.anyList());
        setHiveMetaStore(committer, hiveMetaStore);

        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        committer.setFileSystemProxy(fs);

        String partitionDir = "/warehouse/db/tbl/pt=2025-12-16";

        // checkpoint 1: empty transaction (matches production log pattern)
        FileAggregatedCommitInfo cp1Empty =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_1", Collections.emptyMap(), Collections.emptyMap());

        // checkpoint 2: has one file -> should trigger overwrite deletion once
        FileAggregatedCommitInfo cp2 =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_2",
                        Collections.singletonMap(
                                "/tmp/seatunnel/T_job_0_2/pt=2025-12-16/f1.parquet",
                                partitionDir + "/f1.parquet"),
                        Collections.singletonMap(
                                "pt=2025-12-16", Collections.singletonList("2025-12-16")));

        // checkpoint 3: has one more file -> MUST NOT delete partitionDir again
        FileAggregatedCommitInfo cp3 =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_3",
                        Collections.singletonMap(
                                "/tmp/seatunnel/T_job_0_3/pt=2025-12-16/f2.parquet",
                                partitionDir + "/f2.parquet"),
                        Collections.singletonMap(
                                "pt=2025-12-16", Collections.singletonList("2025-12-16")));

        // When
        committer.commit(Collections.singletonList(cp1Empty));
        committer.commit(Collections.singletonList(cp2));
        committer.commit(Collections.singletonList(cp3));

        // Then
        // deleteFile is also used to delete transaction dirs in super.commit(). We only assert
        // deletion of the *target* partition directory happens once.
        Mockito.verify(fs, Mockito.times(1)).deleteFile(partitionDir);
    }

    @Test
    void shouldDeleteEachNewPartitionDirectoryOnlyOnceAcrossStreamingCheckpoints()
            throws Exception {
        // Given
        ReadonlyConfig readonlyConfig = minimalHiveReadonlyConfig(true);
        TestableCommitter committer =
                new TestableCommitter(readonlyConfig, "db", "tbl", new HadoopConf("hdfs://dummy"));

        HiveMetaStoreCatalog hiveMetaStore = Mockito.mock(HiveMetaStoreCatalog.class);
        Mockito.doNothing()
                .when(hiveMetaStore)
                .addPartitions(Mockito.anyString(), Mockito.anyString(), Mockito.anyList());
        setHiveMetaStore(committer, hiveMetaStore);

        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        committer.setFileSystemProxy(fs);

        String partitionDir1 = "/warehouse/db/tbl/pt=2025-12-16";
        String partitionDir2 = "/warehouse/db/tbl/pt=2025-12-17";

        // checkpoint 1: empty transaction
        FileAggregatedCommitInfo cp1Empty =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_1", Collections.emptyMap(), Collections.emptyMap());

        // checkpoint 2: first partition
        FileAggregatedCommitInfo cp2 =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_2",
                        Collections.singletonMap(
                                "/tmp/seatunnel/T_job_0_2/pt=2025-12-16/f1.parquet",
                                partitionDir1 + "/f1.parquet"),
                        Collections.singletonMap(
                                "pt=2025-12-16", Collections.singletonList("2025-12-16")));

        // checkpoint 3: new partition appears
        FileAggregatedCommitInfo cp3 =
                aggregatedCommitInfo(
                        "/tmp/seatunnel/T_job_0_3",
                        Collections.singletonMap(
                                "/tmp/seatunnel/T_job_0_3/pt=2025-12-17/f2.parquet",
                                partitionDir2 + "/f2.parquet"),
                        Collections.singletonMap(
                                "pt=2025-12-17", Collections.singletonList("2025-12-17")));

        // When
        committer.commit(Collections.singletonList(cp1Empty));
        committer.commit(Collections.singletonList(cp2));
        committer.commit(Collections.singletonList(cp3));

        // Then
        Mockito.verify(fs, Mockito.times(1)).deleteFile(partitionDir1);
        Mockito.verify(fs, Mockito.times(1)).deleteFile(partitionDir2);
    }

    @Test
    void e2eLikeCommitShouldAccumulateFilesAcrossCheckpointsWhenOverwriteEnabled(
            @TempDir Path tempDir) throws Exception {
        // Given
        ReadonlyConfig readonlyConfig = minimalHiveReadonlyConfig(true);
        TestableCommitter committer =
                new TestableCommitter(readonlyConfig, "db", "tbl", new HadoopConf("hdfs://dummy"));

        HiveMetaStoreCatalog hiveMetaStore = Mockito.mock(HiveMetaStoreCatalog.class);
        Mockito.doNothing()
                .when(hiveMetaStore)
                .addPartitions(Mockito.anyString(), Mockito.anyString(), Mockito.anyList());
        setHiveMetaStore(committer, hiveMetaStore);

        // Build a mock FS proxy that actually moves/deletes on local FS.
        HadoopFileSystemProxy fs = Mockito.mock(HadoopFileSystemProxy.class);
        Mockito.doAnswer(
                        invocation -> {
                            String oldPath = invocation.getArgument(0);
                            String newPath = invocation.getArgument(1);
                            boolean removeWhenExists = invocation.getArgument(2);

                            Path oldP = Paths.get(oldPath);
                            Path newP = Paths.get(newPath);

                            if (!Files.exists(oldP)) {
                                return null;
                            }

                            if (removeWhenExists && Files.exists(newP)) {
                                Files.delete(newP);
                            }
                            if (newP.getParent() != null) {
                                Files.createDirectories(newP.getParent());
                            }
                            Files.move(oldP, newP, StandardCopyOption.REPLACE_EXISTING);
                            return null;
                        })
                .when(fs)
                .renameFile(Mockito.anyString(), Mockito.anyString(), Mockito.anyBoolean());

        Mockito.doAnswer(
                        invocation -> {
                            String pathStr = invocation.getArgument(0);
                            Path p = Paths.get(pathStr);
                            if (!Files.exists(p)) {
                                return null;
                            }
                            // delete recursively
                            try (Stream<Path> walk = Files.walk(p)) {
                                walk.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                                        .forEach(
                                                x -> {
                                                    try {
                                                        Files.deleteIfExists(x);
                                                    } catch (Exception e) {
                                                        throw new RuntimeException(e);
                                                    }
                                                });
                            }
                            return null;
                        })
                .when(fs)
                .deleteFile(Mockito.anyString());

        committer.setFileSystemProxy(fs);

        Path targetPartitionDir = tempDir.resolve("warehouse/db/tbl/pt=2025-12-16");
        String partitionDir = targetPartitionDir.toString();

        // checkpoint 1: empty transaction
        FileAggregatedCommitInfo cp1Empty =
                aggregatedCommitInfo(
                        tempDir.resolve("txn/T_job_0_1").toString(),
                        Collections.emptyMap(),
                        Collections.emptyMap());

        // checkpoint 2: create a temp file to be moved
        Path txn2 = tempDir.resolve("txn/T_job_0_2");
        Path tmpFile1 = txn2.resolve("pt=2025-12-16/f1.parquet");
        Files.createDirectories(tmpFile1.getParent());
        Files.write(tmpFile1, "file1".getBytes(StandardCharsets.UTF_8));

        FileAggregatedCommitInfo cp2 =
                aggregatedCommitInfo(
                        txn2.toString(),
                        Collections.singletonMap(
                                tmpFile1.toString(),
                                targetPartitionDir.resolve("f1.parquet").toString()),
                        Collections.singletonMap(
                                "pt=2025-12-16", Collections.singletonList("2025-12-16")));

        // checkpoint 3: another temp file
        Path txn3 = tempDir.resolve("txn/T_job_0_3");
        Path tmpFile2 = txn3.resolve("pt=2025-12-16/f2.parquet");
        Files.createDirectories(tmpFile2.getParent());
        Files.write(tmpFile2, "file2".getBytes(StandardCharsets.UTF_8));

        FileAggregatedCommitInfo cp3 =
                aggregatedCommitInfo(
                        txn3.toString(),
                        Collections.singletonMap(
                                tmpFile2.toString(),
                                targetPartitionDir.resolve("f2.parquet").toString()),
                        Collections.singletonMap(
                                "pt=2025-12-16", Collections.singletonList("2025-12-16")));

        // When
        committer.commit(Collections.singletonList(cp1Empty));
        committer.commit(Collections.singletonList(cp2));
        committer.commit(Collections.singletonList(cp3));

        // Then
        Assertions.assertTrue(Files.isDirectory(targetPartitionDir));
        Assertions.assertTrue(Files.exists(targetPartitionDir.resolve("f1.parquet")));
        Assertions.assertTrue(Files.exists(targetPartitionDir.resolve("f2.parquet")));

        long fileCount;
        try (Stream<Path> stream = Files.list(targetPartitionDir)) {
            fileCount = stream.count();
        }
        Assertions.assertEquals(2, fileCount);

        // sanity: partition deletion should only happen once
        Mockito.verify(fs, Mockito.times(1)).deleteFile(partitionDir);
    }

    private static FileAggregatedCommitInfo aggregatedCommitInfo(
            String transactionDir,
            Map<String, String> fileMoves,
            Map<String, List<String>> partitions) {
        LinkedHashMap<String, LinkedHashMap<String, String>> transactionMap = new LinkedHashMap<>();
        LinkedHashMap<String, String> moveMap = new LinkedHashMap<>();
        moveMap.putAll(fileMoves);
        transactionMap.put(transactionDir, moveMap);

        LinkedHashMap<String, List<String>> partitionMap = new LinkedHashMap<>();
        partitionMap.putAll(partitions);

        return new FileAggregatedCommitInfo(transactionMap, partitionMap);
    }

    private static ReadonlyConfig minimalHiveReadonlyConfig(boolean overwrite) {
        LinkedHashMap<String, Object> map = new LinkedHashMap<>();
        // Required by HiveMetaStoreCatalog ctor
        map.put(HiveSinkOptions.METASTORE_URI.key(), "thrift://dummy:9083");
        map.put(HiveSinkOptions.HADOOP_CONF_PATH.key(), "/tmp");
        map.put(HiveSinkOptions.HIVE_SITE_PATH.key(), "/tmp/hive-site.xml");

        // Used by HiveSinkAggregatedCommitter
        map.put(HiveSinkOptions.OVERWRITE.key(), overwrite);
        // other options are defaulted

        return ReadonlyConfig.fromMap(map);
    }

    private static void setHiveMetaStore(
            HiveSinkAggregatedCommitter committer, HiveMetaStoreCatalog hiveMetaStore)
            throws Exception {
        Field f = HiveSinkAggregatedCommitter.class.getDeclaredField("hiveMetaStore");
        f.setAccessible(true);
        f.set(committer, hiveMetaStore);
    }

    @Test
    void shouldPreservePartiallyPublishedCheckpointOnRestore(@TempDir Path tempDir)
            throws Exception {
        for (boolean partitioned : new boolean[] {false, true}) {
            Path root = tempDir.resolve(Boolean.toString(partitioned));
            Path target = root.resolve(partitioned ? "warehouse/pt=1" : "warehouse");
            Files.createDirectories(target);
            Files.write(target.resolve("old"), "OLD".getBytes(StandardCharsets.UTF_8));
            FileAggregatedCommitInfo a = stagedInfo(root, target, 0, "A", partitioned);
            FileAggregatedCommitInfo b = stagedInfo(root, target, 1, "B", partitioned);
            try (TestableCommitter committer = localCommitter(localFileSystem())) {
                Assertions.assertTrue(committer.commit(Collections.singletonList(a)).isEmpty());
            }
            Assertions.assertFalse(Files.exists(target.resolve("old")));
            Assertions.assertEquals("A", Files.readString(target.resolve("A")));
            Assertions.assertTrue(Files.exists(root.resolve("staging/T_job_1_1/B")));

            // The unpublished transaction comes first so recovery must inspect the whole batch.
            try (TestableCommitter committer = localCommitter(localFileSystem())) {
                Assertions.assertTrue(committer.restoreCommit(Arrays.asList(b, a)).isEmpty());
            }
            Assertions.assertEquals("A", Files.readString(target.resolve("A")));
            Assertions.assertEquals("B", Files.readString(target.resolve("B")));
            try (Stream<Path> files = Files.list(target)) {
                Assertions.assertEquals(2, files.count());
            }
            Assertions.assertFalse(Files.exists(root.resolve("staging/T_job_0_1/A")));
            Assertions.assertFalse(Files.exists(root.resolve("staging/T_job_1_1/B")));
        }
    }

    @Test
    void shouldRetryFailedTargetCleanup(@TempDir Path tempDir) throws Exception {
        Path target = tempDir.resolve("warehouse");
        Files.createDirectories(target);
        Files.writeString(target.resolve("old"), "OLD");
        FileAggregatedCommitInfo info = stagedInfo(tempDir, target, 0, "A", false);
        HadoopFileSystemProxy proxy = Mockito.spy(localFileSystem());
        Mockito.doThrow(new IOException("target cleanup failed"))
                .doCallRealMethod()
                .when(proxy)
                .deleteFile(target.toString());
        try (TestableCommitter committer = localCommitter(proxy)) {
            Assertions.assertThrows(
                    IOException.class, () -> committer.commit(Collections.singletonList(info)));
            Assertions.assertEquals("OLD", Files.readString(target.resolve("old")));
            Assertions.assertTrue(Files.exists(tempDir.resolve("staging/T_job_0_1/A")));
            Assertions.assertTrue(committer.commit(Collections.singletonList(info)).isEmpty());
            Assertions.assertFalse(Files.exists(target.resolve("old")));
            Assertions.assertEquals("A", Files.readString(target.resolve("A")));
            Mockito.verify(proxy, Mockito.times(2)).deleteFile(target.toString());
        }
    }

    private static HadoopFileSystemProxy localFileSystem() {
        HadoopConf conf = new HadoopConf("file:///");
        LinkedHashMap<String, String> options = new LinkedHashMap<>();
        options.put("fs.file.impl.disable.cache", "true");
        conf.setExtraOptions(options);
        return new HadoopFileSystemProxy(conf) {
            @Override
            public void createDir(String filePath) throws IOException {
                // Hadoop's local mkdirs requires winutils.exe to set permissions on Windows.
                Files.createDirectories(Paths.get(filePath));
            }

            @Override
            public boolean deleteEmptyDirectory(String filePath) {
                // Hadoop's local listStatus calls NativeIO.Windows.access0 during close.
                Path path = Paths.get(filePath);
                try {
                    return Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
                            && Files.deleteIfExists(path);
                } catch (IOException e) {
                    // Parent cleanup is best-effort, including when other transactions remain.
                    return false;
                }
            }
        };
    }

    @Test
    void shouldOnlyDeleteEmptyDirectoriesOnLocalFileSystem(@TempDir Path tempDir) throws Exception {
        try (HadoopFileSystemProxy fs = localFileSystem()) {
            Path parent = Files.createDirectory(tempDir.resolve("staging"));
            Path child = Files.writeString(parent.resolve("pending"), "data");
            Assertions.assertFalse(fs.deleteEmptyDirectory(parent.toString()));
            Assertions.assertFalse(fs.deleteEmptyDirectory(child.toString()));
            Assertions.assertEquals("data", Files.readString(child));
            Files.delete(child);
            Assertions.assertTrue(fs.deleteEmptyDirectory(parent.toString()));
            Assertions.assertFalse(Files.exists(parent));
            Assertions.assertFalse(fs.deleteEmptyDirectory(parent.toString()));
        }
    }

    @Test
    void shouldRestoreAfterOneFileMoveFails(@TempDir Path tempDir) throws Exception {
        Path target = tempDir.resolve("warehouse");
        Files.createDirectories(target);
        Files.writeString(target.resolve("old"), "OLD");
        FileAggregatedCommitInfo a = stagedInfo(tempDir, target, 0, "A", false);
        FileAggregatedCommitInfo b = stagedInfo(tempDir, target, 1, "B", false);
        HadoopFileSystemProxy proxy = Mockito.spy(localFileSystem());
        Mockito.doThrow(new IOException("file move failed"))
                .when(proxy)
                .renameFile(
                        tempDir.resolve("staging/T_job_1_1/B").toString(),
                        target.resolve("B").toString(),
                        true);
        try (TestableCommitter committer = localCommitter(proxy)) {
            Assertions.assertEquals(
                    Collections.singletonList(b), committer.commit(Arrays.asList(a, b)));
            Assertions.assertEquals("A", Files.readString(target.resolve("A")));
            Assertions.assertTrue(Files.exists(tempDir.resolve("staging/T_job_1_1/B")));
        }
        try (TestableCommitter committer = localCommitter(localFileSystem())) {
            Assertions.assertTrue(committer.restoreCommit(Arrays.asList(b, a)).isEmpty());
        }
        Assertions.assertEquals("A", Files.readString(target.resolve("A")));
        Assertions.assertEquals("B", Files.readString(target.resolve("B")));
        Assertions.assertFalse(Files.exists(target.resolve("old")));
    }

    private static TestableCommitter localCommitter(HadoopFileSystemProxy proxy) throws Exception {
        TestableCommitter committer =
                new TestableCommitter(
                        minimalHiveReadonlyConfig(true), "db", "tbl", new HadoopConf("file:///"));
        committer.setFileSystemProxy(proxy);
        setHiveMetaStore(committer, Mockito.mock(HiveMetaStoreCatalog.class));
        return committer;
    }

    @Test
    void shouldCleanOnlyNewPartitionsAfterRestore(@TempDir Path tempDir) throws Exception {
        Path a = tempDir.resolve("warehouse/pt=1");
        Path b = tempDir.resolve("warehouse/pt=2");
        Files.createDirectories(a);
        Files.createDirectories(b);
        Files.writeString(a.resolve("old"), "OLD");
        Files.writeString(b.resolve("old"), "OLD");

        List<String> snapshot;
        try (TestableCommitter committer = localCommitter(localFileSystem())) {
            committer.initializeCommitterState(Collections.emptyList());
            commitPartition(committer, tempDir, a, 1, "A1");
            commitPartition(committer, tempDir, a, 2, "A2");
            snapshot = committer.snapshotCommitterState();
        }

        // The first two checkpoints have no pending moves to replay.
        try (TestableCommitter committer = localCommitter(localFileSystem())) {
            committer.initializeCommitterState(snapshot);
            commitPartition(committer, tempDir, b, 3, "B3");
            commitPartition(committer, tempDir, a, 4, "A4");
        }
        Assertions.assertFalse(Files.exists(a.resolve("old")));
        Assertions.assertFalse(Files.exists(b.resolve("old")));
        Assertions.assertEquals("B3", Files.readString(b.resolve("B3")));
        for (String file : Arrays.asList("A1", "A2", "A4")) {
            Assertions.assertEquals(file, Files.readString(a.resolve(file)));
        }
    }

    @Test
    void shouldDistinguishEmptyStateFromLegacyRestore(@TempDir Path tempDir) throws Exception {
        for (boolean initialized : new boolean[] {false, true}) {
            Path root = tempDir.resolve(Boolean.toString(initialized));
            Path target = root.resolve("warehouse/pt=1");
            Files.createDirectories(target);
            Files.writeString(target.resolve("old"), "OLD");
            try (TestableCommitter committer = localCommitter(localFileSystem())) {
                if (initialized) {
                    committer.initializeCommitterState(Collections.emptyList());
                }
                commitPartition(committer, root, target, 2, "A");
            }
            Assertions.assertEquals(!initialized, Files.exists(target.resolve("old")));
            Assertions.assertEquals("A", Files.readString(target.resolve("A")));
        }
    }

    private static void commitPartition(
            TestableCommitter committer, Path root, Path target, long checkpointId, String value)
            throws Exception {
        FileAggregatedCommitInfo info = stagedInfo(root, target, 0, checkpointId, value, true);
        Assertions.assertTrue(committer.commit(Collections.singletonList(info)).isEmpty());
    }

    private static FileAggregatedCommitInfo stagedInfo(
            Path root, Path target, int writer, String value, boolean partitioned)
            throws Exception {
        return stagedInfo(root, target, writer, 1, value, partitioned);
    }

    private static FileAggregatedCommitInfo stagedInfo(
            Path root,
            Path target,
            int writer,
            long checkpointId,
            String value,
            boolean partitioned)
            throws Exception {
        Path transaction = root.resolve("staging/T_job_" + writer + "_" + checkpointId);
        Path source = transaction.resolve(value);
        Files.createDirectories(transaction);
        Files.writeString(source, value);
        String partitionDir = target.getFileName().toString();
        Map<String, List<String>> partitions =
                partitioned
                        ? Collections.singletonMap(
                                partitionDir,
                                Collections.singletonList(
                                        partitionDir.substring(partitionDir.indexOf('=') + 1)))
                        : Collections.emptyMap();
        return aggregatedCommitInfo(
                transaction.toString(),
                Collections.singletonMap(source.toString(), target.resolve(value).toString()),
                partitions);
    }
}
