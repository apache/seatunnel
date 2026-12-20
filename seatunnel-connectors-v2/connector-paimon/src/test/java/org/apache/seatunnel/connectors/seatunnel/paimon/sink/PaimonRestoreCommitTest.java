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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

class PaimonRestoreCommitTest {

    private static final String DATABASE_NAME = "test_db";
    private static final String TABLE_NAME = "test_restore_commit";

    @TempDir Path tempDir;

    @Test
    void testRestoreWriterDefersRecommitSolelyToAggregatedCommitter() throws Exception {
        ReadonlyConfig config = createConfig();
        TablePath tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        try (PaimonCatalog catalog = new PaimonCatalog("paimon", config)) {
            catalog.open();
            createPrimaryKeyTable(catalog, tablePath);
            CatalogTable catalogTable = catalog.getTable(tablePath);
            FileStoreTable paimonTable = (FileStoreTable) catalog.getPaimonTable(tablePath);
            String commitUser = UUID.randomUUID().toString();
            PaimonSinkConfig sinkConfig = new PaimonSinkConfig(config);
            PaimonHadoopConfiguration hadoopConfig = new PaimonHadoopConfiguration();
            PaimonBucketAssignerFactory bucketAssignerFactory = new PaimonBucketAssignerFactory();
            JobContext jobContext = new JobContext(1L);
            jobContext.setJobMode(JobMode.STREAMING);

            PaimonCommitInfo commitInfo0;
            PaimonCommitInfo commitInfo1;
            PaimonSinkWriter writer0 =
                    new PaimonSinkWriter(
                            createContext(0, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            PaimonSinkWriter writer1 =
                    new PaimonSinkWriter(
                            createContext(1, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            try {
                writer0.write(new SeaTunnelRow(new Object[] {1, "from-subtask-0"}));
                writer1.write(new SeaTunnelRow(new Object[] {2, "from-subtask-1"}));

                commitInfo0 = writer0.prepareCommit(1L).orElseThrow(AssertionError::new);
                commitInfo1 = writer1.prepareCommit(1L).orElseThrow(AssertionError::new);

                List<PaimonSinkState> states0 = writer0.snapshotState(1L);
                Assertions.assertEquals(1, states0.size());
                Assertions.assertTrue(states0.get(0).getCommitTables().isEmpty());
                Assertions.assertEquals(commitUser, states0.get(0).getCommitUser());
                Assertions.assertEquals(1L, states0.get(0).getCheckpointId());
            } finally {
                writer0.close();
                writer1.close();
            }

            // Simulate restoring both writers with legacy non-empty PaimonSinkState entries:
            // neither writer may commit directly against the table.
            PaimonSinkState legacyState0 =
                    new PaimonSinkState(commitInfo0.getCommittables(), commitUser, 1L);
            PaimonSinkState legacyState1 =
                    new PaimonSinkState(commitInfo1.getCommittables(), commitUser, 1L);
            PaimonSinkWriter restored0 =
                    new PaimonSinkWriter(
                            createContext(0, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            Collections.singletonList(legacyState0),
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            PaimonSinkWriter restored1 =
                    new PaimonSinkWriter(
                            createContext(1, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            Collections.singletonList(legacyState1),
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            try {
                Assertions.assertNull(paimonTable.snapshotManager().latestSnapshotId());
            } finally {
                restored0.close();
                restored1.close();
            }

            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(paimonTable, hadoopConfig);
            try {
                PaimonAggregatedCommitInfo aggregated =
                        committer.combine(Arrays.asList(commitInfo0, commitInfo1));

                committer.restoreCommit(Collections.singletonList(aggregated));
                Long snapshotAfterFirstRestore = paimonTable.snapshotManager().latestSnapshotId();
                Assertions.assertNotNull(snapshotAfterFirstRestore);
                Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2)), readIds(paimonTable));

                // Replaying restoreCommit must remain idempotent.
                committer.restoreCommit(Collections.singletonList(aggregated));
                Assertions.assertEquals(
                        snapshotAfterFirstRestore,
                        paimonTable.snapshotManager().latestSnapshotId());
                Assertions.assertEquals(new HashSet<>(Arrays.asList(1, 2)), readIds(paimonTable));
            } finally {
                committer.close();
            }
        }
    }

    @Test
    void testRestoreCommitMergesDuplicateCheckpointIdsInAscendingOrder() throws Exception {
        ReadonlyConfig config = createConfig();
        TablePath tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        try (PaimonCatalog catalog = new PaimonCatalog("paimon", config)) {
            catalog.open();
            createPrimaryKeyTable(catalog, tablePath);
            CatalogTable catalogTable = catalog.getTable(tablePath);
            FileStoreTable paimonTable = (FileStoreTable) catalog.getPaimonTable(tablePath);
            String commitUser = UUID.randomUUID().toString();
            PaimonSinkConfig sinkConfig = new PaimonSinkConfig(config);
            PaimonHadoopConfiguration hadoopConfig = new PaimonHadoopConfiguration();
            PaimonBucketAssignerFactory bucketAssignerFactory = new PaimonBucketAssignerFactory();
            JobContext jobContext = new JobContext(2L);
            jobContext.setJobMode(JobMode.STREAMING);

            PaimonCommitInfo cp1;
            PaimonCommitInfo cp2Subtask0;
            PaimonCommitInfo cp2Subtask1;
            PaimonSinkWriter writer0 =
                    new PaimonSinkWriter(
                            createContext(0, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            PaimonSinkWriter writer1 =
                    new PaimonSinkWriter(
                            createContext(1, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            try {
                writer0.write(new SeaTunnelRow(new Object[] {10, "cp1"}));
                cp1 = writer0.prepareCommit(1L).orElseThrow(AssertionError::new);

                writer0.write(new SeaTunnelRow(new Object[] {20, "cp2-0"}));
                writer1.write(new SeaTunnelRow(new Object[] {21, "cp2-1"}));
                cp2Subtask0 = writer0.prepareCommit(2L).orElseThrow(AssertionError::new);
                cp2Subtask1 = writer1.prepareCommit(2L).orElseThrow(AssertionError::new);
            } finally {
                writer0.close();
                writer1.close();
            }

            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(paimonTable, hadoopConfig);
            try {
                PaimonAggregatedCommitInfo aggCp2a =
                        committer.combine(Collections.singletonList(cp2Subtask0));
                PaimonAggregatedCommitInfo aggCp1 =
                        committer.combine(Collections.singletonList(cp1));
                PaimonAggregatedCommitInfo aggCp2b =
                        committer.combine(Collections.singletonList(cp2Subtask1));

                Assertions.assertTrue(committer.commit(Collections.emptyList()).isEmpty());
                Assertions.assertTrue(committer.restoreCommit(null).isEmpty());

                committer.restoreCommit(Arrays.asList(aggCp2a, aggCp1, aggCp2b));
                Assertions.assertEquals(
                        new HashSet<>(Arrays.asList(10, 20, 21)), readIds(paimonTable));
            } finally {
                committer.close();
            }
        }
    }

    @Test
    void testAbortMergesDuplicateCheckpointIdsAndHandlesEmptyInput() throws Exception {
        ReadonlyConfig config = createConfig();
        TablePath tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        try (PaimonCatalog catalog = new PaimonCatalog("paimon", config)) {
            catalog.open();
            createPrimaryKeyTable(catalog, tablePath);
            CatalogTable catalogTable = catalog.getTable(tablePath);
            FileStoreTable paimonTable = (FileStoreTable) catalog.getPaimonTable(tablePath);
            String commitUser = UUID.randomUUID().toString();
            PaimonSinkConfig sinkConfig = new PaimonSinkConfig(config);
            PaimonHadoopConfiguration hadoopConfig = new PaimonHadoopConfiguration();
            PaimonBucketAssignerFactory bucketAssignerFactory = new PaimonBucketAssignerFactory();
            JobContext jobContext = new JobContext(3L);
            jobContext.setJobMode(JobMode.STREAMING);

            PaimonCommitInfo cp1Subtask0;
            PaimonCommitInfo cp1Subtask1;
            PaimonSinkWriter writer0 =
                    new PaimonSinkWriter(
                            createContext(0, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            PaimonSinkWriter writer1 =
                    new PaimonSinkWriter(
                            createContext(1, 2),
                            config,
                            catalogTable,
                            paimonTable,
                            commitUser,
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            bucketAssignerFactory);
            try {
                writer0.write(new SeaTunnelRow(new Object[] {100, "abort-subtask-0"}));
                writer1.write(new SeaTunnelRow(new Object[] {101, "abort-subtask-1"}));
                cp1Subtask0 = writer0.prepareCommit(1L).orElseThrow(AssertionError::new);
                cp1Subtask1 = writer1.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer0.close();
                writer1.close();
            }

            long dataFilesBeforeAbort = countBucketDataFiles();
            Assertions.assertTrue(dataFilesBeforeAbort >= 2);

            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(paimonTable, hadoopConfig);
            try {
                committer.abort(null);
                committer.abort(Collections.emptyList());

                PaimonAggregatedCommitInfo aggCp1a =
                        committer.combine(Collections.singletonList(cp1Subtask0));
                PaimonAggregatedCommitInfo aggCp1b =
                        committer.combine(Collections.singletonList(cp1Subtask1));

                committer.abort(Arrays.asList(aggCp1a, aggCp1b));
                Assertions.assertEquals(0L, countBucketDataFiles());
                Assertions.assertNull(paimonTable.snapshotManager().latestSnapshotId());
            } finally {
                committer.close();
            }
        }
    }

    private long countBucketDataFiles() throws Exception {
        try (Stream<Path> paths = Files.walk(tempDir)) {
            return paths.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().startsWith("data-"))
                    .count();
        }
    }

    private ReadonlyConfig createConfig() {
        Map<String, Object> props = new HashMap<>();
        props.put("warehouse", tempDir.toUri().toString());
        props.put("plugin_name", "Paimon");
        props.put("database", DATABASE_NAME);
        props.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "2");
        props.put("paimon.table.write-props", writeProps);
        return ReadonlyConfig.fromMap(props);
    }

    private void createPrimaryKeyTable(PaimonCatalog catalog, TablePath tablePath) {
        catalog.createDatabase(tablePath, true);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "name",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("id")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("paimon", tablePath),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        catalog.createTable(tablePath, catalogTable, false);
    }

    private Set<Integer> readIds(FileStoreTable table) throws Exception {
        Set<Integer> ids = new HashSet<>();
        ReadBuilder readBuilder = table.newReadBuilder();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    private SinkWriter.Context createContext(int subtaskIndex, int parallelism) {
        return new SinkWriter.Context() {
            @Override
            public int getIndexOfSubtask() {
                return subtaskIndex;
            }

            @Override
            public int getNumberOfParallelSubtasks() {
                return parallelism;
            }

            @Override
            public MetricsContext getMetricsContext() {
                return null;
            }

            @Override
            public EventListener getEventListener() {
                return null;
            }
        };
    }
}
