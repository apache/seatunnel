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

package org.apache.seatunnel.e2e.connector.paimon;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.translation.flink.sink.FlinkSink;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CloseableIterator;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercises Flink's sink-v1 adaptation and checkpoint commits while the source remains running. */
class PaimonFlinkCheckpointIT {
    private static final int BATCH_SIZE = 3;
    private static final int BATCHES = 3;

    @TempDir private Path temporaryDirectory;

    @ParameterizedTest
    @ValueSource(strings = {"input", "none"})
    @Timeout(150)
    void shouldPublishEveryCheckpointBatch(String changelogProducer) throws Exception {
        Path signals = Files.createDirectory(temporaryDirectory.resolve("signals"));
        String warehouse = temporaryDirectory.resolve("warehouse").toUri().toString();
        Options catalogOptions = new Options();
        catalogOptions.set("warehouse", warehouse);
        Identifier identifier = Identifier.create("checkpoint_test", "events");
        Map<String, String> writeOptions = new HashMap<>();
        writeOptions.put("bucket", "1");
        writeOptions.put("write-only", "false");
        writeOptions.put("write-buffer-size", "8 mb");
        writeOptions.put("changelog-producer", changelogProducer);

        try (Catalog catalog =
                CatalogFactory.createCatalog(CatalogContext.create(catalogOptions))) {
            catalog.createDatabase(identifier.getDatabaseName(), false);
            catalog.createTable(
                    identifier,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("name", DataTypes.STRING())
                            .primaryKey("id")
                            .options(writeOptions)
                            .build(),
                    false);
            CatalogTable catalogTable = createCatalogTable();
            Map<String, Object> sinkOptions = new HashMap<>();
            sinkOptions.put("warehouse", warehouse);
            sinkOptions.put("database", identifier.getDatabaseName());
            sinkOptions.put("table", identifier.getObjectName());
            sinkOptions.put("paimon.table.write-props", writeOptions);
            PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(sinkOptions), catalogTable);
            sink.setJobContext(
                    new JobContext().setJobMode(JobMode.STREAMING).setEnableCheckpoint(true));

            Configuration configuration = new Configuration();
            configuration.setString("rest.bind-port", "0");
            StreamExecutionEnvironment environment =
                    StreamExecutionEnvironment.createLocalEnvironment(1, configuration);
            environment.setParallelism(1);
            environment.enableCheckpointing(200);
            environment.getCheckpointConfig().setCheckpointTimeout(20000);
            environment.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
            environment.setRestartStrategy(RestartStrategies.noRestart());
            environment
                    .addSource(
                            new CheckpointBatches(signals.toString()),
                            TypeInformation.of(SeaTunnelRow.class))
                    .name("checkpoint-gated-input")
                    .sinkTo(new FlinkSink<>(sink, Collections.singletonList(catalogTable), 1))
                    .name("seatunnel-paimon");
            JobClient job = environment.executeAsync("paimon-checkpoint-visibility");
            CompletableFuture<JobExecutionResult> jobResult = job.getJobExecutionResult();
            try {
                long previousSnapshot = 0;
                long previousCommit = 0;
                for (int batch = 1; batch <= BATCHES; batch++) {
                    int expectedCount = batch * BATCH_SIZE;
                    long lastSnapshot = previousSnapshot;
                    long lastCommit = previousCommit;
                    Files.createFile(signals.resolve("release-" + batch));
                    await().atMost(Duration.ofSeconds(30))
                            .untilAsserted(
                                    () -> {
                                        if (jobResult.isDone()) {
                                            jobResult.get();
                                            throw new AssertionError(
                                                    "Job ended before cancellation");
                                        }
                                        assertTrue(
                                                hasCompletedCheckpoint(signals, expectedCount),
                                                "No completed checkpoint contains this batch");
                                        FileStoreTable table =
                                                (FileStoreTable) catalog.getTable(identifier);
                                        Long snapshot = table.snapshotManager().latestSnapshotId();
                                        assertNotNull(snapshot);
                                        assertTrue(
                                                snapshot > lastSnapshot, "No new Paimon snapshot");
                                        assertTrue(
                                                table.snapshotManager()
                                                                .snapshot(snapshot)
                                                                .commitIdentifier()
                                                        > lastCommit,
                                                "Paimon commit identifier did not advance");
                                        assertRows(table, snapshot, expectedCount);
                                    });
                    FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
                    previousSnapshot = table.snapshotManager().latestSnapshotId();
                    previousCommit =
                            table.snapshotManager().snapshot(previousSnapshot).commitIdentifier();
                }
                assertFalse(jobResult.isDone());
            } finally {
                job.cancel().get(30, TimeUnit.SECONDS);
                // Wait for termination before JUnit removes the local warehouse.
                jobResult.handle((result, error) -> null).get(30, TimeUnit.SECONDS);
            }
        }
    }

    private static CatalogTable createCatalogTable() {
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 0L, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "name", BasicType.STRING_TYPE, 0L, true, null, null))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("paimon", "checkpoint_test", "events"),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                "checkpoint visibility regression");
    }

    private static void assertRows(FileStoreTable table, long snapshot, int expectedCount)
            throws Exception {
        ReadBuilder readBuilder =
                table.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(snapshot)))
                        .newReadBuilder();
        Map<Integer, String> actual = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                        readBuilder.newRead().createReader(readBuilder.newScan().plan());
                CloseableIterator<InternalRow> rows = reader.toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                assertNull(actual.put(row.getInt(0), row.getString(1).toString()), "Duplicate id");
            }
        }
        Map<Integer, String> expected = new HashMap<>();
        for (int id = 0; id < expectedCount; id++) {
            expected.put(id, "name-" + id);
        }
        assertEquals(expected, actual);
    }

    private static boolean hasCompletedCheckpoint(Path signals, int expectedCount)
            throws Exception {
        try (Stream<Path> files = Files.list(signals)) {
            return files.anyMatch(
                    path ->
                            path.getFileName().toString().endsWith("-" + expectedCount)
                                    && path.getFileName().toString().startsWith("completed-"));
        }
    }

    /** Releases a new batch only after the test has read the previous batch from Paimon. */
    public static class CheckpointBatches extends RichParallelSourceFunction<SeaTunnelRow>
            implements CheckpointedFunction, CheckpointListener {
        private final String signals;
        private final Map<Long, Integer> checkpointRows = new ConcurrentHashMap<>();
        private volatile boolean running = true;
        private int emitted;

        public CheckpointBatches(String signals) {
            this.signals = signals;
        }

        @Override
        public void run(SourceContext<SeaTunnelRow> context) throws Exception {
            for (int batch = 1; running && batch <= BATCHES; batch++) {
                while (running && !Files.exists(Paths.get(signals, "release-" + batch))) {
                    Thread.sleep(20);
                }
                synchronized (context.getCheckpointLock()) {
                    while (running && emitted < batch * BATCH_SIZE) {
                        int id = emitted++;
                        context.collect(new SeaTunnelRow(new Object[] {id, "name-" + id}));
                    }
                }
            }
            // Do not let end-of-input commits hide a broken checkpoint path.
            while (running) {
                Thread.sleep(20);
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) {
            checkpointRows.put(context.getCheckpointId(), emitted);
        }

        @Override
        public void initializeState(FunctionInitializationContext context) {
            if (context.isRestored()) {
                throw new IllegalStateException("This test does not enable restart");
            }
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            Integer rows = checkpointRows.get(checkpointId);
            if (rows != null) {
                Files.write(
                        Paths.get(signals, "completed-" + checkpointId + "-" + rows),
                        Collections.singletonList(String.valueOf(checkpointId)),
                        StandardCharsets.UTF_8);
            }
            checkpointRows.keySet().removeIf(id -> id <= checkpointId);
        }

        @Override
        public void cancel() {
            running = false;
        }
    }
}
