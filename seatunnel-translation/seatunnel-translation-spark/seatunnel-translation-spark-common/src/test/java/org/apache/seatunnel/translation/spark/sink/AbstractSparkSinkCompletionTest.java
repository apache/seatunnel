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

package org.apache.seatunnel.translation.spark.sink;

import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.NoOpDirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.translation.spark.utils.TypeConverterUtils;

import org.apache.spark.SparkException;
import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.types.StructType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Exercises completion through Spark's task runner, including its abort and close callbacks. */
@Execution(ExecutionMode.SAME_THREAD)
@Timeout(60)
public abstract class AbstractSparkSinkCompletionTest {
    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE});
    // local[1] executes the deserialized sink in this JVM, so events observe actual task callbacks.
    private static final Queue<String> EVENTS = new ConcurrentLinkedQueue<>();
    private static final AtomicInteger COLLECTOR_VALIDATIONS = new AtomicInteger();
    private static final AtomicInteger COLLECTOR_CLOSES = new AtomicInteger();
    private static CountDownLatch collectorClosed;
    private static CountDownLatch writeEntered;
    private static CountDownLatch releaseWrite;
    private static CountDownLatch writerClosed;
    private SparkSession spark;

    @BeforeEach
    void openSession() {
        EVENTS.clear();
        COLLECTOR_VALIDATIONS.set(0);
        COLLECTOR_CLOSES.set(0);
        collectorClosed = new CountDownLatch(1);
        writeEntered = new CountDownLatch(1);
        releaseWrite = new CountDownLatch(1);
        writerClosed = new CountDownLatch(1);
        spark =
                SparkSession.builder()
                        .master("local[1]")
                        .appName("sink-input-completion")
                        .config("spark.ui.enabled", false)
                        .getOrCreate();
    }

    @AfterEach
    void closeSession() {
        releaseWrite.countDown();
        if (spark != null) {
            spark.close();
        }
    }

    @ParameterizedTest(name = "{displayName} activeDirtyCollector={0}")
    @ValueSource(booleans = {false, true})
    void successfulTaskFinishesBeforeExternalCommit(boolean activeDirtyCollector) {
        save(Behavior.SUCCESS, activeDirtyCollector);
        assertEvents(activeDirtyCollector, "write", "finish", "prepare", "commit", "close");
    }

    @ParameterizedTest(name = "{displayName} activeDirtyCollector={0}")
    @ValueSource(booleans = {false, true})
    void finishFailureAbortsWithoutExternalCommit(boolean activeDirtyCollector) {
        assertTaskFailure(
                Behavior.FAIL_FINISH, "injected completion failure", activeDirtyCollector);
        assertEvents(activeDirtyCollector, "write", "finish", "abortPrepare", "abort", "close");
    }

    @ParameterizedTest(name = "{displayName} activeDirtyCollector={0}")
    @ValueSource(booleans = {false, true})
    void writeFailureAbortsWithoutFinishing(boolean activeDirtyCollector) {
        assertTaskFailure(Behavior.FAIL_WRITE, "injected write failure", activeDirtyCollector);
        assertEvents(activeDirtyCollector, "write", "abortPrepare", "abort", "close");
    }

    @ParameterizedTest(name = "{displayName} activeDirtyCollector={0}")
    @ValueSource(booleans = {false, true})
    void cancelledTaskAbortsWithoutFinishing(boolean activeDirtyCollector) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> job =
                    executor.submit(
                            () -> {
                                spark.sparkContext()
                                        .setJobGroup("cancel-input", "cancel blocked writer", true);
                                try {
                                    save(Behavior.BLOCK_WRITE, activeDirtyCollector);
                                } finally {
                                    spark.sparkContext().clearJobGroup();
                                }
                            });
            Assertions.assertTrue(writeEntered.await(20, TimeUnit.SECONDS), "writer did not start");
            spark.sparkContext().cancelJobGroup("cancel-input");
            Assertions.assertThrows(ExecutionException.class, () -> job.get(20, TimeUnit.SECONDS));
            Assertions.assertTrue(
                    writerClosed.await(20, TimeUnit.SECONDS), "writer was not closed");
            if (activeDirtyCollector) {
                Assertions.assertTrue(
                        collectorClosed.await(20, TimeUnit.SECONDS), "collector was not closed");
            }
            assertEvents(
                    activeDirtyCollector, "write", "interrupted", "abortPrepare", "abort", "close");
        } finally {
            releaseWrite.countDown();
            executor.shutdownNow();
            Assertions.assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest(name = "{displayName} activeDirtyCollector={0}")
    @ValueSource(booleans = {false, true})
    void eachMicroBatchCompletesItsOwnWriter(boolean activeDirtyCollector, @TempDir Path directory)
            throws Exception {
        Path inputDirectory = Files.createDirectory(directory.resolve("input"));
        String row =
                "{\"seatunnel_row_kind\":0,\"seatunnel_table_id\":\"test.test.test\",\"id\":1}\n";
        Files.write(inputDirectory.resolve("first.json"), row.getBytes(StandardCharsets.UTF_8));
        Dataset<Row> input =
                spark.readStream()
                        .schema((StructType) TypeConverterUtils.parcel(ROW_TYPE))
                        .json(inputDirectory.toString());
        StreamingQuery query =
                inject(
                                input.writeStream(),
                                new RecordingSink(Behavior.SUCCESS, activeDirtyCollector),
                                catalogTables(),
                                spark.sparkContext().applicationId(),
                                collector(activeDirtyCollector))
                        .option("checkpointLocation", directory.resolve("checkpoint").toString())
                        .start();
        try {
            query.processAllAvailable();
            assertEvents(activeDirtyCollector, "write", "finish", "prepare", "commit", "close");
            Files.write(
                    inputDirectory.resolve("second.json"), row.getBytes(StandardCharsets.UTF_8));
            query.processAllAvailable();
        } finally {
            query.stop();
        }
        assertEvents(
                activeDirtyCollector,
                "write",
                "finish",
                "prepare",
                "commit",
                "close",
                "write",
                "finish",
                "prepare",
                "commit",
                "close");
    }

    private void save(Behavior behavior, boolean activeDirtyCollector) {
        Dataset<Row> input =
                spark.createDataFrame(
                        Collections.singletonList(
                                RowFactory.create((byte) 0, "test.test.test", 1L)),
                        (StructType) TypeConverterUtils.parcel(ROW_TYPE));
        inject(
                        input.write(),
                        new RecordingSink(behavior, activeDirtyCollector),
                        catalogTables(),
                        spark.sparkContext().applicationId(),
                        collector(activeDirtyCollector))
                .mode(SaveMode.Append)
                .save();
    }

    protected abstract DataFrameWriter<Row> inject(
            DataFrameWriter<Row> writer,
            SeaTunnelSink<?, ?, ?, ?> sink,
            CatalogTable[] tables,
            String applicationId,
            DirtyRecordCollector collector);

    protected abstract DataStreamWriter<Row> inject(
            DataStreamWriter<Row> writer,
            SeaTunnelSink<?, ?, ?, ?> sink,
            CatalogTable[] tables,
            String applicationId,
            DirtyRecordCollector collector);

    private static CatalogTable[] catalogTables() {
        return new CatalogTable[] {
            CatalogTableUtil.getCatalogTable("test", "test", "test", "test", ROW_TYPE)
        };
    }

    private static DirtyRecordCollector collector(boolean activeDirtyCollector) {
        // Null preserves the injector's default NoOp path; active policies travel through Spark's
        // serialized options and the real writer factory rather than wrapping the test writer here.
        return activeDirtyCollector ? new RecordingDirtyCollector() : null;
    }

    private static void assertEvents(boolean activeDirtyCollector, String... expected) {
        Assertions.assertEquals(Arrays.asList(expected), new ArrayList<>(EVENTS));
        Assertions.assertEquals(
                activeDirtyCollector ? Collections.frequency(Arrays.asList(expected), "write") : 0,
                COLLECTOR_VALIDATIONS.get());
        Assertions.assertEquals(
                activeDirtyCollector ? Collections.frequency(Arrays.asList(expected), "close") : 0,
                COLLECTOR_CLOSES.get());
    }

    private void assertTaskFailure(
            Behavior behavior, String message, boolean activeDirtyCollector) {
        Throwable failure =
                Assertions.assertThrows(
                        SparkException.class, () -> save(behavior, activeDirtyCollector));
        while (failure.getCause() != null) {
            failure = failure.getCause();
        }
        Assertions.assertInstanceOf(IOException.class, failure);
        Assertions.assertEquals(message, failure.getMessage());
    }

    private enum Behavior {
        SUCCESS,
        FAIL_FINISH,
        FAIL_WRITE,
        BLOCK_WRITE
    }

    private static class RecordingDirtyCollector implements DirtyRecordCollector {
        @Override
        public boolean validateAndCollectIfDirty(
                int subTaskIndex, SeaTunnelRow record, CatalogTable catalogTable) {
            COLLECTOR_VALIDATIONS.incrementAndGet();
            return false;
        }

        @Override
        public void collect(
                int subTaskIndex,
                Object dirtyRecord,
                Throwable exception,
                String errorMessage,
                CatalogTable catalogTable) {
            Assertions.fail("Writer lifecycle failures must not be collected as dirty records");
        }

        @Override
        public void close() {
            COLLECTOR_CLOSES.incrementAndGet();
            collectorClosed.countDown();
        }
    }

    private static class RecordingSink implements SeaTunnelSink<SeaTunnelRow, Void, String, Void> {
        private final Behavior behavior;
        private final boolean activeDirtyCollector;

        private RecordingSink(Behavior behavior, boolean activeDirtyCollector) {
            this.behavior = behavior;
            this.activeDirtyCollector = activeDirtyCollector;
        }

        @Override
        public String getPluginName() {
            return "InputCompletion";
        }

        @Override
        public SinkWriter<SeaTunnelRow, String, Void> createWriter(SinkWriter.Context context) {
            Assertions.assertEquals(
                    activeDirtyCollector
                            ? RecordingDirtyCollector.class
                            : NoOpDirtyRecordCollector.class,
                    context.getDirtyRecordCollector().getClass());
            return new SinkWriter<SeaTunnelRow, String, Void>() {
                @Override
                public void write(SeaTunnelRow row) throws IOException {
                    EVENTS.add("write");
                    if (behavior == Behavior.FAIL_WRITE) {
                        throw new IOException("injected write failure");
                    }
                    if (behavior == Behavior.BLOCK_WRITE) {
                        writeEntered.countDown();
                        try {
                            if (!releaseWrite.await(30, TimeUnit.SECONDS)) {
                                throw new IOException("writer was not interrupted by cancellation");
                            }
                        } catch (InterruptedException e) {
                            EVENTS.add("interrupted");
                            Thread.currentThread().interrupt();
                            throw new IOException("writer cancelled", e);
                        }
                    }
                }

                @Override
                public void finish() throws IOException {
                    EVENTS.add("finish");
                    if (behavior == Behavior.FAIL_FINISH) {
                        throw new IOException("injected completion failure");
                    }
                }

                @Override
                public Optional<String> prepareCommit() {
                    EVENTS.add("prepare");
                    return Optional.of("transaction");
                }

                @Override
                public void abortPrepare() {
                    EVENTS.add("abortPrepare");
                }

                @Override
                public void close() {
                    EVENTS.add("close");
                    writerClosed.countDown();
                }
            };
        }

        @Override
        public Optional<SinkCommitter<String>> createCommitter() {
            return Optional.of(
                    new SinkCommitter<String>() {
                        @Override
                        public List<String> commit(List<String> commitInfos) {
                            EVENTS.add("commit");
                            Assertions.assertEquals(
                                    Collections.singletonList("transaction"), commitInfos);
                            return Collections.emptyList();
                        }

                        @Override
                        public void abort(List<String> commitInfos) {
                            EVENTS.add("abort");
                        }
                    });
        }
    }
}
