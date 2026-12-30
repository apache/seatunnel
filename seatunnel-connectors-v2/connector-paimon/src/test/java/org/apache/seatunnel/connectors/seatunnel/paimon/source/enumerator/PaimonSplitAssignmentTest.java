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

package org.apache.seatunnel.connectors.seatunnel.paimon.source.enumerator;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.paimon.source.PaimonSourceState;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.ManifestReadThreadPool;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonSplitAssignmentTest {
    @TempDir private Path directory;

    @Test
    void restoreRetriesFailedScanButSkipsCompletedEmptyPlan() throws Exception {
        TableScan scan = mock(TableScan.class);
        IllegalStateException failure = new IllegalStateException("Scan failed");
        when(scan.plan()).thenThrow(failure).thenReturn(Collections::emptyList);
        ReadBuilder builder = mock(ReadBuilder.class);
        when(builder.newScan()).thenReturn(scan);
        Map<String, ReadBuilder> builders = Collections.singletonMap("db.t", builder);
        SourceSplitEnumerator.Context<PaimonSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        when(context.currentParallelism()).thenReturn(1);
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));

        PaimonSourceState failed;
        try (PaimonBatchSourceSplitEnumerator enumerator =
                new PaimonBatchSourceSplitEnumerator(
                        context, new LinkedList<>(), null, builders, 1)) {
            enumerator.registerReader(0);
            assertSame(failure, assertThrows(IllegalStateException.class, enumerator::run));
            failed = enumerator.snapshotState(1L);
            verify(context, never()).signalNoMoreSplits(0);
        }

        PaimonSourceState completed;
        try (PaimonBatchSourceSplitEnumerator retry =
                new PaimonBatchSourceSplitEnumerator(context, failed, builders, 1)) {
            retry.registerReader(0);
            retry.run();
            verify(scan, times(2)).plan();
            completed = retry.snapshotState(2L);
        }

        try (PaimonBatchSourceSplitEnumerator restored =
                new PaimonBatchSourceSplitEnumerator(context, completed, builders, 1)) {
            restored.registerReader(0);
            restored.run();
            verify(scan, times(2)).plan();
            verify(context, times(2)).signalNoMoreSplits(0);
            verify(context, never()).assignSplit(anyInt(), anyList());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void retryOnlyUndeliveredSplitsAfterAssignmentFailure(int failingReader) throws Exception {
        Split first = mock(Split.class);
        Split second = mock(Split.class);
        TableScan scan = mock(TableScan.class);
        when(scan.plan()).thenReturn(() -> Arrays.asList(first, second));
        ReadBuilder builder = mock(ReadBuilder.class);
        when(builder.newScan()).thenReturn(scan);

        SourceSplitEnumerator.Context<PaimonSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        when(context.currentParallelism()).thenReturn(2);
        when(context.registeredReaders()).thenReturn(new HashSet<>(Arrays.asList(0, 1)));
        IllegalStateException failure = new IllegalStateException("Assignment failed");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        List<Split> delivered = new ArrayList<>();
        doAnswer(
                        invocation -> {
                            int reader = invocation.getArgument(0);
                            List<PaimonSourceSplit> splits = invocation.getArgument(1);
                            if (reader == failingReader && failOnce.getAndSet(false)) {
                                throw failure;
                            }
                            splits.forEach(split -> delivered.add(split.getSplit()));
                            return null;
                        })
                .when(context)
                .assignSplit(anyInt(), anyList());

        try (PaimonBatchSourceSplitEnumerator enumerator =
                new PaimonBatchSourceSplitEnumerator(
                        context,
                        new LinkedList<>(),
                        null,
                        Collections.singletonMap("db.t", builder),
                        1)) {
            enumerator.registerReader(0);
            enumerator.registerReader(1);
            assertSame(failure, assertThrows(IllegalStateException.class, enumerator::run));
            verify(context, never()).signalNoMoreSplits(anyInt());
            assertEquals(failingReader, delivered.size());
            PaimonSourceState checkpoint = enumerator.snapshotState(1L);
            assertTrue(checkpoint.isBatchSnapshotPlanned());
            List<Split> pending =
                    checkpoint.getAssignedSplits().stream()
                            .map(PaimonSourceSplit::getSplit)
                            .collect(Collectors.toList());
            assertEquals(
                    failingReader == 0
                            ? Arrays.asList(first, second)
                            : Collections.singletonList(first),
                    pending);

            enumerator.run();
            verify(scan).plan();
            assertEquals(Arrays.asList(second, first), delivered);
            assertEquals(0, enumerator.currentUnassignedSplitSize());
            verify(context).signalNoMoreSplits(0);
            verify(context).signalNoMoreSplits(1);
        }
    }

    @Test
    void retryOnlyFailedSplitAfterPartialDeliveryToOneReader() throws Exception {
        PaimonSourceSplit first = new PaimonSourceSplit("A", "db.t", mock(Split.class));
        PaimonSourceSplit second = new PaimonSourceSplit("B", "db.t", mock(Split.class));
        SourceSplitEnumerator.Context<PaimonSourceSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        when(context.currentParallelism()).thenReturn(1);
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        IllegalStateException failure = new IllegalStateException("Failed to deliver B");
        AtomicBoolean failOnce = new AtomicBoolean(true);
        List<PaimonSourceSplit> delivered = new ArrayList<>();
        doAnswer(
                        invocation -> {
                            List<PaimonSourceSplit> splits = invocation.getArgument(1);
                            // Flink forwards the splits in a single assignment one at a time.
                            for (PaimonSourceSplit split : splits) {
                                if (split == second && failOnce.getAndSet(false)) {
                                    throw failure;
                                }
                                delivered.add(split);
                            }
                            return null;
                        })
                .when(context)
                .assignSplit(anyInt(), anyList());

        try (PaimonBatchSourceSplitEnumerator enumerator =
                new PaimonBatchSourceSplitEnumerator(
                        context,
                        new LinkedList<>(Arrays.asList(first, second)),
                        null,
                        Collections.emptyMap(),
                        2)) {
            enumerator.registerReader(0);
            assertSame(failure, assertThrows(IllegalStateException.class, enumerator::run));
            verify(context, never()).signalNoMoreSplits(anyInt());
            assertEquals(Collections.singletonList(first), delivered);
            assertEquals(
                    Collections.singletonList(second),
                    new ArrayList<>(enumerator.snapshotState(1L).getAssignedSplits()));

            enumerator.run();
            assertEquals(Arrays.asList(first, second), delivered);
            assertEquals(0, enumerator.currentUnassignedSplitSize());
            verify(context).signalNoMoreSplits(0);
        }
    }

    @ParameterizedTest
    @CsvSource({"1, false", "2, false", "1, true", "2, true"})
    void independentJvmPlansAssignEveryRowExactlyOnce(int parallelism, boolean reverseCompletion)
            throws Exception {
        Path warehouse = directory.resolve("warehouse");
        try (Catalog catalog = openCatalog(warehouse.toString())) {
            catalog.createDatabase("default", false);
            catalog.createTable(
                    Identifier.create("default", "split_assignment"),
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("part", DataTypes.INT())
                            .partitionKeys("part")
                            .option("bucket", "-1")
                            .option("file.format", "avro")
                            .option("manifest.target-file-size", "1 b")
                            .option("manifest.merge-min-count", "1000")
                            .build(),
                    false);
            FileStoreTable table =
                    (FileStoreTable)
                            catalog.getTable(Identifier.create("default", "split_assignment"));
            for (int batch = 0; batch < 4; batch++) {
                BatchWriteBuilder builder = table.newBatchWriteBuilder();
                try (BatchTableWrite writer = builder.newWrite();
                        BatchTableCommit commit = builder.newCommit()) {
                    for (int id = batch * 16; id < (batch + 1) * 16; id++) {
                        writer.write(GenericRow.of(id, id % 8));
                    }
                    commit.commit(writer.prepareCommit());
                }
            }
        }

        List<Properties> plans = new ArrayList<>();
        List<Integer> rows = new ArrayList<>();
        for (int reader = 0; reader < parallelism; reader++) {
            Path result = directory.resolve("reader-" + reader + ".properties");
            Path log = directory.resolve("reader-" + reader + ".log");
            Process process =
                    new ProcessBuilder(
                                    Paths.get(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty(
                                            "surefire.test.class.path",
                                            System.getProperty("java.class.path")),
                                    Planner.class.getName(),
                                    warehouse.toString(),
                                    Integer.toString(reader),
                                    result.toString(),
                                    Integer.toString(parallelism),
                                    Boolean.toString(
                                            reverseCompletion && reader == parallelism - 1))
                            .redirectErrorStream(true)
                            .redirectOutput(log.toFile())
                            .start();
            try {
                assertTrue(
                        process.waitFor(60, TimeUnit.SECONDS),
                        "Independent planner timed out: " + log);
                assertEquals(0, process.exitValue(), () -> readLog(log));
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    process.waitFor(10, TimeUnit.SECONDS);
                }
            }
            Properties plan = new Properties();
            try (InputStream input = Files.newInputStream(result)) {
                plan.load(input);
            }
            String assignedRows = (String) plan.remove("rows");
            assertFalse(assignedRows.isEmpty(), "Every reader must receive data");
            rows.addAll(
                    Arrays.stream(assignedRows.split(","))
                            .map(Integer::valueOf)
                            .collect(Collectors.toList()));
            assertTrue(plan.size() >= 8, "The fixture must produce several physical splits");
            plans.add(plan);
        }
        Collections.sort(rows);
        assertEquals(
                IntStream.range(0, 64).boxed().collect(Collectors.toList()),
                rows,
                "Independent readers must return every row exactly once");
        if (parallelism > 1) {
            assertEquals(
                    plans.get(0),
                    plans.get(1),
                    "Independent JVMs must agree on physical split identity and owner");
        }
    }

    private static String readLog(Path log) {
        try {
            return new String(Files.readAllBytes(log), java.nio.charset.StandardCharsets.UTF_8);
        } catch (Exception error) {
            return error.toString();
        }
    }

    private static Catalog openCatalog(String warehouse) {
        Options options = new Options();
        options.set("warehouse", warehouse);
        return CatalogFactory.createCatalog(CatalogContext.create(options));
    }

    /**
     * Completes submitted task pairs backwards; a final unpaired task runs when awaited. Paimon
     * 1.1.1's AbstractFileStoreScan uses ManifestReadThreadPool.randomlyExecuteSequentialReturn,
     * which retains submission order even when manifest tasks complete out of order. The real
     * SnapshotReaderImpl then groups files with insertion-ordered maps before generating splits.
     * This tests that concrete fixed-snapshot path, not arbitrary permutations of finished plans.
     */
    private static class ReversedCompletionExecutor extends ThreadPoolExecutor {
        private Runnable pending;
        private int reversedPairs;

        ReversedCompletionExecutor() {
            super(1, Integer.MAX_VALUE, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
        }

        @Override
        public void execute(Runnable task) {
            if (pending == null) {
                pending = task;
            } else {
                Runnable first = pending;
                pending = null;
                task.run();
                first.run();
                reversedPairs++;
            }
        }

        @Override
        protected <T> RunnableFuture<T> newTaskFor(Callable<T> task) {
            return new FutureTask<T>(task) {
                @Override
                public T get() throws InterruptedException, ExecutionException {
                    if (pending == this) {
                        pending = null;
                        run();
                    }
                    return super.get();
                }
            };
        }
    }

    /** A fresh JVM plans the same snapshot and runs the connector's real assignment path. */
    public static class Planner {
        public static void main(String[] args) throws Exception {
            int reader = Integer.parseInt(args[1]);
            int parallelism = Integer.parseInt(args[3]);
            ReversedCompletionExecutor reversed = null;
            if (Boolean.parseBoolean(args[4])) {
                // Only this short-lived child JVM is modified; the production scan is unchanged.
                reversed = new ReversedCompletionExecutor();
                try {
                    Field executor =
                            ManifestReadThreadPool.class.getDeclaredField("executorService");
                    executor.setAccessible(true);
                    executor.set(null, reversed);
                } catch (ReflectiveOperationException | RuntimeException failure) {
                    throw new IllegalStateException(
                            "This regression relies on Paimon 1.1.1 ManifestReadThreadPool.executorService. "
                                    + "When upgrading Paimon, review the manifest completion-order fixture "
                                    + "and adapt it to the new planner internals.",
                            failure);
                }
            }
            // DataFileMeta.hashCode includes the FileSource enum identity. Executors can
            // initialize that hash after different allocation histories; do not alter split IDs.
            for (int i = 0; i < reader * 64; i++) {
                System.identityHashCode(new Object());
            }
            FileSource.APPEND.hashCode();
            try (Catalog catalog = openCatalog(args[0])) {
                FileStoreTable table =
                        ((FileStoreTable)
                                        catalog.getTable(
                                                Identifier.create("default", "split_assignment")))
                                .copy(Collections.singletonMap("scan.snapshot-id", "4"));
                ReadBuilder readBuilder = table.newReadBuilder();
                Properties result = new Properties();
                List<PaimonSourceSplit> assigned = new ArrayList<>();
                SourceSplitEnumerator.Context<PaimonSourceSplit> context =
                        mock(SourceSplitEnumerator.Context.class);
                when(context.currentParallelism()).thenReturn(parallelism);
                // Spark's ParallelEnumeratorContext registers only this partition's reader.
                when(context.registeredReaders()).thenReturn(Collections.singleton(reader));
                doAnswer(
                                invocation -> {
                                    int owner = invocation.getArgument(0);
                                    assertEquals(reader, owner);
                                    List<PaimonSourceSplit> splits = invocation.getArgument(1);
                                    assigned.addAll(splits);
                                    return null;
                                })
                        .when(context)
                        .assignSplit(anyInt(), anyList());

                try (PaimonBatchSourceSplitEnumerator enumerator =
                        new PaimonBatchSourceSplitEnumerator(
                                context,
                                new LinkedList<>(),
                                null,
                                Collections.singletonMap("default.split_assignment", readBuilder),
                                1)) {
                    enumerator.open();
                    enumerator.registerReader(reader);
                    enumerator.run();
                    // Include splits belonging to other readers so each JVM reports its full plan.
                    List<PaimonSourceSplit> planned = new ArrayList<>(assigned);
                    planned.addAll(enumerator.snapshotState(1L).getAssignedSplits());
                    for (PaimonSourceSplit split : planned) {
                        DataSplit dataSplit = (DataSplit) split.getSplit();
                        String physicalKey =
                                dataSplit.bucketPath()
                                        + "/"
                                        + dataSplit.dataFiles().stream()
                                                .map(file -> file.fileName())
                                                .sorted()
                                                .collect(Collectors.joining(","));
                        int owner =
                                AbstractSplitEnumerator.getSplitOwner(split.splitId(), parallelism);
                        assertEquals(owner == reader, assigned.contains(split));
                        assertEquals(
                                null,
                                result.put(physicalKey, split.splitId() + ":" + owner),
                                "Duplicate physical split: " + physicalKey);
                    }
                }
                if (reversed != null) {
                    assertTrue(
                            reversed.reversedPairs > 0, "Fixture must reverse real manifest reads");
                }
                List<Integer> rows = new ArrayList<>();
                for (PaimonSourceSplit split : assigned) {
                    try (RecordReader<InternalRow> input =
                                    readBuilder.newRead().createReader(split.getSplit());
                            RecordReaderIterator<InternalRow> iterator =
                                    new RecordReaderIterator<>(input)) {
                        while (iterator.hasNext()) {
                            rows.add(iterator.next().getInt(0));
                        }
                    }
                }
                result.setProperty(
                        "rows",
                        rows.stream().map(String::valueOf).collect(Collectors.joining(",")));
                try (OutputStream output = Files.newOutputStream(Paths.get(args[2]))) {
                    result.store(output, "Fixed snapshot 4, independently planned in this JVM");
                }
            }
        }
    }
}
