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
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonSplitAssignmentTest {
    @TempDir private Path directory;

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void independentJvmPlansAssignEveryRowExactlyOnce(int parallelism) throws Exception {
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
                            .build(),
                    false);
            FileStoreTable table =
                    (FileStoreTable)
                            catalog.getTable(Identifier.create("default", "split_assignment"));
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite writer = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int id = 0; id < 64; id++) {
                    writer.write(GenericRow.of(id, id % 8));
                }
                commit.commit(writer.prepareCommit());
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
                                    Integer.toString(parallelism))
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

    /** A fresh JVM plans the same snapshot and runs the connector's real assignment path. */
    public static class Planner {
        public static void main(String[] args) throws Exception {
            int reader = Integer.parseInt(args[1]);
            int parallelism = Integer.parseInt(args[3]);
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
                                .copy(Collections.singletonMap("scan.snapshot-id", "1"));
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
                    result.store(output, "Fixed snapshot 1, independently planned in this JVM");
                }
            }
        }
    }
}
