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

package org.apache.seatunnel.translation.spark.source.partition.batch;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.Constants;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

class SeaTunnelBatchTest {

    @Test
    void shouldEnumerateOnceOnDriverAndAvoidDuplicateOrMissedSplitsOnNonDeterministicDiscovery()
            throws Exception {
        List<String> splitIds = Arrays.asList("split-0", "split-1", "split-2", "split-3");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);
        MultiTableManager multiTableManager = multiTableManager();
        SeaTunnelBatch batch =
                new SeaTunnelBatch(
                        source,
                        4,
                        "spark33-driver-enum",
                        Collections.emptyMap(),
                        multiTableManager);

        InputPartition[] partitions = batch.planInputPartitions();
        InputPartition[] secondCall = batch.planInputPartitions();

        Assertions.assertSame(partitions, secondCall);
        Assertions.assertEquals(1, source.enumeratorCreationCount());
        Assertions.assertEquals(4, partitions.length);

        PartitionReaderFactory readerFactory = batch.createReaderFactory();
        List<String> allRows = new ArrayList<>();
        for (InputPartition partition : partitions) {
            allRows.addAll(readPartition(readerFactory, partition, multiTableManager));
        }

        // Retrying a single partition must replay the exact same driver-assigned splits.
        List<String> retriedPartitionRows =
                readPartition(readerFactory, partitions[0], multiTableManager);
        Assertions.assertEquals(Collections.singletonList(allRows.get(0)), retriedPartitionRows);

        Collections.sort(allRows);
        Assertions.assertEquals(splitIds, allRows);
        Assertions.assertEquals(1, source.enumeratorCreationCount());
    }

    @Test
    void shouldReturnEmptyPartitionsForEmptyBoundedSource() {
        RotatingSplitSource source =
                new RotatingSplitSource(Boundedness.BOUNDED, Collections.emptyList());
        SeaTunnelBatch batch =
                new SeaTunnelBatch(
                        source, 3, "spark33-empty", Collections.emptyMap(), multiTableManager());

        InputPartition[] partitions = batch.planInputPartitions();

        Assertions.assertEquals(0, partitions.length);
        Assertions.assertEquals(1, source.enumeratorCreationCount());
    }

    @Test
    void shouldKeepExecutorEnumerationForUnboundedSource() {
        RotatingSplitSource source =
                new RotatingSplitSource(Boundedness.UNBOUNDED, Arrays.asList("split-0", "split-1"));
        SeaTunnelBatch batch =
                new SeaTunnelBatch(
                        source,
                        3,
                        "spark33-unbounded",
                        Collections.emptyMap(),
                        multiTableManager());

        InputPartition[] partitions = batch.planInputPartitions();

        Assertions.assertEquals(3, partitions.length);
        Assertions.assertEquals(0, source.enumeratorCreationCount());
        for (InputPartition partition : partitions) {
            Assertions.assertNull(((SeaTunnelBatchInputPartition) partition).getAssignedSplits());
        }
    }

    @Test
    void shouldReadBoundedSourceEndToEndThroughSparkSession() {
        List<String> splitIds = Arrays.asList("sp-0", "sp-1", "sp-2", "sp-3", "sp-4");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);
        RotatingSplitSource emptySource =
                new RotatingSplitSource(Boundedness.BOUNDED, Collections.emptyList());

        SparkSession spark =
                SparkSession.builder()
                        .master("local[4]")
                        .appName("SeaTunnelBatchDriverEnumerationTest")
                        .getOrCreate();
        try {
            List<Row> rows =
                    spark.read()
                            .format(SeaTunnelSource.class.getSimpleName())
                            .option(
                                    Constants.SOURCE_SERIALIZATION,
                                    SerializationUtils.objectToString(source))
                            .option(EnvCommonOptions.PARALLELISM.key(), "4")
                            .load()
                            .collectAsList();

            List<String> values = new ArrayList<>(rows.size());
            for (Row row : rows) {
                // Index 0 is rowKind, index 1 is tableId, index 2 is the first user column.
                values.add(row.getString(2));
            }
            Collections.sort(values);
            Assertions.assertEquals(splitIds, values);
            Assertions.assertEquals(1, source.enumeratorCreationCount());

            List<Row> emptyRows =
                    spark.read()
                            .format(SeaTunnelSource.class.getSimpleName())
                            .option(
                                    Constants.SOURCE_SERIALIZATION,
                                    SerializationUtils.objectToString(emptySource))
                            .option(EnvCommonOptions.PARALLELISM.key(), "3")
                            .load()
                            .collectAsList();
            Assertions.assertTrue(emptyRows.isEmpty());
            Assertions.assertEquals(1, emptySource.enumeratorCreationCount());
        } finally {
            spark.stop();
        }
    }

    private static List<String> readPartition(
            PartitionReaderFactory readerFactory,
            InputPartition partition,
            MultiTableManager multiTableManager)
            throws Exception {
        List<String> rows = new ArrayList<>();
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        try {
            Assertions.assertTimeoutPreemptively(
                    Duration.ofSeconds(15),
                    () -> {
                        while (reader.next()) {
                            InternalRow row = reader.get();
                            if (row != null) {
                                rows.add((String) multiTableManager.reconvert(row).getField(0));
                            }
                        }
                    });
        } finally {
            reader.close();
        }
        return rows;
    }

    private static MultiTableManager multiTableManager() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        return new MultiTableManager(
                new CatalogTable[] {CatalogTableUtil.getCatalogTable("batch_test", rowType)});
    }

    /**
     * Rotates split order on every enumerator creation to catch executor-side re-enumeration bugs
     * where different subtasks observe different split orderings.
     */
    private static final class RotatingSplitSource
            implements SeaTunnelSource<SeaTunnelRow, SimpleSplit, Integer> {

        private static final Map<String, AtomicInteger> ENUMERATOR_CREATIONS =
                new ConcurrentHashMap<>();

        private final String sourceId = UUID.randomUUID().toString();
        private final Boundedness boundedness;
        private final List<String> splitIds;

        private RotatingSplitSource(Boundedness boundedness, List<String> splitIds) {
            this.boundedness = boundedness;
            this.splitIds = new ArrayList<>(splitIds);
            ENUMERATOR_CREATIONS.put(sourceId, new AtomicInteger());
        }

        private int enumeratorCreationCount() {
            return ENUMERATOR_CREATIONS.get(sourceId).get();
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            SeaTunnelRowType rowType =
                    new SeaTunnelRowType(
                            new String[] {"value"},
                            new SeaTunnelDataType[] {BasicType.STRING_TYPE});
            return Collections.singletonList(
                    CatalogTableUtil.getCatalogTable("batch_test", rowType));
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
        }

        @Override
        public SourceReader<SeaTunnelRow, SimpleSplit> createReader(
                SourceReader.Context readerContext) {
            return new SourceReader<SeaTunnelRow, SimpleSplit>() {
                private final Queue<SimpleSplit> splits = new ArrayDeque<>();
                private boolean noMoreSplits;

                @Override
                public void open() {}

                @Override
                public void close() {}

                @Override
                public void pollNext(Collector<SeaTunnelRow> output) {
                    SimpleSplit split = splits.poll();
                    if (split != null) {
                        output.collect(new SeaTunnelRow(new Object[] {split.splitId()}));
                        return;
                    }
                    if (noMoreSplits) {
                        readerContext.signalNoMoreElement();
                    }
                }

                @Override
                public List<SimpleSplit> snapshotState(long checkpointId) {
                    return new ArrayList<>(splits);
                }

                @Override
                public void addSplits(List<SimpleSplit> assigned) {
                    splits.addAll(assigned);
                }

                @Override
                public void handleNoMoreSplits() {
                    noMoreSplits = true;
                }

                @Override
                public void notifyCheckpointComplete(long checkpointId) {}
            };
        }

        @Override
        public SourceSplitEnumerator<SimpleSplit, Integer> createEnumerator(
                SourceSplitEnumerator.Context<SimpleSplit> enumeratorContext) {
            int generation = ENUMERATOR_CREATIONS.get(sourceId).getAndIncrement();
            return new SourceSplitEnumerator<SimpleSplit, Integer>() {
                @Override
                public void open() {}

                @Override
                public void run() {
                    List<String> rotated = new ArrayList<>(splitIds);
                    if (!rotated.isEmpty()) {
                        Collections.rotate(rotated, generation);
                    }
                    int parallelism = enumeratorContext.currentParallelism();
                    for (int i = 0; i < rotated.size(); i++) {
                        enumeratorContext.assignSplit(
                                i % parallelism, new SimpleSplit(rotated.get(i)));
                    }
                    for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                        enumeratorContext.signalNoMoreSplits(subtaskId);
                    }
                }

                @Override
                public void close() {}

                @Override
                public void addSplitsBack(List<SimpleSplit> splits, int subtaskId) {}

                @Override
                public int currentUnassignedSplitSize() {
                    return 0;
                }

                @Override
                public void handleSplitRequest(int subtaskId) {}

                @Override
                public void registerReader(int subtaskId) {}

                @Override
                public Integer snapshotState(long checkpointId) {
                    return 0;
                }

                @Override
                public void notifyCheckpointComplete(long checkpointId) {}
            };
        }

        @Override
        public SourceSplitEnumerator<SimpleSplit, Integer> restoreEnumerator(
                SourceSplitEnumerator.Context<SimpleSplit> enumeratorContext,
                Integer checkpointState) {
            return createEnumerator(enumeratorContext);
        }

        @Override
        public String getPluginName() {
            return "rotating-batch-source";
        }
    }

    private static final class SimpleSplit implements SourceSplit {
        private static final long serialVersionUID = 1L;
        private final String id;

        private SimpleSplit(String id) {
            this.id = id;
        }

        @Override
        public String splitId() {
            return id;
        }
    }
}
