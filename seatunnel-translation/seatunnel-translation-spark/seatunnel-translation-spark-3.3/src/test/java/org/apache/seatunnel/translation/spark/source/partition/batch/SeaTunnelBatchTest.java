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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.serialization.Serializer;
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
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.SerializationUtils;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplit;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitEnumeratorState;
import org.apache.seatunnel.connectors.seatunnel.socket.config.SocketCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.socket.source.SocketSource;
import org.apache.seatunnel.translation.spark.execution.MultiTableManager;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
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

    @Test
    void shouldFailSparkJobWhenReaderThrowsErrorAfterEmittingRow() {
        List<String> splitIds = Arrays.asList("sp-ok", "ERROR:missing-class", "sp-after");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);

        SparkSession spark =
                SparkSession.builder()
                        .master("local[1]")
                        .appName("SeaTunnelBatchFatalReaderErrorTest")
                        .getOrCreate();
        try {
            Assertions.assertThrows(
                    Exception.class,
                    () ->
                            spark.read()
                                    .format(SeaTunnelSource.class.getSimpleName())
                                    .option(
                                            Constants.SOURCE_SERIALIZATION,
                                            SerializationUtils.objectToString(source))
                                    .option(EnvCommonOptions.PARALLELISM.key(), "1")
                                    .load()
                                    .collectAsList());
        } finally {
            spark.stop();
        }
    }

    @Test
    void shouldCloseReaderOnceWhenReaderOpenFails() throws Exception {
        RotatingSplitSource source =
                new RotatingSplitSource(
                        Boundedness.BOUNDED, Collections.singletonList("sp-0"), true);
        MultiTableManager multiTableManager = multiTableManager();
        SeaTunnelBatch batch =
                new SeaTunnelBatch(
                        source, 1, "spark33-open-fail", Collections.emptyMap(), multiTableManager);

        InputPartition[] partitions = batch.planInputPartitions();
        Assertions.assertEquals(1, partitions.length);

        PartitionReader<InternalRow> reader =
                batch.createReaderFactory().createReader(partitions[0]);
        try {
            Assertions.assertThrows(RuntimeException.class, reader::next);
        } finally {
            reader.close();
        }
        Assertions.assertEquals(1, source.readerCloseCount());
    }

    @Test
    void shouldFallbackToExecutorEnumerationWhenBoundedEnumeratorDiscoversSplitsAsynchronously() {
        DelayedDiscoveryBoundedSource source =
                new DelayedDiscoveryBoundedSource("initial-0", "recovered-1");
        try {
            MultiTableManager multiTableManager = multiTableManager();
            SeaTunnelBatch batch =
                    new SeaTunnelBatch(
                            source,
                            2,
                            "spark33-delayed-discovery",
                            Collections.emptyMap(),
                            multiTableManager);

            InputPartition[] planned = batch.planInputPartitions();
            Assertions.assertEquals(2, planned.length);
            for (InputPartition partition : planned) {
                Assertions.assertNull(
                        ((SeaTunnelBatchInputPartition) partition).getAssignedSplits());
            }
            Assertions.assertEquals(
                    0,
                    DelayedDiscoveryBoundedSource.DELAYED_DISCOVERIES.get(source.sourceId).get());

            SparkSession spark =
                    SparkSession.builder()
                            .master("local[2]")
                            .appName("SeaTunnelBatchDelayedDiscoveryTest")
                            .getOrCreate();
            try {
                List<Row> rows =
                        spark.read()
                                .format(SeaTunnelSource.class.getSimpleName())
                                .option(
                                        Constants.SOURCE_SERIALIZATION,
                                        SerializationUtils.objectToString(source))
                                .option(EnvCommonOptions.PARALLELISM.key(), "2")
                                .load()
                                .collectAsList();

                List<String> values = new ArrayList<>(rows.size());
                for (Row row : rows) {
                    values.add(row.getString(2));
                }
                Collections.sort(values);
                Assertions.assertEquals(Arrays.asList("initial-0", "recovered-1"), values);
                Assertions.assertEquals(
                        2,
                        DelayedDiscoveryBoundedSource.DELAYED_DISCOVERIES
                                .get(source.sourceId)
                                .get());
            } finally {
                spark.stop();
            }
        } finally {
            DelayedDiscoveryBoundedSource.READER_OPENED.remove(source.sourceId);
            DelayedDiscoveryBoundedSource.DELAYED_DISCOVERIES.remove(source.sourceId);
        }
    }

    @Test
    void shouldEnumerateBoundedSocketSourceOnceOnDriverInSpark33() throws Exception {
        try (ServerSocket serverSocket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread serverThread =
                    new Thread(
                            () -> {
                                try (Socket client = serverSocket.accept();
                                        OutputStream outputStream = client.getOutputStream()) {
                                    outputStream.write(
                                            "socket33-batch-row\n"
                                                    .getBytes(StandardCharsets.UTF_8));
                                    outputStream.flush();
                                } catch (IOException ignored) {
                                    // Test assertions verify client read results.
                                }
                            },
                            "socket33-batch-test-server");
            serverThread.setDaemon(true);
            serverThread.start();

            CountingSocketSource source =
                    new CountingSocketSource(
                            serverSocket.getInetAddress().getHostAddress(),
                            serverSocket.getLocalPort());
            try {
                SparkSession spark =
                        SparkSession.builder()
                                .master("local[1]")
                                .appName("SeaTunnelBatchSocketSingleEnumerationTest")
                                .getOrCreate();
                try {
                    List<Row> rows =
                            spark.read()
                                    .format(SeaTunnelSource.class.getSimpleName())
                                    .option(
                                            Constants.SOURCE_SERIALIZATION,
                                            SerializationUtils.objectToString(source))
                                    .option(EnvCommonOptions.PARALLELISM.key(), "1")
                                    .load()
                                    .collectAsList();

                    List<String> values = new ArrayList<>(rows.size());
                    for (Row row : rows) {
                        values.add(row.getString(2));
                    }
                    Assertions.assertEquals(
                            Collections.singletonList("socket33-batch-row"), values);
                    Assertions.assertEquals(1, source.enumeratorCreationCount());
                } finally {
                    spark.stop();
                }
            } finally {
                CountingSocketSource.ENUMERATOR_CREATIONS.remove(source.sourceId);
            }
            serverThread.join(5000L);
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
        private static final Map<String, AtomicInteger> READER_CLOSES = new ConcurrentHashMap<>();

        private final String sourceId = UUID.randomUUID().toString();
        private final Boundedness boundedness;
        private final List<String> splitIds;
        private final boolean failOnOpen;

        private RotatingSplitSource(Boundedness boundedness, List<String> splitIds) {
            this(boundedness, splitIds, false);
        }

        private RotatingSplitSource(
                Boundedness boundedness, List<String> splitIds, boolean failOnOpen) {
            this.boundedness = boundedness;
            this.splitIds = new ArrayList<>(splitIds);
            this.failOnOpen = failOnOpen;
            ENUMERATOR_CREATIONS.put(sourceId, new AtomicInteger());
            READER_CLOSES.put(sourceId, new AtomicInteger());
        }

        private int enumeratorCreationCount() {
            return ENUMERATOR_CREATIONS.get(sourceId).get();
        }

        private int readerCloseCount() {
            return READER_CLOSES.get(sourceId).get();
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
                public void open() throws Exception {
                    if (failOnOpen) {
                        throw new IOException("simulated partial reader open failure");
                    }
                }

                @Override
                public void close() {
                    READER_CLOSES.get(sourceId).incrementAndGet();
                }

                @Override
                public void pollNext(Collector<SeaTunnelRow> output) {
                    SimpleSplit split = splits.poll();
                    if (split != null) {
                        if (split.splitId().startsWith("ERROR:")) {
                            throw new NoClassDefFoundError(split.splitId());
                        }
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

    private static final class DelayedDiscoveryBoundedSource
            implements SeaTunnelSource<SeaTunnelRow, SimpleSplit, Integer> {

        private static final Map<String, CountDownLatch> READER_OPENED = new ConcurrentHashMap<>();
        private static final Map<String, AtomicInteger> DELAYED_DISCOVERIES =
                new ConcurrentHashMap<>();

        private final String sourceId = UUID.randomUUID().toString();
        private final String initialSplitId;
        private final String delayedSplitId;

        private DelayedDiscoveryBoundedSource(String initialSplitId, String delayedSplitId) {
            this.initialSplitId = initialSplitId;
            this.delayedSplitId = delayedSplitId;
            READER_OPENED.put(sourceId, new CountDownLatch(1));
            DELAYED_DISCOVERIES.put(sourceId, new AtomicInteger());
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
            return Boundedness.BOUNDED;
        }

        @Override
        public SourceReader<SeaTunnelRow, SimpleSplit> createReader(
                SourceReader.Context readerContext) {
            return new SourceReader<SeaTunnelRow, SimpleSplit>() {
                private final Queue<SimpleSplit> splits = new ConcurrentLinkedQueue<>();
                private volatile boolean noMoreSplits;

                @Override
                public void open() {
                    CountDownLatch latch = READER_OPENED.get(sourceId);
                    if (latch != null) {
                        latch.countDown();
                    }
                }

                @Override
                public void close() {}

                @Override
                public void pollNext(Collector<SeaTunnelRow> output) {
                    SimpleSplit split = splits.poll();
                    if (split != null) {
                        output.collect(new SeaTunnelRow(new Object[] {split.splitId()}));
                        return;
                    }
                    if (noMoreSplits && splits.isEmpty()) {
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
            return new SourceSplitEnumerator<SimpleSplit, Integer>() {
                private final AtomicBoolean closed = new AtomicBoolean();
                private ExecutorService discoveryExecutor;

                @Override
                public void open() {
                    discoveryExecutor =
                            Executors.newSingleThreadExecutor(
                                    runnable -> {
                                        Thread thread =
                                                new Thread(runnable, "delayed-split-discovery");
                                        thread.setDaemon(true);
                                        return thread;
                                    });
                }

                @Override
                public void run() {
                    int parallelism = enumeratorContext.currentParallelism();
                    enumeratorContext.assignSplit(0 % parallelism, new SimpleSplit(initialSplitId));
                    discoveryExecutor.execute(
                            () -> {
                                CountDownLatch latch = READER_OPENED.get(sourceId);
                                if (latch != null) {
                                    try {
                                        latch.await();
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                                if (closed.get()) {
                                    return;
                                }
                                DELAYED_DISCOVERIES.get(sourceId).incrementAndGet();
                                enumeratorContext.assignSplit(
                                        1 % parallelism, new SimpleSplit(delayedSplitId));
                                for (int subtaskId = 0; subtaskId < parallelism; subtaskId++) {
                                    enumeratorContext.signalNoMoreSplits(subtaskId);
                                }
                            });
                }

                @Override
                public void close() {
                    closed.set(true);
                    if (discoveryExecutor != null) {
                        discoveryExecutor.shutdownNow();
                    }
                }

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
            return "delayed-discovery-batch-source";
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

    private static final class CountingSocketSource
            implements SeaTunnelSource<SeaTunnelRow, SingleSplit, SingleSplitEnumeratorState> {

        private static final long serialVersionUID = 1L;
        private static final Map<String, AtomicInteger> ENUMERATOR_CREATIONS =
                new ConcurrentHashMap<>();

        private final String sourceId = UUID.randomUUID().toString();
        private final SocketSource delegate;

        private CountingSocketSource(String host, int port) {
            Map<String, Object> config = new HashMap<>();
            config.put(SocketCommonOptions.HOST.key(), host);
            config.put(SocketCommonOptions.PORT.key(), port);
            this.delegate = new SocketSource(ReadonlyConfig.fromMap(config));
            JobContext jobContext = new JobContext();
            jobContext.setJobMode(JobMode.BATCH);
            this.delegate.setJobContext(jobContext);
            ENUMERATOR_CREATIONS.put(sourceId, new AtomicInteger());
        }

        private int enumeratorCreationCount() {
            return ENUMERATOR_CREATIONS.get(sourceId).get();
        }

        @Override
        public Boundedness getBoundedness() {
            return delegate.getBoundedness();
        }

        @Override
        public String getPluginName() {
            return delegate.getPluginName();
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return delegate.getProducedCatalogTables();
        }

        @Override
        public Serializer<SingleSplit> getSplitSerializer() {
            return delegate.getSplitSerializer();
        }

        @Override
        public Serializer<SingleSplitEnumeratorState> getEnumeratorStateSerializer() {
            return delegate.getEnumeratorStateSerializer();
        }

        @Override
        public SourceReader<SeaTunnelRow, SingleSplit> createReader(
                SourceReader.Context readerContext) throws Exception {
            return delegate.createReader(readerContext);
        }

        @Override
        public SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> createEnumerator(
                SourceSplitEnumerator.Context<SingleSplit> enumeratorContext) throws Exception {
            ENUMERATOR_CREATIONS.get(sourceId).incrementAndGet();
            return delegate.createEnumerator(enumeratorContext);
        }

        @Override
        public SourceSplitEnumerator<SingleSplit, SingleSplitEnumeratorState> restoreEnumerator(
                SourceSplitEnumerator.Context<SingleSplit> enumeratorContext,
                SingleSplitEnumeratorState checkpointState)
                throws Exception {
            ENUMERATOR_CREATIONS.get(sourceId).incrementAndGet();
            return delegate.restoreEnumerator(enumeratorContext, checkpointState);
        }
    }
}
