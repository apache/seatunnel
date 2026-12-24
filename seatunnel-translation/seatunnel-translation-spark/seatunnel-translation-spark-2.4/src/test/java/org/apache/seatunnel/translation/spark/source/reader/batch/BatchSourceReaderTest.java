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

package org.apache.seatunnel.translation.spark.source.reader.batch;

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
import org.apache.seatunnel.translation.spark.source.partition.batch.BatchPartition;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.sources.v2.reader.InputPartition;
import org.apache.spark.sql.sources.v2.reader.InputPartitionReader;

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

class BatchSourceReaderTest {

    @Test
    void shouldEnumerateOnceOnDriverAndReadAllAssignedSplits() throws Exception {
        List<String> splitIds = Arrays.asList("s0", "s1", "s2");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);
        MultiTableManager multiTableManager = multiTableManager();
        BatchSourceReader sourceReader =
                new BatchSourceReader(
                        source,
                        "spark24-driver-enum",
                        4,
                        Collections.emptyMap(),
                        multiTableManager);

        List<InputPartition<InternalRow>> partitions = sourceReader.planInputPartitions();
        List<InputPartition<InternalRow>> secondCall = sourceReader.planInputPartitions();

        Assertions.assertSame(partitions, secondCall);
        Assertions.assertEquals(1, source.enumeratorCreationCount());
        Assertions.assertEquals(3, partitions.size());

        List<String> rows = new ArrayList<>();
        for (InputPartition<InternalRow> partition : partitions) {
            InputPartitionReader<InternalRow> reader = partition.createPartitionReader();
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
        }

        Collections.sort(rows);
        Assertions.assertEquals(splitIds, rows);
        Assertions.assertEquals(1, source.enumeratorCreationCount());
    }

    @Test
    void shouldKeepExecutorEnumerationForUnboundedSource() {
        RotatingSplitSource source =
                new RotatingSplitSource(Boundedness.UNBOUNDED, Collections.singletonList("s0"));
        BatchSourceReader sourceReader =
                new BatchSourceReader(
                        source,
                        "spark24-unbounded",
                        3,
                        Collections.emptyMap(),
                        multiTableManager());

        List<InputPartition<InternalRow>> partitions = sourceReader.planInputPartitions();

        Assertions.assertEquals(3, partitions.size());
        Assertions.assertEquals(0, source.enumeratorCreationCount());
        for (InputPartition<InternalRow> partition : partitions) {
            Assertions.assertNull(((BatchPartition) partition).getAssignedSplits());
        }
    }

    @Test
    void shouldReadBoundedSourceEndToEndThroughSpark24Session() {
        List<String> splitIds = Arrays.asList("sp24-0", "sp24-1", "sp24-2", "sp24-3");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);

        SparkSession spark =
                SparkSession.builder()
                        .master("local[4]")
                        .appName("BatchSourceReaderDriverEnumerationTest")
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
                values.add(row.getString(2));
            }
            Collections.sort(values);
            Assertions.assertEquals(splitIds, values);
            Assertions.assertEquals(1, source.enumeratorCreationCount());
        } finally {
            spark.stop();
        }
    }

    @Test
    void shouldFailSpark24JobWhenReaderThrowsErrorAfterEmittingRow() {
        List<String> splitIds = Arrays.asList("sp24-ok", "ERROR:missing-class", "sp24-after");
        RotatingSplitSource source = new RotatingSplitSource(Boundedness.BOUNDED, splitIds);

        SparkSession spark =
                SparkSession.builder()
                        .master("local[1]")
                        .appName("BatchSourceReaderFatalErrorTest")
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
                new RotatingSplitSource(Boundedness.BOUNDED, Collections.singletonList("s0"), true);
        BatchSourceReader sourceReader =
                new BatchSourceReader(
                        source,
                        "spark24-open-fail",
                        1,
                        Collections.emptyMap(),
                        multiTableManager());

        List<InputPartition<InternalRow>> partitions = sourceReader.planInputPartitions();
        Assertions.assertEquals(1, partitions.size());

        InputPartitionReader<InternalRow> reader = partitions.get(0).createPartitionReader();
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
                new DelayedDiscoveryBoundedSource("initial24-0", "recovered24-1");
        try {
            BatchSourceReader sourceReader =
                    new BatchSourceReader(
                            source,
                            "spark24-delayed-discovery",
                            2,
                            Collections.emptyMap(),
                            multiTableManager());

            List<InputPartition<InternalRow>> planned = sourceReader.planInputPartitions();
            Assertions.assertEquals(2, planned.size());
            for (InputPartition<InternalRow> partition : planned) {
                Assertions.assertNull(((BatchPartition) partition).getAssignedSplits());
            }
            Assertions.assertEquals(
                    0,
                    DelayedDiscoveryBoundedSource.DELAYED_DISCOVERIES.get(source.sourceId).get());

            SparkSession spark =
                    SparkSession.builder()
                            .master("local[2]")
                            .appName("BatchSourceReaderDelayedDiscoveryTest")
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
                Assertions.assertEquals(Arrays.asList("initial24-0", "recovered24-1"), values);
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
    void shouldEnumerateBoundedSocketSourceOnceOnDriverInSpark24() throws Exception {
        try (ServerSocket serverSocket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            Thread serverThread =
                    new Thread(
                            () -> {
                                try (Socket client = serverSocket.accept();
                                        OutputStream outputStream = client.getOutputStream()) {
                                    outputStream.write(
                                            "socket24-batch-row\n"
                                                    .getBytes(StandardCharsets.UTF_8));
                                    outputStream.flush();
                                } catch (IOException ignored) {
                                    // Test assertions verify client read results.
                                }
                            },
                            "socket24-batch-test-server");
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
                                .appName("BatchSourceReaderSocketSingleEnumerationTest")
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
                            Collections.singletonList("socket24-batch-row"), values);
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

    private static MultiTableManager multiTableManager() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        return new MultiTableManager(
                new CatalogTable[] {CatalogTableUtil.getCatalogTable("batch24_test", rowType)});
    }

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
                    CatalogTableUtil.getCatalogTable("batch24_test", rowType));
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
            return "rotating-batch24-source";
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
                    CatalogTableUtil.getCatalogTable("batch24_test", rowType));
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
                                                new Thread(runnable, "delayed-split24-discovery");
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
            return "delayed-discovery-batch24-source";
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
