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

package org.apache.seatunnel.connectors.seatunnel.pulsar.source.reader;

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarClientConfig;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarConfigUtil;
import org.apache.seatunnel.connectors.seatunnel.pulsar.config.PulsarConsumerConfig;
import org.apache.seatunnel.connectors.seatunnel.pulsar.exception.PulsarConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.pulsar.exception.PulsarConnectorException;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.PulsarConsumerMetadata;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.cursor.start.StartCursor;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.cursor.stop.StopCursor;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.discoverer.TopicListDiscoverer;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.enumerator.topic.TopicPartition;
import org.apache.seatunnel.connectors.seatunnel.pulsar.source.split.PulsarPartitionSplit;

import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

class PulsarSourceReaderRestoreTest {

    @Test
    void shouldFallbackToSingleTableMetadataForLegacySplitWithoutOverridingRowTableId()
            throws Exception {
        TablePath tablePath = TablePath.of("db.orders");
        TestingPulsarSourceReader reader =
                new TestingPulsarSourceReader(
                        new TestingReaderContext(),
                        Collections.singletonMap(
                                tablePath,
                                createMetadata(
                                        tablePath, new TableIdAwareDeserializationSchema())));

        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        null);
        reader.addSplits(Collections.singletonList(split));

        reader.handover.produce(
                new RecordWithSplitId(
                        testingMessage(
                                "value".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                        split.splitId()));

        TestingCollector collector = new TestingCollector();
        reader.pollNext(collector);

        Assertions.assertEquals(1, collector.records.size());
        Assertions.assertEquals("deserializer.table", collector.records.get(0).getTableId());
    }

    @Test
    void shouldRejectLegacySplitRestoreForMultiTableReader() {
        TablePath ordersPath = TablePath.of("db.orders");
        TablePath usersPath = TablePath.of("db.users");
        Map<TablePath, PulsarConsumerMetadata> metadataMap = new LinkedHashMap<>();
        metadataMap.put(ordersPath, createMetadata(ordersPath));
        metadataMap.put(usersPath, createMetadata(usersPath));

        TestingPulsarSourceReader reader =
                new TestingPulsarSourceReader(new TestingReaderContext(), metadataMap);
        PulsarPartitionSplit legacySplit =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        null);

        Assertions.assertThrows(
                PulsarConnectorException.class,
                () -> reader.addSplits(Collections.singletonList(legacySplit)));
    }

    @Test
    void shouldInjectTableIdForMultiTableRouting() throws Exception {
        TablePath ordersPath = TablePath.of("db.orders");
        TablePath usersPath = TablePath.of("db.users");
        Map<TablePath, PulsarConsumerMetadata> metadataMap = new LinkedHashMap<>();
        metadataMap.put(ordersPath, createMetadata(ordersPath));
        metadataMap.put(usersPath, createMetadata(usersPath));

        TestingPulsarSourceReader reader =
                new TestingPulsarSourceReader(new TestingReaderContext(), metadataMap);
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        ordersPath);
        reader.addSplits(Collections.singletonList(split));

        reader.handover.produce(
                new RecordWithSplitId(
                        testingMessage(
                                "value".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                        split.splitId()));

        TestingCollector collector = new TestingCollector();
        reader.pollNext(collector);

        Assertions.assertEquals(1, collector.records.size());
        Assertions.assertEquals(ordersPath.toString(), collector.records.get(0).getTableId());
    }

    @Test
    void shouldInjectConfiguredTableIdForSingleTableTablesConfigs() throws Exception {
        TablePath tablePath = TablePath.of("db.orders");
        TestingPulsarSourceReader reader =
                new TestingPulsarSourceReader(
                        new TestingReaderContext(),
                        Collections.singletonMap(
                                tablePath,
                                createMetadata(tablePath, new TableIdAwareDeserializationSchema())),
                        true);
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        tablePath);
        reader.addSplits(Collections.singletonList(split));

        reader.handover.produce(
                new RecordWithSplitId(
                        testingMessage(
                                "value".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                        split.splitId()));

        TestingCollector collector = new TestingCollector();
        reader.pollNext(collector);

        Assertions.assertEquals(1, collector.records.size());
        Assertions.assertEquals(tablePath.toString(), collector.records.get(0).getTableId());
    }

    @Test
    void shouldDrainBufferedRecordsBeforeSignalingNoMoreElements() throws Exception {
        TablePath ordersPath = TablePath.of("db.orders");
        TablePath usersPath = TablePath.of("db.users");
        Map<TablePath, PulsarConsumerMetadata> metadataMap = new LinkedHashMap<>();
        metadataMap.put(ordersPath, createMetadata(ordersPath));
        metadataMap.put(usersPath, createMetadata(usersPath));

        TestingReaderContext context = new TestingReaderContext();
        TestingPulsarSourceReader reader = new TestingPulsarSourceReader(context, metadataMap);
        PulsarPartitionSplit ordersSplit =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        ordersPath);
        PulsarPartitionSplit usersSplit =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/users", 0),
                        StopCursor.never(),
                        null,
                        usersPath);
        reader.addSplits(Arrays.asList(ordersSplit, usersSplit));
        reader.handleNoMoreSplits();
        reader.handover.produce(
                new RecordWithSplitId(
                        testingMessage(
                                "order".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                        ordersSplit.splitId()));
        reader.handleNoMoreElements(ordersSplit.splitId(), MessageId.earliest);
        reader.handover.produce(
                new RecordWithSplitId(
                        testingMessage("user".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                        usersSplit.splitId()));
        reader.handleNoMoreElements(usersSplit.splitId(), MessageId.earliest);

        TestingCollector collector = new TestingCollector();
        reader.pollNext(collector);

        Assertions.assertEquals(1, collector.records.size());
        Assertions.assertEquals(0, context.noMoreElementSignals);

        reader.pollNext(collector);

        Assertions.assertEquals(2, collector.records.size());
        Assertions.assertEquals(1, context.noMoreElementSignals);
        Assertions.assertEquals(
                Arrays.asList(ordersPath.toString(), usersPath.toString()),
                Arrays.asList(
                        collector.records.get(0).getTableId(),
                        collector.records.get(1).getTableId()));
    }

    @Test
    void shouldSignalNoMoreElementsWhenSplitsFinishConcurrently() throws Exception {
        int threads = 2;
        int splitsPerThread = 300;
        TablePath tablePath = TablePath.of("db.orders");
        // The reader asks for the boundedness right before it marks a split as finished. Each
        // thread waits here at most 1 ms for the other one, so both mark a split at the same time.
        // A slow runner only makes the overlap rarer; it cannot hang the test. A barrier is not
        // used because threads that it wakes up continue too far apart.
        AtomicInteger arrived = new AtomicInteger();
        TestingReaderContext context =
                new TestingReaderContext() {
                    @Override
                    public Boundedness getBoundedness() {
                        int round = arrived.getAndIncrement() / threads;
                        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1);
                        while (arrived.get() < (round + 1) * threads
                                && System.nanoTime() - deadline < 0) {
                            // wait for the other thread
                        }
                        return super.getBoundedness();
                    }
                };
        TestingPulsarSourceReader reader =
                new TestingPulsarSourceReader(
                        context, Collections.singletonMap(tablePath, createMetadata(tablePath)));
        List<PulsarPartitionSplit> splits = new ArrayList<>();
        for (int i = 0; i < threads * splitsPerThread; i++) {
            splits.add(
                    new PulsarPartitionSplit(
                            new TopicPartition("persistent://public/default/orders", i),
                            StopCursor.never(),
                            null,
                            tablePath));
        }
        reader.addSplits(splits);
        reader.handleNoMoreSplits();

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                List<PulsarPartitionSplit> owned =
                        splits.subList(i * splitsPerThread, (i + 1) * splitsPerThread);
                // Like PulsarSplitReaderThread: hand over the last row, then report the end
                futures.add(
                        executor.submit(
                                () -> {
                                    for (PulsarPartitionSplit split : owned) {
                                        reader.handover.produce(
                                                new RecordWithSplitId(
                                                        testingMessage(
                                                                split.splitId()
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                MessageId.earliest),
                                                        split.splitId()));
                                        reader.handleNoMoreElements(
                                                split.splitId(), MessageId.earliest);
                                    }
                                    return null;
                                }));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
        }

        TestingCollector collector = new TestingCollector();
        for (int i = 0; i < splits.size() && context.noMoreElementSignals == 0; i++) {
            reader.pollNext(collector);
        }
        reader.pollNext(collector);

        Assertions.assertEquals(1, context.noMoreElementSignals);
        Assertions.assertEquals(
                splits.stream().map(PulsarPartitionSplit::splitId).collect(Collectors.toSet()),
                collector.records.stream()
                        .map(row -> (String) row.getField(0))
                        .collect(Collectors.toSet()));
        Assertions.assertEquals(splits.size(), collector.records.size());
    }

    @Test
    void shouldCommitCursorAndCloseFinishedSplitOnCheckpoint() throws Exception {
        TablePath tablePath = TablePath.of("db.orders");
        TestingReaderContext context =
                new TestingReaderContext() {
                    @Override
                    public Boundedness getBoundedness() {
                        return Boundedness.UNBOUNDED;
                    }
                };
        Map<String, CursorTrackingSplitReaderThread> trackingReaders = new HashMap<>();
        PulsarSourceReader<SeaTunnelRow> reader =
                new PulsarSourceReader<SeaTunnelRow>(
                        context,
                        PulsarClientConfig.builder().serviceUrl("pulsar://localhost:6650").build(),
                        Collections.singletonMap(tablePath, createMetadata(tablePath)),
                        false,
                        100,
                        50L,
                        1) {
                    @Override
                    protected PulsarSplitReaderThread createPulsarSplitReaderThread(
                            PulsarPartitionSplit split) {
                        CursorTrackingSplitReaderThread thread =
                                new CursorTrackingSplitReaderThread(this, split, handover);
                        trackingReaders.put(split.splitId(), thread);
                        return thread;
                    }
                };
        PulsarPartitionSplit finished =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        tablePath);
        PulsarPartitionSplit running =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 1),
                        StopCursor.never(),
                        null,
                        tablePath);
        reader.addSplits(Arrays.asList(finished, running));
        for (PulsarPartitionSplit split : Arrays.asList(finished, running)) {
            reader.handover.produce(
                    new RecordWithSplitId(
                            testingMessage(
                                    "row".getBytes(StandardCharsets.UTF_8), MessageId.earliest),
                            split.splitId()));
        }
        reader.handleNoMoreElements(finished.splitId(), MessageId.earliest);
        TestingCollector collector = new TestingCollector();
        reader.pollNext(collector);
        reader.pollNext(collector);

        reader.snapshotState(1L);
        reader.notifyCheckpointComplete(1L);

        CursorTrackingSplitReaderThread finishedReader = trackingReaders.get(finished.splitId());
        CursorTrackingSplitReaderThread runningReader = trackingReaders.get(running.splitId());
        Assertions.assertEquals(
                Collections.singletonList(MessageId.earliest), finishedReader.committedCursors);
        Assertions.assertEquals(1, finishedReader.closeCount);
        Assertions.assertEquals(
                Collections.singletonList(MessageId.earliest), runningReader.committedCursors);
        Assertions.assertEquals(0, runningReader.closeCount);

        reader.snapshotState(2L);
        reader.notifyCheckpointComplete(2L);

        Assertions.assertEquals(1, finishedReader.committedCursors.size());
        Assertions.assertEquals(1, finishedReader.closeCount);
        Assertions.assertEquals(2, runningReader.committedCursors.size());
        Assertions.assertEquals(0, runningReader.closeCount);
        Assertions.assertEquals(2, collector.records.size());
        Assertions.assertEquals(0, context.noMoreElementSignals);

        reader.close();

        Assertions.assertEquals(1, runningReader.closeCount);
    }

    @Test
    void shouldCloseSplitReadersBeforeClientWithConnectorClassLoader() throws Exception {
        TablePath tablePath = TablePath.of("db.orders");
        List<String> closeOrder = new ArrayList<>();
        AtomicReference<ClassLoader> splitCloseClassLoader = new AtomicReference<>();
        AtomicReference<ClassLoader> clientCloseClassLoader = new AtomicReference<>();
        CloseTrackingPulsarSourceReader reader =
                new CloseTrackingPulsarSourceReader(
                        new TestingReaderContext(),
                        Collections.singletonMap(tablePath, createMetadata(tablePath)),
                        closeOrder,
                        splitCloseClassLoader);
        reader.pulsarClient = createPulsarClientProxy(closeOrder, clientCloseClassLoader);
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never(),
                        null,
                        tablePath);
        reader.addSplits(Collections.singletonList(split));

        ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();
        ClassLoader unrelatedClassLoader = new ClassLoader(null) {};
        try {
            Thread.currentThread().setContextClassLoader(unrelatedClassLoader);

            reader.close();

            Assertions.assertSame(
                    unrelatedClassLoader, Thread.currentThread().getContextClassLoader());
        } finally {
            Thread.currentThread().setContextClassLoader(originalClassLoader);
        }
        Assertions.assertEquals(Arrays.asList("split", "client"), closeOrder);
        Assertions.assertSame(PulsarConfigUtil.class.getClassLoader(), splitCloseClassLoader.get());
        Assertions.assertSame(
                PulsarConfigUtil.class.getClassLoader(), clientCloseClassLoader.get());
    }

    @Test
    void shouldSeekNewSplitWithPausedConsumerAndResumeAfterSeek() throws Exception {
        List<String> calls = new ArrayList<>();
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never());

        newSplitReaderThread(split, calls).open();

        // The broker must send nothing before the seek, or the split can end on such a message.
        Assertions.assertEquals(
                Arrays.asList("startPaused(true)", "subscribe", "seek", "resume"), calls);
    }

    @Test
    void shouldNotPauseConsumerOfSplitWithConsumedPosition() throws Exception {
        List<String> calls = new ArrayList<>();
        PulsarPartitionSplit split =
                new PulsarPartitionSplit(
                        new TopicPartition("persistent://public/default/orders", 0),
                        StopCursor.never());
        split.setLatestConsumedId(MessageId.earliest);

        newSplitReaderThread(split, calls).open();

        Assertions.assertEquals(Arrays.asList("startPaused(false)", "subscribe"), calls);
    }

    /** Split reader thread whose client records the consumer builder and consumer calls. */
    private static PulsarSplitReaderThread newSplitReaderThread(
            PulsarPartitionSplit split, List<String> calls) {
        Consumer<?> consumer =
                (Consumer<?>)
                        Proxy.newProxyInstance(
                                Consumer.class.getClassLoader(),
                                new Class<?>[] {Consumer.class},
                                (proxy, method, args) -> {
                                    if ("seek".equals(method.getName())
                                            || "resume".equals(method.getName())) {
                                        calls.add(method.getName());
                                    }
                                    return null;
                                });
        Object builder =
                Proxy.newProxyInstance(
                        ConsumerBuilder.class.getClassLoader(),
                        new Class<?>[] {ConsumerBuilder.class},
                        (proxy, method, args) -> {
                            if ("startPaused".equals(method.getName())) {
                                calls.add("startPaused(" + args[0] + ")");
                            } else if ("subscribe".equals(method.getName())) {
                                calls.add("subscribe");
                                return consumer;
                            }
                            return proxy;
                        });
        PulsarClient client =
                (PulsarClient)
                        Proxy.newProxyInstance(
                                PulsarClient.class.getClassLoader(),
                                new Class<?>[] {PulsarClient.class},
                                (proxy, method, args) ->
                                        "newConsumer".equals(method.getName()) ? builder : null);
        return new PulsarSplitReaderThread(
                null,
                split,
                client,
                PulsarConsumerConfig.builder().subscriptionName("seatunnel-sub").build(),
                100,
                50L,
                StartCursor.earliest(),
                new org.apache.seatunnel.common.Handover<>());
    }

    private static PulsarConsumerMetadata createMetadata(TablePath tablePath) {
        return createMetadata(tablePath, new TestingDeserializationSchema());
    }

    private static PulsarConsumerMetadata createMetadata(
            TablePath tablePath, DeserializationSchema<SeaTunnelRow> deserializationSchema) {
        return new PulsarConsumerMetadata(
                tablePath,
                CatalogTableUtil.buildSimpleTextTable(),
                deserializationSchema,
                new TopicListDiscoverer(Collections.singletonList(tablePath.toString())),
                StartCursor.earliest(),
                StopCursor.never(),
                PulsarConsumerConfig.builder().subscriptionName("seatunnel-sub").build());
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> testingMessage(byte[] value, MessageId messageId) {
        return (Message<byte[]>)
                Proxy.newProxyInstance(
                        Message.class.getClassLoader(),
                        new Class<?>[] {Message.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "getData":
                                case "getValue":
                                    return value;
                                case "getMessageId":
                                    return messageId;
                                case "size":
                                    return value.length;
                                case "hasKey":
                                case "hasOrderingKey":
                                case "hasBase64EncodedKey":
                                case "isReplicated":
                                case "hasBrokerPublishTime":
                                case "hasIndex":
                                    return false;
                                case "getProperties":
                                    return Collections.emptyMap();
                                case "getProperty":
                                case "getTopicName":
                                case "getProducerName":
                                case "getReplicatedFrom":
                                case "getKey":
                                case "getSchemaInternal":
                                case "getEncryptionCtx":
                                    return null;
                                case "getPublishTime":
                                case "getEventTime":
                                case "getSequenceId":
                                    return 0L;
                                case "getRedeliveryCount":
                                    return 0;
                                case "getSchemaVersion":
                                case "getKeyBytes":
                                case "getOrderingKey":
                                    return new byte[0];
                                case "getReaderSchema":
                                case "getBrokerPublishTime":
                                case "getIndex":
                                    return Optional.empty();
                                case "equals":
                                    return proxy == args[0];
                                case "hashCode":
                                    return System.identityHashCode(proxy);
                                case "toString":
                                    return "TestingMessage";
                                default:
                                    throw new UnsupportedOperationException(
                                            "Unsupported method: " + method.getName());
                            }
                        });
    }

    @SuppressWarnings("unchecked")
    private static PulsarClient createPulsarClientProxy(
            List<String> closeOrder, AtomicReference<ClassLoader> closeClassLoader) {
        return (PulsarClient)
                Proxy.newProxyInstance(
                        PulsarClient.class.getClassLoader(),
                        new Class<?>[] {PulsarClient.class},
                        (proxy, method, args) -> {
                            if ("close".equals(method.getName())) {
                                closeOrder.add("client");
                                closeClassLoader.set(
                                        Thread.currentThread().getContextClassLoader());
                                return null;
                            }
                            Class<?> returnType = method.getReturnType();
                            if (returnType.equals(boolean.class)) {
                                return false;
                            }
                            if (returnType.equals(int.class)) {
                                return 0;
                            }
                            if (returnType.equals(long.class)) {
                                return 0L;
                            }
                            return null;
                        });
    }

    private static final class TestingPulsarSourceReader extends PulsarSourceReader<SeaTunnelRow> {

        private TestingPulsarSourceReader(
                SourceReader.Context context, Map<TablePath, PulsarConsumerMetadata> metadataMap) {
            this(context, metadataMap, metadataMap.size() > 1);
        }

        private TestingPulsarSourceReader(
                SourceReader.Context context,
                Map<TablePath, PulsarConsumerMetadata> metadataMap,
                boolean injectTableId) {
            super(
                    context,
                    PulsarClientConfig.builder().serviceUrl("pulsar://localhost:6650").build(),
                    metadataMap,
                    injectTableId,
                    100,
                    50L,
                    1);
        }

        @Override
        protected PulsarSplitReaderThread createPulsarSplitReaderThread(
                PulsarPartitionSplit split) {
            TablePath tablePath =
                    split.getTablePath() != null ? split.getTablePath() : defaultTablePath;
            PulsarConsumerMetadata metadata =
                    tablePath == null ? null : consumerMetadataMap.get(tablePath);
            if (metadata == null && defaultTablePath != null) {
                metadata = consumerMetadataMap.get(defaultTablePath);
            }
            if (metadata == null) {
                throw new PulsarConnectorException(
                        PulsarConnectorErrorCode.DESERIALIZATION_SCHEMA_NOT_FOUND,
                        String.format("No consumer metadata found for table '%s'", tablePath));
            }
            return new NoopSplitReaderThread(this, split, handover);
        }
    }

    private static final class NoopSplitReaderThread extends PulsarSplitReaderThread {

        private NoopSplitReaderThread(
                PulsarSourceReader sourceReader,
                PulsarPartitionSplit split,
                org.apache.seatunnel.common.Handover<RecordWithSplitId> handover) {
            super(
                    sourceReader,
                    split,
                    null,
                    PulsarConsumerConfig.builder().subscriptionName("seatunnel-sub").build(),
                    100,
                    50L,
                    StartCursor.earliest(),
                    handover);
        }

        @Override
        public void open() {}

        @Override
        public synchronized void start() {}

        @Override
        public void close() throws IOException {}
    }

    /** Source reader that records the close order without opening a real Pulsar consumer. */
    private static final class CloseTrackingPulsarSourceReader
            extends PulsarSourceReader<SeaTunnelRow> {

        private final List<String> closeOrder;
        private final AtomicReference<ClassLoader> splitCloseClassLoader;

        private CloseTrackingPulsarSourceReader(
                SourceReader.Context context,
                Map<TablePath, PulsarConsumerMetadata> metadataMap,
                List<String> closeOrder,
                AtomicReference<ClassLoader> splitCloseClassLoader) {
            super(
                    context,
                    PulsarClientConfig.builder().serviceUrl("pulsar://localhost:6650").build(),
                    metadataMap,
                    false,
                    100,
                    50L,
                    1);
            this.closeOrder = closeOrder;
            this.splitCloseClassLoader = splitCloseClassLoader;
        }

        @Override
        protected PulsarSplitReaderThread createPulsarSplitReaderThread(
                PulsarPartitionSplit split) {
            return new CloseTrackingSplitReaderThread(
                    this, split, handover, closeOrder, splitCloseClassLoader);
        }
    }

    /** Split reader that records cleanup metadata without touching a Pulsar broker. */
    private static final class CloseTrackingSplitReaderThread extends PulsarSplitReaderThread {

        private final List<String> closeOrder;
        private final AtomicReference<ClassLoader> closeClassLoader;

        private CloseTrackingSplitReaderThread(
                PulsarSourceReader sourceReader,
                PulsarPartitionSplit split,
                org.apache.seatunnel.common.Handover<RecordWithSplitId> handover,
                List<String> closeOrder,
                AtomicReference<ClassLoader> closeClassLoader) {
            super(
                    sourceReader,
                    split,
                    null,
                    PulsarConsumerConfig.builder().subscriptionName("seatunnel-sub").build(),
                    100,
                    50L,
                    StartCursor.earliest(),
                    handover);
            this.closeOrder = closeOrder;
            this.closeClassLoader = closeClassLoader;
        }

        @Override
        public void open() {}

        @Override
        public synchronized void start() {}

        @Override
        public void close() {
            closeOrder.add("split");
            closeClassLoader.set(Thread.currentThread().getContextClassLoader());
        }
    }

    /** Split reader that records committed cursors and closes without a Pulsar broker. */
    private static final class CursorTrackingSplitReaderThread extends PulsarSplitReaderThread {

        private final List<MessageId> committedCursors = new ArrayList<>();
        private int closeCount;

        private CursorTrackingSplitReaderThread(
                PulsarSourceReader sourceReader,
                PulsarPartitionSplit split,
                org.apache.seatunnel.common.Handover<RecordWithSplitId> handover) {
            super(
                    sourceReader,
                    split,
                    null,
                    PulsarConsumerConfig.builder().subscriptionName("seatunnel-sub").build(),
                    100,
                    50L,
                    StartCursor.earliest(),
                    handover);
        }

        @Override
        public void open() {}

        @Override
        public synchronized void start() {}

        @Override
        public void committingCursor(MessageId offsetsToCommit) {
            committedCursors.add(offsetsToCommit);
        }

        @Override
        public void close() {
            closeCount++;
        }
    }

    private static class TestingReaderContext implements SourceReader.Context {

        private int noMoreElementSignals;

        @Override
        public int getIndexOfSubtask() {
            return 0;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.BOUNDED;
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElementSignals++;
        }

        @Override
        public void sendSplitRequest() {}

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }

    private static final class TestingCollector implements Collector<SeaTunnelRow> {
        private final Object checkpointLock = new Object();
        private final List<SeaTunnelRow> records = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            records.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return checkpointLock;
        }
    }

    private static class TestingDeserializationSchema
            implements DeserializationSchema<SeaTunnelRow> {

        private static final SeaTunnelRowType ROW_TYPE =
                new SeaTunnelRowType(
                        new String[] {"content"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});

        @Override
        public SeaTunnelRow deserialize(byte[] message) {
            return new SeaTunnelRow(new Object[] {new String(message, StandardCharsets.UTF_8)});
        }

        @Override
        public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
            return ROW_TYPE;
        }
    }

    private static final class TableIdAwareDeserializationSchema
            extends TestingDeserializationSchema {

        @Override
        public SeaTunnelRow deserialize(byte[] message) {
            SeaTunnelRow row = super.deserialize(message);
            row.setTableId("deserializer.table");
            return row;
        }
    }
}
