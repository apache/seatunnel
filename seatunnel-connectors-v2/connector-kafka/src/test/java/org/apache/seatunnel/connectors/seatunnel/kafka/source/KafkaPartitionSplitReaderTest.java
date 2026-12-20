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

package org.apache.seatunnel.connectors.seatunnel.kafka.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SplitFetcher;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitsAddition;
import org.apache.seatunnel.connectors.seatunnel.kafka.source.fetch.KafkaSourceFetcherManager;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetCommitCallback;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Tests the Kafka source reader consumer property mapping.
 *
 * <p>This guards the offset commit contract between SeaTunnel checkpoint commits and Kafka auto
 * commit.
 */
public class KafkaPartitionSplitReaderTest {

    private static final TopicPartition PARTITION = new TopicPartition("test-topic", 0);

    /** Verifies that checkpoint commits disable Kafka auto commit. */
    @Test
    void testBuildConsumerPropertiesDisablesAutoCommitWhenCheckpointCommitEnabled() {
        KafkaSourceConfig kafkaSourceConfig = new KafkaSourceConfig(createConfig(true));

        Properties properties =
                KafkaPartitionSplitReader.buildConsumerProperties(
                        kafkaSourceConfig, 1, "seatunnel-test");

        Assertions.assertEquals(
                "false", properties.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }

    /** Verifies that Kafka auto commit stays enabled when checkpoint commits are disabled. */
    @Test
    void testBuildConsumerPropertiesEnablesAutoCommitWhenCheckpointCommitDisabled() {
        KafkaSourceConfig kafkaSourceConfig = new KafkaSourceConfig(createConfig(false));

        Properties properties =
                KafkaPartitionSplitReader.buildConsumerProperties(
                        kafkaSourceConfig, 2, "seatunnel-test");

        Assertions.assertEquals(
                "true", properties.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG));
    }

    @Test
    void shouldFinishSplitWhenConsumerPositionReachesStoppingOffsetAfterControlRecord()
            throws Exception {
        KafkaSourceConfig sourceConfig = Mockito.mock(KafkaSourceConfig.class);
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        TopicPartition partition = new TopicPartition("transactional-topic", 0);

        Mockito.when(sourceConfig.getProperties()).thenReturn(new Properties());
        Mockito.when(sourceConfig.getConsumerGroup()).thenReturn("test-group");
        Mockito.when(sourceConfig.getBootstrap()).thenReturn("localhost:1");
        Mockito.when(sourceConfig.getPollTimeout()).thenReturn(1L);
        Mockito.when(context.getIndexOfSubtask()).thenReturn(0);
        Mockito.when(consumer.assignment()).thenReturn(Collections.singleton(partition));
        Mockito.when(consumer.position(partition)).thenReturn(0L, 101L);
        Mockito.when(consumer.poll(Mockito.any(Duration.class)))
                .thenReturn(ConsumerRecords.empty());

        KafkaPartitionSplitReader reader = new KafkaPartitionSplitReader(sourceConfig, context);
        setConsumer(reader, consumer);
        reader.handleSplitsChanges(
                new SplitsAddition<>(
                        Collections.singletonList(
                                new KafkaSourceSplit(null, partition, 0L, 101L))));

        RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> records = reader.fetch();

        Assertions.assertEquals(
                Collections.singleton(partition.toString()), records.finishedSplits());
        reader.close();
    }

    /**
     * Guards delivery of the final visible records when a transaction marker completes the split.
     */
    @Test
    void shouldDeliverFinalRecordsBeforeFinishingTransactionalSplit() throws Exception {
        KafkaSourceConfig sourceConfig = Mockito.mock(KafkaSourceConfig.class);
        SourceReader.Context context = Mockito.mock(SourceReader.Context.class);
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        TopicPartition partition = new TopicPartition("transactional-topic", 0);
        ConsumerRecord<byte[], byte[]> first =
                new ConsumerRecord<>(partition.topic(), 0, 98L, null, new byte[] {1});
        ConsumerRecord<byte[], byte[]> last =
                new ConsumerRecord<>(partition.topic(), 0, 99L, null, new byte[] {2});
        ConsumerRecord<byte[], byte[]> beyondBound =
                new ConsumerRecord<>(partition.topic(), 0, 101L, null, new byte[] {3});
        Mockito.when(sourceConfig.getProperties()).thenReturn(new Properties());
        Mockito.when(sourceConfig.getConsumerGroup()).thenReturn("test-group");
        Mockito.when(sourceConfig.getBootstrap()).thenReturn("localhost:1");
        Mockito.when(sourceConfig.getPollTimeout()).thenReturn(1L);
        Mockito.when(consumer.assignment()).thenReturn(Collections.singleton(partition));
        Mockito.when(consumer.position(partition)).thenReturn(0L, 102L);
        Mockito.when(consumer.poll(Mockito.any(Duration.class)))
                .thenReturn(
                        new ConsumerRecords<>(
                                Collections.singletonMap(
                                        partition, Arrays.asList(first, last, beyondBound))));
        // SplitReader does not extend AutoCloseable, so the reader must be closed explicitly
        // like the test above instead of using try-with-resources.
        KafkaPartitionSplitReader reader = new KafkaPartitionSplitReader(sourceConfig, context);
        setConsumer(reader, consumer);
        reader.handleSplitsChanges(
                new SplitsAddition<>(
                        Collections.singletonList(
                                new KafkaSourceSplit(null, partition, 0L, 101L))));
        RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>> records = reader.fetch();
        Assertions.assertEquals(
                Collections.singleton(partition.toString()), records.finishedSplits());
        Assertions.assertEquals(partition.toString(), records.nextSplit());
        Assertions.assertSame(first, records.nextRecordFromSplit());
        Assertions.assertSame(last, records.nextRecordFromSplit());
        Assertions.assertNull(records.nextRecordFromSplit());
        Assertions.assertNull(records.nextSplit());
        reader.close();
    }

    /** The engine can close the reader before the fetcher of the last commit starts. */
    @Test
    void shouldSendPendingCommitsInOrderWhenFetcherIsClosedBeforeItStarts() throws Exception {
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        KafkaPartitionSplitReader reader = createReader(consumer);
        AtomicReference<Runnable> heldFetcher = new AtomicReference<>();
        KafkaSourceFetcherManager manager =
                new KafkaSourceFetcherManager(new LinkedBlockingQueue<>(), () -> reader) {
                    @Override
                    protected void startFetcher(
                            SplitFetcher<ConsumerRecord<byte[], byte[]>, KafkaSourceSplit>
                                    fetcher) {
                        heldFetcher.set(fetcher);
                    }
                };
        List<Exception> results = new ArrayList<>();

        manager.commitOffsets(offsets(50L), (ignored, e) -> results.add(e));
        manager.commitOffsets(offsets(100L), (ignored, e) -> results.add(e));
        manager.close(10_000);
        heldFetcher.get().run();

        InOrder inOrder = Mockito.inOrder(consumer);
        inOrder.verify(consumer).commitSync(Mockito.eq(offsets(50L)), Mockito.any());
        inOrder.verify(consumer).commitSync(Mockito.eq(offsets(100L)), Mockito.any());
        inOrder.verify(consumer).close();
        Assertions.assertEquals(Arrays.asList(null, null), results);
    }

    /** An idle fetcher closes in the background while the next commit already has a new one. */
    @Test
    void shouldCommitAfterThePreviousFetcherIsClosed() throws Exception {
        KafkaConsumer<byte[], byte[]> first = Mockito.mock(KafkaConsumer.class);
        KafkaConsumer<byte[], byte[]> second = Mockito.mock(KafkaConsumer.class);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicReference<Thread> secondFetcher = new AtomicReference<>();
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        Mockito.doAnswer(
                        ignored -> {
                            releaseFirst.await();
                            events.add("first closed");
                            return null;
                        })
                .when(first)
                .close();
        Mockito.when(second.assignment())
                .thenAnswer(
                        ignored -> {
                            secondFetcher.set(Thread.currentThread());
                            return Collections.emptySet();
                        });
        Mockito.doAnswer(
                        invocation -> {
                            events.add("second committed " + invocation.getArgument(0));
                            return null;
                        })
                .when(second)
                .commitSync(Mockito.anyMap(), Mockito.any());
        Iterator<KafkaPartitionSplitReader> readers =
                Arrays.asList(createReader(first), createReader(second)).iterator();
        KafkaSourceFetcherManager manager =
                new KafkaSourceFetcherManager(new LinkedBlockingQueue<>(), readers::next);
        try {
            manager.commitOffsets(offsets(50L), (ignored, e) -> {});
            Mockito.verify(first, Mockito.timeout(10_000))
                    .commitSync(Mockito.eq(offsets(50L)), Mockito.any());
            waitUntil(manager::maybeShutdownFinishedFetchers);

            manager.commitOffsets(offsets(100L), (ignored, e) -> {});
            // The second fetcher either waits for the first one or has wrongly committed.
            waitUntil(
                    () ->
                            !events.isEmpty()
                                    || (secondFetcher.get() != null
                                            && secondFetcher.get().getState()
                                                    == Thread.State.TIMED_WAITING));
            Assertions.assertEquals(Collections.emptyList(), events);

            releaseFirst.countDown();
            // The second fetcher is still running, so it is used again.
            manager.commitOffsets(offsets(150L), (ignored, e) -> {});
            Mockito.verify(second, Mockito.timeout(10_000))
                    .commitSync(Mockito.eq(offsets(150L)), Mockito.any());
            Assertions.assertEquals(
                    Arrays.asList(
                            "first closed",
                            "second committed " + offsets(100L),
                            "second committed " + offsets(150L)),
                    events);
        } finally {
            releaseFirst.countDown();
            manager.close(10_000);
        }
    }

    /** The reader in between has nothing to commit, so it closes before the first one. */
    @Test
    void shouldNotCommitWhileAnyEarlierReaderIsOpen() throws Exception {
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        KafkaPartitionSplitReader first = createReader(Mockito.mock(KafkaConsumer.class));
        KafkaPartitionSplitReader idle = createReader(Mockito.mock(KafkaConsumer.class));
        KafkaPartitionSplitReader last = createReader(consumer, Duration.ofMillis(50));
        idle.commitAfter(first);
        last.commitAfter(idle);
        List<Exception> results = new ArrayList<>();
        OffsetCommitCallback callback = (ignored, e) -> results.add(e);

        idle.close();
        last.addPendingCommit(offsets(100L), callback);
        last.sendPendingCommits();
        Assertions.assertEquals(1, results.size());
        Assertions.assertInstanceOf(TimeoutException.class, results.get(0));

        // A timeout does not end the wait for the first reader.
        Mockito.when(consumer.assignment()).thenReturn(Collections.singleton(PARTITION));
        last.addPendingCommit(offsets(150L), callback);
        last.sendPendingCommits();
        Assertions.assertEquals(2, results.size());
        Assertions.assertInstanceOf(TimeoutException.class, results.get(1));
        Mockito.verify(consumer, Mockito.never()).commitSync(Mockito.anyMap(), Mockito.any());
        Mockito.verify(consumer, Mockito.never()).commitAsync(Mockito.anyMap(), Mockito.any());

        first.close();
        last.addPendingCommit(offsets(200L), callback);
        last.close();
        Mockito.verify(consumer).commitSync(Mockito.eq(offsets(200L)), Mockito.any());
        Assertions.assertNull(results.get(2));
    }

    @Test
    void shouldNotCommitWhenTheWaitForAnEarlierReaderIsInterrupted() throws Exception {
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        KafkaPartitionSplitReader first = createReader(Mockito.mock(KafkaConsumer.class));
        KafkaPartitionSplitReader last = createReader(consumer);
        last.commitAfter(first);
        List<Exception> results = new ArrayList<>();

        last.addPendingCommit(offsets(100L), (ignored, e) -> results.add(e));
        Thread.currentThread().interrupt();
        try {
            last.sendPendingCommits();
        } finally {
            Assertions.assertTrue(Thread.interrupted());
        }

        Assertions.assertEquals(1, results.size());
        Assertions.assertInstanceOf(InterruptException.class, results.get(0));
        Mockito.verify(consumer, Mockito.never()).commitSync(Mockito.anyMap(), Mockito.any());
        first.close();
        last.close();
    }

    @Test
    void shouldReportFailedCommitAndStillSendTheNextOne() throws Exception {
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        TimeoutException timeout = new TimeoutException("broker did not answer");
        Mockito.doThrow(timeout).when(consumer).commitSync(Mockito.eq(offsets(50L)), Mockito.any());
        // A wakeup left over from fetching must not cost the commit.
        Mockito.doThrow(new WakeupException())
                .doNothing()
                .when(consumer)
                .commitSync(Mockito.eq(offsets(100L)), Mockito.any());
        KafkaPartitionSplitReader reader = createReader(consumer);
        List<Exception> results = new ArrayList<>();

        reader.addPendingCommit(offsets(50L), (ignored, e) -> results.add(e));
        reader.addPendingCommit(offsets(100L), (ignored, e) -> results.add(e));
        reader.close();

        Assertions.assertEquals(Arrays.asList(timeout, null), results);
        Mockito.verify(consumer).close();
    }

    @Test
    void shouldNotBlockFetchingWhilePartitionsAreAssigned() throws Exception {
        KafkaConsumer<byte[], byte[]> consumer = Mockito.mock(KafkaConsumer.class);
        Mockito.when(consumer.assignment()).thenReturn(Collections.singleton(PARTITION));
        KafkaPartitionSplitReader reader = createReader(consumer);
        OffsetCommitCallback callback = (ignored, e) -> {};

        reader.addPendingCommit(offsets(50L), callback);
        reader.sendPendingCommits();
        reader.close();

        Mockito.verify(consumer).commitAsync(offsets(50L), callback);
        Mockito.verify(consumer, Mockito.never()).commitSync(Mockito.anyMap(), Mockito.any());
    }

    /** A cancelled or failed job closes the reader without completing its last checkpoint. */
    @Test
    void shouldOnlyCommitOffsetsOfCompletedCheckpoints() throws Exception {
        List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
        KafkaSourceReader reader = createSourceReader(commits, new ArrayList<>());

        reader.addSplits(
                Collections.singletonList(new KafkaSourceSplit(null, PARTITION, 50L, 100L)));
        reader.snapshotState(1L);
        finishSplit(reader, 100L);
        reader.snapshotState(2L);
        Assertions.assertEquals(Collections.emptyList(), commits);

        reader.notifyCheckpointComplete(1L);
        reader.close();
        Assertions.assertEquals(Collections.singletonList(offsets(50L)), commits);
    }

    /** The broker can confirm an older checkpoint after the split has already finished. */
    @Test
    void shouldCommitFinalOffsetWhenAnOlderCommitIsConfirmedLate() throws Exception {
        List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
        List<OffsetCommitCallback> callbacks = new ArrayList<>();
        KafkaSourceReader reader = createSourceReader(commits, callbacks);

        reader.addSplits(
                Collections.singletonList(new KafkaSourceSplit(null, PARTITION, 50L, 100L)));
        reader.snapshotState(1L);
        reader.notifyCheckpointComplete(1L);
        finishSplit(reader, 100L);
        callbacks.get(0).onComplete(commits.get(0), null);

        reader.snapshotState(2L);
        reader.notifyCheckpointComplete(2L);
        Assertions.assertEquals(Arrays.asList(offsets(50L), offsets(100L)), commits);
        reader.close();
    }

    private void finishSplit(KafkaSourceReader reader, long finalOffset) {
        KafkaSourceSplitState state =
                new KafkaSourceSplitState(
                        new KafkaSourceSplit(null, PARTITION, finalOffset, finalOffset));
        reader.onSplitFinished(Collections.singletonMap(PARTITION.toString(), state));
    }

    private KafkaSourceReader createSourceReader(
            List<Map<TopicPartition, OffsetAndMetadata>> commits,
            List<OffsetCommitCallback> callbacks) {
        LinkedBlockingQueue<RecordsWithSplitIds<ConsumerRecord<byte[], byte[]>>> queue =
                new LinkedBlockingQueue<>();
        KafkaSourceFetcherManager manager =
                new KafkaSourceFetcherManager(queue, () -> null) {
                    @Override
                    public void addSplits(Collection<KafkaSourceSplit> splitsToAdd) {}

                    @Override
                    public synchronized void commitOffsets(
                            Map<TopicPartition, OffsetAndMetadata> offsets,
                            OffsetCommitCallback callback) {
                        commits.add(offsets);
                        callbacks.add(callback);
                    }
                };
        return new KafkaSourceReader(
                queue,
                manager,
                Mockito.mock(KafkaRecordEmitter.class),
                new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                new KafkaSourceConfig(createConfig(true)),
                Mockito.mock(SourceReader.Context.class));
    }

    private static void waitUntil(BooleanSupplier condition) {
        Assertions.assertTimeoutPreemptively(
                Duration.ofSeconds(10),
                () -> {
                    while (!condition.getAsBoolean()) {
                        Thread.sleep(10);
                    }
                });
    }

    private KafkaPartitionSplitReader createReader(KafkaConsumer<byte[], byte[]> consumer)
            throws Exception {
        return createReader(consumer, Duration.ofSeconds(30));
    }

    private KafkaPartitionSplitReader createReader(
            KafkaConsumer<byte[], byte[]> consumer, Duration commitTimeout) throws Exception {
        KafkaPartitionSplitReader reader =
                new KafkaPartitionSplitReader(
                        new KafkaSourceConfig(createConfig(true)),
                        Mockito.mock(SourceReader.Context.class),
                        commitTimeout);
        setConsumer(reader, consumer);
        return reader;
    }

    private static Map<TopicPartition, OffsetAndMetadata> offsets(long offset) {
        return Collections.singletonMap(PARTITION, new OffsetAndMetadata(offset));
    }

    /** Creates the minimum Kafka source config used by the tests. */
    private ReadonlyConfig createConfig(boolean commitOnCheckpoint) {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("bootstrap.servers", "localhost:9092");
        configMap.put("group.id", "test-group");
        configMap.put("topic", "test-topic");
        configMap.put("schema", createSchema());
        configMap.put("format", "text");
        configMap.put("commit_on_checkpoint", commitOnCheckpoint);
        return ReadonlyConfig.fromMap(configMap);
    }

    /** Creates a minimal text schema for constructing {@link KafkaSourceConfig}. */
    private Map<String, Object> createSchema() {
        Map<String, Object> schemaFields = new HashMap<>();
        schemaFields.put("id", "int");

        Map<String, Object> schema = new HashMap<>();
        schema.put("fields", schemaFields);
        return schema;
    }

    /**
     * Replaces and closes the internally created consumer so regression tests do not leak threads.
     */
    private void setConsumer(
            KafkaPartitionSplitReader reader, KafkaConsumer<byte[], byte[]> consumer)
            throws Exception {
        Field consumerField = KafkaPartitionSplitReader.class.getDeclaredField("consumer");
        consumerField.setAccessible(true);
        ((KafkaConsumer<?, ?>) consumerField.get(reader)).close(Duration.ZERO);
        consumerField.set(reader, consumer);
    }
}
