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

package org.apache.seatunnel.connectors.seatunnel.rocketmq.source;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqAdminUtil;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqBaseConfiguration;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;

import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.common.admin.TopicOffset;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;

import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Covers poll-to-checkpoint handoff, bounded offset ranges and reader cancellation. */
class RocketMqSourceReaderTest {
    private static final MessageQueue QUEUE = new MessageQueue("topic", "broker", 0);

    private final SourceReader.Context context = mock(SourceReader.Context.class);
    private final DefaultLitePullConsumer consumer = mock(DefaultLitePullConsumer.class);
    private final List<Integer> ids = new ArrayList<>();
    private final Collector<SeaTunnelRow> output =
            new Collector<SeaTunnelRow>() {
                @Override
                public void collect(SeaTunnelRow row) {
                    ids.add((Integer) row.getField(0));
                }

                @Override
                public Object getCheckpointLock() {
                    return this;
                }
            };

    @Test
    void batchDrainsAllPagesAndExcludesTheEndOffset() throws Exception {
        when(consumer.poll(anyLong()))
                .thenReturn(page(0, 10, "keep"))
                .thenReturn(page(10, 20, "keep"))
                .thenReturn(page(20, 30, "keep"))
                .thenReturn(page(30, 37, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 35)));
            reader.handleNoMoreSplits();
            for (int i = 0; i < 34; i++) {
                reader.pollNext(output);
                verify(context, never()).signalNoMoreElement();
            }
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(IntStream.range(0, 35).boxed().collect(Collectors.toList()), ids);
            RocketMqSourceSplit split = reader.snapshotState(1).get(0);
            assertEquals(35L, split.getStartOffset());
            assertEquals(35L, split.getEndOffset());
            verify(context).signalNoMoreElement();
            verify(consumer, times(4)).poll(anyLong());
        }
    }

    @Test
    void checkpointIncludesQueuedSplitsAndPreservesRestoredProgress() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(30, 37, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 30, 35)));
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 37)));
            List<RocketMqSourceSplit> snapshot = reader.snapshotState(1);
            assertEquals(1, snapshot.size());
            assertEquals(30L, snapshot.get(0).getStartOffset());
            assertEquals(35L, snapshot.get(0).getEndOffset());

            reader.handleNoMoreSplits();
            for (int i = 0; i < 5; i++) {
                reader.pollNext(output);
            }
            assertEquals(List.of(30, 31, 32, 33, 34), ids);
            assertEquals(35L, reader.snapshotState(2).get(0).getEndOffset());
            verify(context).signalNoMoreElement();
        }
    }

    @Test
    void transientEmptyPollAndFilteredPagesDoNotEndTheBatchEarly() throws Exception {
        when(consumer.poll(anyLong()))
                .thenReturn(List.of())
                .thenReturn(page(0, 3, "skip"))
                .thenReturn(page(3, 5, "keep"))
                .thenReturn(page(5, 8, "skip"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of("keep"))) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 8)));
            reader.handleNoMoreSplits();
            for (int i = 0; i < 4; i++) {
                reader.pollNext(output);
                verify(context, never()).signalNoMoreElement();
            }
            reader.pollNext(output);
            assertEquals(List.of(3, 4), ids);
            assertEquals(8L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context).signalNoMoreElement();
        }
    }

    @Test
    void emptyQueueAndIdleReaderFinishOnlyAfterAssignmentsAreComplete() throws Exception {
        try (MockedStatic<RocketMqAdminUtil> admin = mockStatic(RocketMqAdminUtil.class);
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 8, 8)));
            reader.pollNext(output);
            verify(context, never()).signalNoMoreElement();
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            verify(context).signalNoMoreElement();
            admin.verifyNoInteractions();
        }
        try (RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            verify(context, times(2)).signalNoMoreElement();
            assertTrue(ids.isEmpty());
        }
    }

    @Test
    void cancelReleasesAnInFlightPollAndSuppressesItsRows() throws Exception {
        CountDownLatch pollStarted = new CountDownLatch(1);
        CountDownLatch finishPoll = new CountDownLatch(1);
        when(consumer.poll(anyLong()))
                .thenReturn(List.of())
                .thenAnswer(
                        invocation -> {
                            pollStarted.countDown();
                            assertTrue(finishPoll.await(10, TimeUnit.SECONDS));
                            return page(0, 1, "keep");
                        });
        doAnswer(
                        invocation -> {
                            finishPoll.countDown();
                            return null;
                        })
                .when(consumer)
                .shutdown();
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 1)));
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            ExecutorService poller = Executors.newSingleThreadExecutor();
            try (AutoCloseable cleanup =
                    () -> {
                        finishPoll.countDown();
                        poller.shutdown();
                        try {
                            assertTrue(poller.awaitTermination(5, TimeUnit.SECONDS));
                        } finally {
                            poller.shutdownNow();
                        }
                    }) {
                Future<?> pending =
                        poller.submit(
                                () -> {
                                    reader.pollNext(output);
                                    return null;
                                });
                assertTrue(pollStarted.await(5, TimeUnit.SECONDS));
                reader.cancel();
                pending.get(5, TimeUnit.SECONDS);
                reader.pollNext(output);
                assertTrue(ids.isEmpty());
                verify(context, never()).signalNoMoreElement();
                verify(consumer, times(2)).poll(anyLong());
            }
        }
    }

    @Test
    void checkpointCanEnterBeforeTheRestOfAPolledPageIsCollected() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(0, 3, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.UNBOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 3)));
            reader.pollNext(output);

            // Zeta can hand off to a waiting barrier once pollNext returns.
            synchronized (output.getCheckpointLock()) {
                assertEquals(List.of(0), ids);
                assertEquals(1L, reader.snapshotState(1).get(0).getStartOffset());
            }

            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(List.of(0, 1, 2), ids);
            assertEquals(3L, reader.snapshotState(2).get(0).getStartOffset());
            verify(consumer).poll(anyLong());
        }
    }

    @Test
    void rotatesQueuesAfterDrainingOnePage() throws Exception {
        MessageQueue secondQueue = new MessageQueue(QUEUE.getTopic(), QUEUE.getBrokerName(), 1);
        DefaultLitePullConsumer secondConsumer = mock(DefaultLitePullConsumer.class);
        when(consumer.poll(anyLong())).thenReturn(page(0, 2, "keep"), page(2, 4, "keep"));
        when(secondConsumer.poll(anyLong())).thenReturn(page(secondQueue, 10, 11, "keep"));
        try (MockedStatic<RocketMqAdminUtil> admin = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
            admin.when(() -> RocketMqAdminUtil.initDefaultLitePullConsumer(any(), anyBoolean()))
                    .thenReturn(consumer, secondConsumer);

            reader.addSplits(
                    List.of(
                            new RocketMqSourceSplit(QUEUE, 0, 4),
                            new RocketMqSourceSplit(secondQueue, 10, 11)));
            reader.handleNoMoreSplits();
            for (int i = 0; i < 5; i++) {
                reader.pollNext(output);
            }

            assertEquals(List.of(0, 1, 10, 2, 3), ids);
            verify(context).signalNoMoreElement();
            verify(consumer, times(2)).poll(anyLong());
            verify(secondConsumer).poll(anyLong());
        }
    }

    @Test
    void restoresFromTheFirstMessageStillBufferedAtCheckpoint() throws Exception {
        when(consumer.poll(anyLong()))
                .thenReturn(page(0, 3, "keep"))
                .thenReturn(page(1, 3, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin()) {
            List<RocketMqSourceSplit> snapshot;
            try (RocketMqSourceReader reader = reader(Boundedness.BOUNDED, List.of())) {
                reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 3)));
                reader.handleNoMoreSplits();
                reader.pollNext(output);
                snapshot = reader.snapshotState(1);
                assertEquals(List.of(0), ids);
                assertEquals(1L, snapshot.get(0).getStartOffset());
                verify(context, never()).signalNoMoreElement();
            }

            try (RocketMqSourceReader restored = reader(Boundedness.BOUNDED, List.of())) {
                restored.addSplits(snapshot);
                restored.handleNoMoreSplits();
                restored.pollNext(output);
                restored.pollNext(output);
                assertEquals(List.of(0, 1, 2), ids);
                assertEquals(3L, restored.snapshotState(2).get(0).getStartOffset());
                verify(context).signalNoMoreElement();
            }
        }
    }

    @Test
    void streamingContinuesPastTheInitialEndOffset() throws Exception {
        when(consumer.poll(anyLong()))
                .thenReturn(page(0, 2, "keep"))
                .thenReturn(List.of())
                .thenReturn(page(2, 5, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = reader(Boundedness.UNBOUNDED, List.of())) {
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 2)));
            reader.handleNoMoreSplits();
            for (int i = 0; i < 6; i++) {
                reader.pollNext(output);
            }
            assertEquals(List.of(0, 1, 2, 3, 4), ids);
            assertEquals(5L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @Test
    void truncatedBatchFailsAfterConsecutiveEmptyPolls() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(0, 1, "keep")).thenReturn(List.of());
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = spy(reader(Boundedness.BOUNDED, List.of()))) {
            doReturn(bounds(0, 1)).when(reader).readQueueBounds(QUEUE);
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 3)));
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            reader.pollNext(output);

            RocketMqConnectorException exception =
                    assertThrows(RocketMqConnectorException.class, () -> reader.pollNext(output));
            assertTrue(exception.getMessage().contains("[1, 3)"));
            assertEquals(List.of(0), ids);
            assertEquals(1L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @Test
    void retainedBatchFailsBeforeSkippingMissingOffsets() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(2, 4, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = spy(reader(Boundedness.BOUNDED, List.of()))) {
            doReturn(bounds(2, 4)).when(reader).readQueueBounds(QUEUE);
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 4)));
            reader.handleNoMoreSplits();

            RocketMqConnectorException exception =
                    assertThrows(RocketMqConnectorException.class, () -> reader.pollNext(output));
            assertTrue(exception.getMessage().contains("[0, 4)"));
            assertTrue(ids.isEmpty());
            assertEquals(0L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context, never()).signalNoMoreElement();
        }
    }

    @Test
    void availableBatchRangeWithAGapCanFinish() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(1, 3, "keep"));
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = spy(reader(Boundedness.BOUNDED, List.of()))) {
            doReturn(bounds(0, 3)).when(reader).readQueueBounds(QUEUE);
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 3)));
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            reader.pollNext(output);
            assertEquals(List.of(1, 2), ids);
            assertEquals(3L, reader.snapshotState(1).get(0).getStartOffset());
            verify(context).signalNoMoreElement();
        }
    }

    @Test
    void cancellationReleasesReaderWaitingForBrokerOffsets() throws Exception {
        when(consumer.poll(anyLong())).thenReturn(page(0, 1, "keep"), page(2, 3, "keep"));
        CountDownLatch lookupStarted = new CountDownLatch(1);
        CountDownLatch releaseLookup = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (MockedStatic<RocketMqAdminUtil> ignored = mockAdmin();
                RocketMqSourceReader reader = spy(reader(Boundedness.BOUNDED, List.of()))) {
            doAnswer(
                            invocation -> {
                                lookupStarted.countDown();
                                releaseLookup.await();
                                return bounds(0, 3);
                            })
                    .when(reader)
                    .readQueueBounds(QUEUE);
            reader.addSplits(List.of(new RocketMqSourceSplit(QUEUE, 0, 3)));
            reader.handleNoMoreSplits();
            reader.pollNext(output);
            Future<?> poll =
                    executor.submit(
                            () -> {
                                reader.pollNext(output);
                                return null;
                            });
            assertTrue(lookupStarted.await(5, TimeUnit.SECONDS));
            reader.cancel();
            poll.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(0), ids);
            verify(context, never()).signalNoMoreElement();
        } finally {
            releaseLookup.countDown();
            executor.shutdownNow();
        }
    }

    private static TopicOffset bounds(long min, long max) {
        TopicOffset offset = new TopicOffset();
        offset.setMinOffset(min);
        offset.setMaxOffset(max);
        return offset;
    }

    private MockedStatic<RocketMqAdminUtil> mockAdmin() {
        MockedStatic<RocketMqAdminUtil> admin = mockStatic(RocketMqAdminUtil.class);
        admin.when(() -> RocketMqAdminUtil.initDefaultLitePullConsumer(any(), anyBoolean()))
                .thenReturn(consumer);
        return admin;
    }

    private RocketMqSourceReader reader(Boundedness mode, List<String> tags) {
        when(context.getBoundedness()).thenReturn(mode);
        ConsumerMetadata metadata = new ConsumerMetadata();
        metadata.setBaseConfig(
                RocketMqBaseConfiguration.newBuilder()
                        .consumer()
                        .batchSize(10)
                        .pollTimeoutMillis(5000)
                        .build());
        TopicTableConfig topic = new TopicTableConfig();
        topic.setTags(tags);
        topic.setDeserializationSchema(
                new DeserializationSchema<SeaTunnelRow>() {
                    @Override
                    public SeaTunnelRow deserialize(byte[] body) {
                        return new SeaTunnelRow(new Object[] {ByteBuffer.wrap(body).getInt()});
                    }

                    @Override
                    public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
                        return new SeaTunnelRowType(
                                new String[] {"id"},
                                new SeaTunnelDataType<?>[] {BasicType.INT_TYPE});
                    }
                });
        return new RocketMqSourceReader(metadata, Map.of(QUEUE.getTopic(), topic), context);
    }

    private static List<MessageExt> page(int start, int end, String tag) {
        return page(QUEUE, start, end, tag);
    }

    private static List<MessageExt> page(MessageQueue queue, int start, int end, String tag) {
        return IntStream.range(start, end)
                .mapToObj(
                        id -> {
                            MessageExt message = new MessageExt();
                            message.setTopic(queue.getTopic());
                            message.setBrokerName(queue.getBrokerName());
                            message.setQueueId(queue.getQueueId());
                            message.setQueueOffset(id);
                            message.setTags(tag);
                            message.setBody(ByteBuffer.allocate(Integer.BYTES).putInt(id).array());
                            return message;
                        })
                .collect(Collectors.toList());
    }
}
