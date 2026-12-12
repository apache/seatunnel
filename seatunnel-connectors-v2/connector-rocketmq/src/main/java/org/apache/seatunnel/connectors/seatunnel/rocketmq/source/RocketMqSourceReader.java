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

import org.apache.seatunnel.shade.com.google.common.collect.Maps;

import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.common.RocketMqAdminUtil;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.rocketmq.exception.RocketMqConnectorException;

import org.apache.rocketmq.common.admin.TopicOffset;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.common.message.MessageQueue;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
public class RocketMqSourceReader implements SourceReader<SeaTunnelRow, RocketMqSourceSplit> {

    private static final long THREAD_WAIT_TIME = 500L;

    // Extra headroom added to a single poll timeout when bounding how long close() waits for
    // every consumer thread to shut down concurrently.
    private static final long CLOSE_GRACE_MILLIS = 500L;

    // Fallback when the configured poll timeout is unset (ConsumerMetadata#getBaseConfig()'s
    // pollTimeoutMillis is a boxed Long with no default): close() still needs a concrete, finite
    // bound to wait for concurrent consumer thread shutdown, so fall back to the connector's own
    // documented default poll timeout instead of risking an NPE from unboxing a null value.
    private static final long DEFAULT_POLL_TIMEOUT_MILLIS = 5000L;

    private final Context context;
    private final ConsumerMetadata metadata;
    private final Map<MessageQueue, RocketMqSourceSplit> sourceSplits;
    private final Map<Long, Map<MessageQueue, Long>> checkpointOffsets;
    private final Map<MessageQueue, RocketMqConsumerThread> consumerThreads;
    private final ExecutorService executorService;
    private final Map<String, TopicTableConfig> topicConfigs;

    private final LinkedBlockingQueue<RocketMqSourceSplit> pendingPartitionsQueue;

    // Reader-thread state. Only the first split can own prefetched records, so retained
    // messages are bounded by one native poll. Checkpoints store next offsets, not this page.
    private final Deque<RocketMqSourceSplit> pollableSplits = new ArrayDeque<>();
    private Iterator<MessageExt> pendingRecords = Collections.emptyIterator();
    private final Set<MessageQueue> stalledBatchQueues = new HashSet<>();
    private long pageStartOffset;

    // Coordinates consumer registration and in-flight polls with cancellation.
    private final Object lifecycleLock = new Object();
    private volatile boolean running = false;
    private volatile boolean closed;
    // The enumerator queues a reader's final assignments before setting this signal.
    private volatile boolean noMoreSplits;
    // Reader-thread terminal flag set before signalling completion.
    private boolean batchFinished;
    // Guarded by lifecycleLock. Closing releases a reader waiting for a poll or an offset lookup.
    private CompletableFuture<?> activeRequest;

    public RocketMqSourceReader(
            ConsumerMetadata metadata,
            Map<String, TopicTableConfig> topicConfigs,
            Context context) {
        this.metadata = metadata;
        this.context = context;
        this.sourceSplits = new LinkedHashMap<>();
        this.topicConfigs = topicConfigs;
        this.consumerThreads = new ConcurrentHashMap<>();
        this.checkpointOffsets = new ConcurrentHashMap<>();
        this.executorService =
                Executors.newCachedThreadPool(r -> new Thread(r, "RocketMq Source Data Consumer"));
        pendingPartitionsQueue = new LinkedBlockingQueue<>();
        // Set `rocketmq.client.logUseSlf4j` to `true` to avoid create many
        // `AsyncAppender-Dispatcher-Thread`
        System.setProperty("rocketmq.client.logUseSlf4j", "true");
    }

    @Override
    public void open() throws Exception {
        // No-op
    }

    @Override
    public void cancel() {
        try {
            close();
        } catch (IOException e) {
            log.warn("Failed to close the RocketMQ reader during cancellation", e);
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
            running = false;
            if (activeRequest != null) {
                activeRequest.complete(null);
            }
        }
        // DefaultLitePullConsumer's shutdown() is internally synchronized and can block for up
        // to one poll cycle behind an in-flight poll(). Close every consumer thread concurrently
        // instead of one at a time so the calling (task-cancellation) thread waits at most one
        // poll timeout in total rather than pollTimeoutMillis * partitionCount, and isolate each
        // thread's failure so one partition's shutdown exception can't abort the rest: a plain
        // forEach here would stop at the first exception, leaking every remaining consumer
        // thread and skipping executorService.shutdownNow() below entirely.
        List<CompletableFuture<Void>> closeFutures =
                consumerThreads.values().stream()
                        .map(
                                thread ->
                                        CompletableFuture.runAsync(
                                                () -> closeQuietly(thread), executorService))
                        .collect(Collectors.toList());
        try {
            CompletableFuture.allOf(closeFutures.toArray(new CompletableFuture[0]))
                    .get(pollTimeoutMillisOrDefault() + CLOSE_GRACE_MILLIS, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            log.warn("Timed out waiting for RocketMQ consumer threads to close", e);
        } finally {
            if (executorService != null) {
                executorService.shutdownNow();
            }
        }
    }

    private long pollTimeoutMillisOrDefault() {
        Long pollTimeoutMillis =
                metadata.getBaseConfig() == null
                        ? null
                        : metadata.getBaseConfig().getPollTimeoutMillis();
        return pollTimeoutMillis == null ? DEFAULT_POLL_TIMEOUT_MILLIS : pollTimeoutMillis;
    }

    private void closeQuietly(RocketMqConsumerThread thread) {
        try {
            thread.close();
        } catch (Exception e) {
            log.warn("Failed to close a RocketMQ consumer thread", e);
        }
    }

    /**
     * Emits at most one RocketMQ message per call so Zeta can hand off the checkpoint lock before
     * downstream backpressure or rate limiting on the next message.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
        if (closed || batchFinished) {
            return;
        }
        boolean bounded = Boundedness.BOUNDED.equals(context.getBoundedness());
        // Capture the signal before draining the queue so final assignments are visible.
        boolean assignmentsFinished = bounded && noMoreSplits;
        if (!running && !assignmentsFinished) {
            Thread.sleep(THREAD_WAIT_TIME);
            return;
        }
        Object checkpointLock = output.getCheckpointLock();
        if (!pendingPartitionsQueue.isEmpty()) {
            synchronized (checkpointLock) {
                List<RocketMqSourceSplit> pending = new ArrayList<>();
                pendingPartitionsQueue.drainTo(pending);
                for (RocketMqSourceSplit split : pending) {
                    if (sourceSplits.putIfAbsent(split.getMessageQueue(), split) == null
                            && (!bounded || !isExhausted(split))) {
                        pollableSplits.addLast(split);
                    }
                }
            }
        }

        RocketMqSourceSplit split = pollableSplits.peekFirst();
        if (split != null) {
            RocketMqConsumerThread consumer = getOrStartConsumer(split.getMessageQueue());
            if (consumer == null) {
                return;
            }
            if (!pendingRecords.hasNext()) {
                pageStartOffset = split.getStartOffset();
                List<MessageExt> records = pollSplit(consumer, split);
                if (records.isEmpty() && !closed) {
                    log.warn(
                            "Rocketmq consumer can not pull data, split {}, start offset {}, end offset {}",
                            split.getMessageQueue(),
                            split.getStartOffset(),
                            split.getEndOffset());
                }
                pendingRecords = records.iterator();
            }
            consumeNextMessage(consumer, split, output, checkpointLock, bounded);

            boolean exhausted = bounded && isExhausted(split);
            if (exhausted || !pendingRecords.hasNext()) {
                if (bounded && !closed) {
                    checkBatchPageProgress(split);
                }
                pendingRecords = Collections.emptyIterator();
                pollableSplits.removeFirst();
                if (!exhausted) {
                    pollableSplits.addLast(split);
                }
            }
        }
        if (assignmentsFinished && pollableSplits.isEmpty()) {
            synchronized (lifecycleLock) {
                if (closed) {
                    return;
                }
                batchFinished = true;
            }
            context.signalNoMoreElement();
        }
    }

    private void checkBatchPageProgress(RocketMqSourceSplit split) {
        MessageQueue queue = split.getMessageQueue();
        if (split.getStartOffset() != pageStartOffset) {
            stalledBatchQueues.remove(queue);
        } else if (!stalledBatchQueues.add(queue)) {
            // A single empty or stale page can be transient. Check after two
            // consecutive pages without progress for this queue.
            stalledBatchQueues.remove(queue);
            verifyBatchRange(split);
        }
    }

    private void verifyBatchRange(RocketMqSourceSplit split) {
        MessageQueue queue = split.getMessageQueue();
        TopicOffset bounds = lookupBatchRange(queue);
        if (closed) {
            return;
        }
        if (bounds == null) {
            throw new RocketMqConnectorException(
                    RocketMqConnectorErrorCode.GET_MIN_AND_MAX_OFFSETS_ERROR,
                    "No broker offsets found for RocketMQ batch queue " + queue);
        }
        long next = split.getStartOffset();
        long end = split.getEndOffset();
        if (next < bounds.getMinOffset() || end > bounds.getMaxOffset()) {
            throw new RocketMqConnectorException(
                    RocketMqConnectorErrorCode.CONSUME_DATA_FAILED,
                    String.format(
                            "RocketMQ batch queue %s needs offsets [%d, %d), but broker reports [%d, %d)",
                            queue, next, end, bounds.getMinOffset(), bounds.getMaxOffset()));
        }
    }

    private TopicOffset lookupBatchRange(MessageQueue queue) {
        CompletableFuture<TopicOffset> request;
        synchronized (lifecycleLock) {
            if (closed) {
                return null;
            }
            request = CompletableFuture.supplyAsync(() -> readQueueBounds(queue), executorService);
            activeRequest = request;
        }
        try {
            return request.join();
        } finally {
            synchronized (lifecycleLock) {
                activeRequest = null;
            }
        }
    }

    TopicOffset readQueueBounds(MessageQueue queue) {
        return RocketMqAdminUtil.flatOffsetTopics(
                        metadata.getBaseConfig(), List.of(queue.getTopic()))
                .get(queue);
    }

    private static boolean isExhausted(RocketMqSourceSplit split) {
        return split.getStartOffset() >= split.getEndOffset();
    }

    /** Starts a native consumer only while the reader still owns its lifecycle. */
    private RocketMqConsumerThread getOrStartConsumer(MessageQueue queue) {
        RocketMqConsumerThread existing = consumerThreads.get(queue);
        if (existing != null || closed) {
            return existing;
        }
        RocketMqConsumerThread created = new RocketMqConsumerThread(metadata);
        synchronized (lifecycleLock) {
            if (!closed) {
                consumerThreads.put(queue, created);
                executorService.submit(created);
                return created;
            }
        }
        closeQuietly(created);
        return null;
    }

    /**
     * Polls on the native consumer thread without holding the checkpoint lock. The reader thread
     * alone publishes consumed offsets, and cancellation can release its pending wait.
     */
    private List<MessageExt> pollSplit(RocketMqConsumerThread thread, RocketMqSourceSplit split) {
        CompletableFuture<List<MessageExt>> completion = new CompletableFuture<>();
        synchronized (lifecycleLock) {
            if (closed) {
                return Collections.emptyList();
            }
            activeRequest = completion;
            thread.getTasks()
                    .add(
                            consumer -> {
                                try {
                                    if (closed) {
                                        completion.complete(Collections.emptyList());
                                        return;
                                    }
                                    thread.assign(split);
                                    completion.complete(
                                            consumer.poll(pollTimeoutMillisOrDefault()));
                                } catch (Throwable e) {
                                    completion.completeExceptionally(e);
                                }
                            });
        }
        try {
            return Objects.requireNonNullElse(completion.join(), Collections.emptyList());
        } finally {
            synchronized (lifecycleLock) {
                activeRequest = null;
            }
        }
    }

    /**
     * Advances to the next matching message or the end of the page. Collection and its next offset
     * move together under the checkpoint lock. Bounded tag mismatches advance progress too, and the
     * captured end offset is exclusive.
     */
    private void consumeNextMessage(
            RocketMqConsumerThread thread,
            RocketMqSourceSplit split,
            Collector<SeaTunnelRow> output,
            Object checkpointLock,
            boolean bounded)
            throws Exception {
        while (!closed && pendingRecords.hasNext()) {
            MessageExt record = pendingRecords.next();
            if (!isQueueMatch(split.getMessageQueue(), record)) {
                continue;
            }
            long offset = record.getQueueOffset();
            if (bounded) {
                if (offset < split.getStartOffset()) {
                    continue;
                }
                if (offset > split.getStartOffset()) {
                    verifyBatchRange(split);
                }
            }

            boolean atBatchEnd = bounded && offset >= split.getEndOffset();
            boolean matchesTag = false;
            TopicTableConfig topic = null;
            if (!atBatchEnd) {
                topic = topicConfigs.get(record.getTopic());
                if (topic == null) {
                    throw new RocketMqConnectorException(
                            RocketMqConnectorErrorCode.CONSUME_DATA_FAILED,
                            "No config found for topic: " + record.getTopic());
                }
                matchesTag =
                        topic.getTags().isEmpty() || topic.getTags().contains(record.getTags());
                if (!matchesTag && !bounded) {
                    continue;
                }
            }

            synchronized (checkpointLock) {
                if (closed) {
                    return;
                }
                if (matchesTag) {
                    topic.getDeserializationSchema().deserialize(record.getBody(), output);
                }
                if (!closed) {
                    // Native prefetch can pass the startup bound if producers append mid-batch.
                    long consumedOffset = atBatchEnd ? split.getEndOffset() - 1 : offset;
                    split.setStartOffset(consumedOffset + 1);
                    thread.markLastPolledOffset(consumedOffset);
                    if (!bounded && consumedOffset >= split.getEndOffset()) {
                        split.setEndOffset(consumedOffset);
                    }
                }
            }
            if (matchesTag || atBatchEnd) {
                return;
            }
        }
    }

    private boolean isQueueMatch(MessageQueue assignedMessageQueue, MessageExt record) {
        return Objects.equals(assignedMessageQueue.getTopic(), record.getTopic())
                && Objects.equals(assignedMessageQueue.getBrokerName(), record.getBrokerName())
                && Objects.equals(assignedMessageQueue.getQueueId(), record.getQueueId());
    }

    @Override
    public List<RocketMqSourceSplit> snapshotState(long checkpointId) throws Exception {
        Map<MessageQueue, RocketMqSourceSplit> splits = sourceSplits;
        if (Boundedness.BOUNDED.equals(context.getBoundedness())
                && !pendingPartitionsQueue.isEmpty()) {
            // Include new assignments even if the reader has not yet entered its first poll.
            Map<MessageQueue, RocketMqSourceSplit> allSplits = new LinkedHashMap<>(sourceSplits);
            pendingPartitionsQueue.forEach(
                    split -> allSplits.putIfAbsent(split.getMessageQueue(), split));
            splits = allSplits;
        }
        List<RocketMqSourceSplit> pendingSplit =
                splits.values().stream()
                        .map(RocketMqSourceSplit::copy)
                        .collect(Collectors.toList());
        Map<MessageQueue, Long> offsets =
                checkpointOffsets.computeIfAbsent(checkpointId, id -> Maps.newConcurrentMap());
        for (RocketMqSourceSplit split : pendingSplit) {
            offsets.put(split.getMessageQueue(), split.getStartOffset());
        }
        return pendingSplit;
    }

    @Override
    public void addSplits(List<RocketMqSourceSplit> splits) {
        splits.forEach(
                s -> {
                    try {
                        pendingPartitionsQueue.put(s);
                    } catch (InterruptedException e) {
                        throw new RocketMqConnectorException(
                                RocketMqConnectorErrorCode.ADD_SPLIT_CHECKPOINT_FAILED, e);
                    }
                });
        synchronized (lifecycleLock) {
            if (!closed) {
                running = true;
            }
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        if (!checkpointOffsets.containsKey(checkpointId)) {
            log.warn("checkpoint {} do not exist or have already been committed.", checkpointId);
        } else {
            Map<MessageQueue, Long> messageQueueOffset = checkpointOffsets.remove(checkpointId);
            for (Map.Entry<MessageQueue, Long> entry : messageQueueOffset.entrySet()) {
                MessageQueue messageQueue = entry.getKey();
                Long offset = entry.getValue();
                try {
                    if (messageQueue != null && offset != null) {
                        RocketMqConsumerThread rocketMqConsumerThread =
                                consumerThreads.get(messageQueue);
                        if (rocketMqConsumerThread != null) {
                            rocketMqConsumerThread
                                    .getTasks()
                                    .put(
                                            consumer -> {
                                                if (this.metadata.isEnabledCommitCheckpoint()) {
                                                    consumer.getOffsetStore()
                                                            .updateOffset(
                                                                    messageQueue, offset, false);
                                                    consumer.getOffsetStore().persist(messageQueue);
                                                }
                                            });
                        }
                    }
                } catch (InterruptedException e) {
                    log.error("commit offset failed", e);
                }
            }
        }
    }
}
