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
package io.debezium.connector.mysql;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeader;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventHeaderDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventHeaderV4Deserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Decodes row events off the replication thread while delivering all events in binlog order. The
 * fetch thread owns emission and offsets, and decoder threads only examine captured row data and
 * its table map.
 */
final class ParallelBinlogEventDecoder implements AutoCloseable {
    private static final int BATCH_SIZE = 8;
    private static final int MAX_BUFFER_BYTES = 8 * 1024 * 1024;
    private static final long POLL_MILLIS = 100;

    private final ArrayBlockingQueue<QueuedEvent> received;
    private final Semaphore bytes;
    private final int maxBufferBytes;
    private final int maxBatches;
    private final ExecutorService workers;
    private final ThreadLocal<RowDecoder> decoders = ThreadLocal.withInitial(RowDecoder::new);
    private final BooleanSupplier running;
    private volatile boolean closed;

    ParallelBinlogEventDecoder(
            int parallelism, ThreadFactory threadFactory, BooleanSupplier running) {
        this(
                parallelism * 2,
                new ThreadPoolExecutor(
                        parallelism,
                        parallelism,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(parallelism * 2),
                        threadFactory),
                running);
    }

    ParallelBinlogEventDecoder(int maxBatches, ExecutorService workers, BooleanSupplier running) {
        this(maxBatches, workers, running, MAX_BUFFER_BYTES);
    }

    ParallelBinlogEventDecoder(
            int maxBatches, ExecutorService workers, BooleanSupplier running, int maxBufferBytes) {
        this.maxBufferBytes = maxBufferBytes;
        this.bytes = new Semaphore(maxBufferBytes);
        this.maxBatches = maxBatches;
        this.received = new ArrayBlockingQueue<>(maxBatches * BATCH_SIZE);
        this.workers = workers;
        this.running = running;
    }

    /**
     * Applies the same Debezium row decoders in either mode. In parallel mode the replication
     * thread copies only the event body and binds the table map current at that exact position.
     */
    static void configureRows(
            EventDeserializer eventDeserializer,
            Map<Long, TableMapEventData> tableMaps,
            boolean parallel) {
        createRowDeserializers(tableMaps)
                .forEach(
                        (type, decoder) ->
                                eventDeserializer.setEventDataDeserializer(
                                        type,
                                        parallel ? input -> defer(input, tableMaps) : decoder));
    }

    private static Map<EventType, EventDataDeserializer<?>> createRowDeserializers(
            Map<Long, TableMapEventData> tableMaps) {
        Map<EventType, EventDataDeserializer<?>> decoders = new EnumMap<>(EventType.class);
        decoders.put(EventType.WRITE_ROWS, new RowDeserializers.WriteRowsDeserializer(tableMaps));
        decoders.put(EventType.UPDATE_ROWS, new RowDeserializers.UpdateRowsDeserializer(tableMaps));
        decoders.put(EventType.DELETE_ROWS, new RowDeserializers.DeleteRowsDeserializer(tableMaps));
        decoders.put(
                EventType.EXT_WRITE_ROWS,
                new RowDeserializers.WriteRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        decoders.put(
                EventType.EXT_UPDATE_ROWS,
                new RowDeserializers.UpdateRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        decoders.put(
                EventType.EXT_DELETE_ROWS,
                new RowDeserializers.DeleteRowsDeserializer(tableMaps)
                        .setMayContainExtraInformation(true));
        return decoders;
    }

    private static DeferredRows defer(
            ByteArrayInputStream input, Map<Long, TableMapEventData> tableMaps) throws IOException {
        byte[] body = input.read(input.available());
        long tableId = new ByteArrayInputStream(body).readLong(6);
        return new DeferredRows(body, tableMaps.get(tableId));
    }

    EventHeaderDeserializer<EventHeaderV4> frameHeaders() {
        EventHeaderV4Deserializer headers = new EventHeaderV4Deserializer();
        return input -> {
            EventHeaderV4 header = headers.deserialize(input);
            int weight = weightOf(header);
            try {
                // The binlog reader parses and enqueues frames serially. Between this check and
                // enqueue, emission can release bytes, and no other frame can claim them. Keep
                // ownership in the queue so a parse error never leaves a permit outstanding.
                while (isRunning()) {
                    if (bytes.tryAcquire(weight, POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                        bytes.release(weight);
                        return header;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                EOFException interrupted =
                        new EOFException("Interrupted before reading MySQL binlog frame");
                interrupted.initCause(e);
                throw interrupted;
            }
            throw new EOFException("MySQL binlog decoder has stopped");
        };
    }

    private int weightOf(EventHeader header) {
        // A compressed transaction can expand beyond its wire size. Admit it exclusively.
        return header.getEventType() == EventType.TRANSACTION_PAYLOAD
                ? maxBufferBytes
                : (int) Math.min(maxBufferBytes, Math.max(1, header.getDataLength()));
    }

    /** Counts bytes from ingestion through ordered emission. */
    void enqueue(Event event) throws InterruptedException {
        enqueue(new QueuedEvent(event, weightOf(event.getHeader()), null));
    }

    /** Orders a reader error after every event the replication thread already admitted. */
    void enqueueFailure(Runnable notification) throws InterruptedException {
        enqueue(new QueuedEvent(null, 1, notification));
    }

    private void enqueue(QueuedEvent queued) throws InterruptedException {
        while (isRunning()) {
            if (!bytes.tryAcquire(queued.weight, POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                continue;
            }
            boolean accepted = false;
            try {
                while (isRunning() && !accepted) {
                    accepted = received.offer(queued, POLL_MILLIS, TimeUnit.MILLISECONDS);
                }
            } finally {
                if (!accepted) {
                    bytes.release(queued.weight);
                }
            }
            return;
        }
    }

    /**
     * Groups available events without waiting for a full batch. Only the oldest future may advance
     * the downstream offset, including when a later future completes first.
     */
    void emitInOrder(
            Consumer<Event> emitter, Consumer<EventDataDeserializationException> decoderFailure)
            throws InterruptedException, ExecutionException {
        ArrayDeque<Future<List<QueuedEvent>>> pending = new ArrayDeque<>(maxBatches);
        while (isRunning()) {
            QueuedEvent first =
                    pending.size() < maxBatches
                            ? received.poll(
                                    pending.isEmpty() ? POLL_MILLIS : 0, TimeUnit.MILLISECONDS)
                            : null;
            if (first != null) {
                List<QueuedEvent> batch = new ArrayList<>(BATCH_SIZE);
                batch.add(first);
                received.drainTo(batch, BATCH_SIZE - 1);
                pending.addLast(workers.submit(() -> decode(batch)));
            }
            if (!pending.isEmpty()
                    && (first == null
                            || pending.size() == maxBatches
                            || pending.peekFirst().isDone())) {
                for (QueuedEvent entry : pending.removeFirst().get()) {
                    if (!isRunning()) {
                        return;
                    }
                    if (entry.notification != null) {
                        entry.notification.run();
                    } else if (entry.failure != null) {
                        decoderFailure.accept(entry.failure);
                    } else {
                        emitter.accept(entry.event);
                    }
                    bytes.release(entry.weight);
                }
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        workers.shutdownNow();
    }

    private boolean isRunning() {
        return !closed && running.getAsBoolean();
    }

    private List<QueuedEvent> decode(List<QueuedEvent> batch) {
        RowDecoder decoder = decoders.get();
        for (QueuedEvent entry : batch) {
            Event event = entry.event;
            if (event != null && event.getData() instanceof DeferredRows) {
                try {
                    entry.event = decoder.decode(event, event.getData());
                } catch (IOException | RuntimeException e) {
                    // Report the error when this slot reaches the head. Earlier events may
                    // include the bounded reader's stop offset or a complete transaction.
                    entry.failure = new EventDataDeserializationException(event.getHeader(), e);
                }
            }
        }
        return batch;
    }

    /** Raw row bytes and the map that was visible to the reader when it received the event. */
    private static final class DeferredRows implements EventData {
        private static final long serialVersionUID = 1L;

        private final byte[] body;
        private final TableMapEventData tableMap;

        private DeferredRows(byte[] body, TableMapEventData tableMap) {
            this.body = body;
            this.tableMap = tableMap;
        }
    }

    /** Holds the memory reservation across decoding and FIFO emission. */
    private static final class QueuedEvent {
        private Event event;
        private final int weight;
        private final Runnable notification;
        private EventDataDeserializationException failure;

        private QueuedEvent(Event event, int weight, Runnable notification) {
            this.event = event;
            this.weight = weight;
            this.notification = notification;
        }
    }

    /**
     * A decoder owns its own mapping cache. Replacing the map between row events protects against a
     * later TABLE_MAP reusing the same table ID with a different schema.
     */
    private static final class RowDecoder {
        private final Map<Long, TableMapEventData> tableMaps = new HashMap<>(1);
        private final Map<EventType, EventDataDeserializer<?>> rowDecoders =
                createRowDeserializers(tableMaps);
        private TableMapEventData current;

        private Event decode(Event event, DeferredRows rows) throws IOException {
            if (current != rows.tableMap) {
                current = rows.tableMap;
                tableMaps.clear();
                if (current != null) {
                    tableMaps.put(current.getTableId(), current);
                }
            }
            EventData data =
                    rowDecoders
                            .get(event.getHeader().getEventType())
                            .deserialize(new ByteArrayInputStream(rows.body));
            return new Event(event.getHeader(), data);
        }
    }
}
