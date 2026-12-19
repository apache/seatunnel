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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.DefaultSerializer;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceReader;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceRecordEmitter;
import org.apache.seatunnel.connectors.cdc.base.source.reader.IncrementalSourceSplitReader;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsBySplits;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializationException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDataDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.io.ByteArrayOutputStream;
import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.relational.TableId;
import io.debezium.util.Clock;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Verifies ordered delivery of control and row events and the failure boundary of a decode batch.
 */
@Timeout(10)
class ParallelBinlogEventDecoderTest {

    private static final long TABLE_ID = 42;

    @Test
    void preservesOrderAndRowImagesWhenTheLaterBatchFinishesFirst() throws Exception {
        Map<Long, TableMapEventData> maps = new HashMap<>();
        EventDeserializer parser = new EventDeserializer();
        ParallelBinlogEventDecoder.configureRows(parser, maps, true);
        maps.put(TABLE_ID, tableMap(ColumnType.SHORT));
        Event insert = rowEvent(parser, EventType.EXT_WRITE_ROWS, 2, 11);

        // A later table map can reuse the same ID before any earlier row is decoded.
        TableMapEventData newTableMap = tableMap(ColumnType.LONG);
        maps.put(TABLE_ID, newTableMap);
        Event mapChange = new Event(header(EventType.TABLE_MAP), newTableMap);
        Event update = rowEvent(parser, EventType.EXT_UPDATE_ROWS, 4, 11, 22);
        Event delete = rowEvent(parser, EventType.EXT_DELETE_ROWS, 4, 22);
        Event commit = new Event(header(EventType.XID), new XidEventData());

        List<Event> source = new ArrayList<>();
        source.add(insert);
        for (int i = 0; i < 7; i++) {
            source.add(new Event(header(EventType.XID), new XidEventData()));
        }
        source.add(mapChange);
        source.add(update);
        source.add(delete);
        source.add(commit);

        List<Event> emitted = new ArrayList<>();
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicBoolean laterFinishedFirst = new AtomicBoolean();
        CountDownLatch secondBatchFinished = new CountDownLatch(1);
        AtomicInteger submissions = new AtomicInteger();
        ThreadPoolExecutor executor =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                    @Override
                    public void execute(Runnable task) {
                        int index = submissions.getAndIncrement();
                        super.execute(
                                () -> {
                                    if (index == 0) {
                                        // Wait for the second Future to finish, not just its start.
                                        try {
                                            laterFinishedFirst.set(
                                                    secondBatchFinished.await(5, TimeUnit.SECONDS));
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                        }
                                    }
                                    task.run();
                                    if (index == 1) {
                                        secondBatchFinished.countDown();
                                    }
                                });
                    }
                };
        try (ParallelBinlogEventDecoder decoder =
                new ParallelBinlogEventDecoder(4, executor, running::get)) {
            for (Event event : source) {
                decoder.enqueue(event);
            }
            decoder.emitInOrder(
                    event -> {
                        emitted.add(event);
                        running.set(emitted.size() < source.size());
                    },
                    failure -> fail("Valid row event failed to decode", failure));
        }

        assertTrue(laterFinishedFirst.get(), "The later batch must finish before the first");
        assertEquals(2, submissions.get());
        assertEquals(source.size(), emitted.size());
        for (int i = 0; i < source.size(); i++) {
            assertSame(source.get(i).getHeader(), emitted.get(i).getHeader());
        }
        WriteRowsEventData inserted = emitted.get(0).getData();
        assertEquals(11, ((Number) inserted.getRows().get(0)[0]).intValue());
        assertSame(mapChange, emitted.get(8));
        UpdateRowsEventData updated = emitted.get(9).getData();
        assertArrayEquals(new Serializable[] {11}, updated.getRows().get(0).getKey());
        assertArrayEquals(new Serializable[] {22}, updated.getRows().get(0).getValue());
        DeleteRowsEventData deleted = emitted.get(10).getData();
        assertArrayEquals(new Serializable[] {22}, deleted.getRows().get(0));
        assertSame(commit, emitted.get(11));
    }

    @Test
    void defersReadingAnOversizedBodyUntilThePreviousOneIsEmitted() throws Exception {
        int byteBudget = 16;
        CountDownLatch headerRead = new CountDownLatch(1);
        CountDownLatch bodyRead = new CountDownLatch(1);
        AtomicBoolean running = new AtomicBoolean(true);
        ExecutorService reader = Executors.newSingleThreadExecutor();
        Map<Long, TableMapEventData> maps = Map.of(TABLE_ID, tableMap(ColumnType.LONG));
        try (ParallelBinlogEventDecoder decoder =
                new ParallelBinlogEventDecoder(
                        2, Executors.newSingleThreadExecutor(), running::get, byteBudget)) {
            EventDeserializer parser = new EventDeserializer(decoder.frameHeaders());
            ParallelBinlogEventDecoder.configureRows(parser, maps, true);
            decoder.enqueue(rowEvent(parser, EventType.EXT_WRITE_ROWS, 4, 11));
            EventDataDeserializer<?> rows =
                    parser.getEventDataDeserializer(EventType.EXT_WRITE_ROWS);
            parser.setEventDataDeserializer(
                    EventType.EXT_WRITE_ROWS,
                    input -> {
                        bodyRead.countDown();
                        return rows.deserialize(input);
                    });

            byte[] body = rowBody(EventType.EXT_WRITE_ROWS, 4, 22);
            assertTrue(body.length > byteBudget);
            ByteArrayOutputStream frame = new ByteArrayOutputStream();
            EventHeaderV4 header = header(EventType.EXT_WRITE_ROWS);
            frame.writeInteger(0, 4);
            frame.write(30); // EXT_WRITE_ROWS binlog event code.
            frame.writeInteger(1, 4);
            frame.writeLong(header.getHeaderLength() + body.length, 4);
            frame.writeInteger(0, 4);
            frame.writeInteger(0, 2);
            frame.write(body);
            ByteArrayInputStream input =
                    new ByteArrayInputStream(frame.toByteArray()) {
                        @Override
                        public int readInteger(int length) throws IOException {
                            int value = super.readInteger(length);
                            if (length == 2) {
                                headerRead.countDown();
                            }
                            return value;
                        }
                    };

            Future<?> next =
                    reader.submit(
                            () -> {
                                decoder.enqueue(parser.nextEvent(input));
                                return null;
                            });
            assertTrue(headerRead.await(3, TimeUnit.SECONDS));
            assertFalse(bodyRead.await(100, TimeUnit.MILLISECONDS));
            List<Integer> values = new ArrayList<>();
            decoder.emitInOrder(
                    event -> {
                        WriteRowsEventData data = event.getData();
                        values.add(((Number) data.getRows().get(0)[0]).intValue());
                        running.set(values.size() < 2);
                    },
                    failure -> fail("Valid oversized row event failed to decode", failure));
            next.get(3, TimeUnit.SECONDS);
            assertEquals(List.of(11, 22), values);
        } finally {
            reader.shutdownNow();
        }
    }

    @Test
    void doesNotEmitPastAnEarlierDecodeFailure() throws Exception {
        EventDeserializer parser = new EventDeserializer();
        ParallelBinlogEventDecoder.configureRows(parser, new HashMap<>(), true);
        Event missingTableMap = rowEvent(parser, EventType.EXT_WRITE_ROWS, 4, 11);
        Event commit = new Event(header(EventType.XID), new XidEventData());
        List<Event> emitted = new ArrayList<>();
        AtomicBoolean running = new AtomicBoolean(true);
        AtomicReference<EventDataDeserializationException> failure = new AtomicReference<>();
        try (ParallelBinlogEventDecoder decoder =
                new ParallelBinlogEventDecoder(2, Executors.defaultThreadFactory(), running::get)) {
            decoder.enqueue(commit);
            decoder.enqueue(missingTableMap);
            for (int i = 0; i < 8; i++) {
                decoder.enqueue(new Event(header(EventType.XID), new XidEventData()));
            }
            decoder.emitInOrder(
                    emitted::add,
                    error -> {
                        failure.set(error);
                        running.set(false);
                    });
        }

        assertEquals(List.of(commit), emitted);
        assertSame(missingTableMap.getHeader(), failure.get().getEventHeader());
    }

    @Test
    void stopsAtTheBoundBeforeObservingALaterReaderFailure() throws Exception {
        Event stop = new Event(header(EventType.XID), new XidEventData());
        AtomicBoolean running = new AtomicBoolean(true);
        List<Event> emitted = new ArrayList<>();
        try (ParallelBinlogEventDecoder decoder =
                new ParallelBinlogEventDecoder(2, Executors.defaultThreadFactory(), running::get)) {
            decoder.enqueue(stop);
            decoder.enqueueFailure(
                    () -> fail("Failure after the stop event must stay out of scope"));
            decoder.emitInOrder(
                    event -> {
                        emitted.add(event);
                        running.set(false);
                    },
                    failure -> fail("The stop event failed to decode", failure));
        }

        assertEquals(List.of(stop), emitted);
    }

    @ParameterizedTest(name = "automatic reconnect: {0}")
    @ValueSource(booleans = {true, false})
    void rejectsReplacementStreamAfterEmittingTheOriginalPrefix(boolean reconnect)
            throws Exception {
        MySqlConnectorConfig config =
                new MySqlConnectorConfig(
                        Configuration.create()
                                .with(MySqlConnectorConfig.SERVER_NAME, "test")
                                .with(MySqlConnectorConfig.HOSTNAME, "localhost")
                                .with(MySqlConnectorConfig.USER, "test")
                                .with(MySqlConnectorConfig.SSL_MODE, "disabled")
                                .build());
        BinaryLogClient client = Mockito.mock(BinaryLogClient.class);
        MySqlTaskContext taskContext = Mockito.mock(MySqlTaskContext.class);
        Mockito.when(taskContext.getBinaryLogClient()).thenReturn(client);
        ErrorHandler errorHandler =
                new ErrorHandler(
                        MySqlConnector.class, config, Mockito.mock(ChangeEventQueue.class));
        MySqlStreamingChangeEventSource source =
                new MySqlStreamingChangeEventSource(
                        config,
                        Mockito.mock(MySqlConnection.class),
                        null,
                        errorHandler,
                        Clock.SYSTEM,
                        taskContext,
                        Mockito.mock(MySqlStreamingChangeEventSourceMetrics.class),
                        2);
        EventDeserializer parser = new EventDeserializer();
        ParallelBinlogEventDecoder.configureRows(
                parser, Map.of(TABLE_ID, tableMap(ColumnType.LONG)), true);
        Event originalRow = rowEvent(parser, EventType.EXT_WRITE_ROWS, 4, 11);
        IOException connectionFailure = new IOException("Connection closed");
        List<Integer> values = new ArrayList<>();
        AtomicBoolean running = new AtomicBoolean(true);
        try (ParallelBinlogEventDecoder decoder =
                new ParallelBinlogEventDecoder(
                        2,
                        Executors.defaultThreadFactory(),
                        () -> running.get() && errorHandler.getProducerThrowable() == null)) {
            MySqlStreamingChangeEventSource.ReaderThreadLifecycleListener listener =
                    source
                    .new ReaderThreadLifecycleListener(
                            Mockito.mock(MySqlOffsetContext.class), decoder);
            listener.onConnect(client);
            decoder.enqueue(originalRow);
            if (reconnect) {
                listener.onConnect(client);
            } else {
                listener.onCommunicationFailure(client, connectionFailure);
            }
            decoder.enqueue(originalRow);
            decoder.enqueue(rowEvent(parser, EventType.EXT_WRITE_ROWS, 4, 22));

            decoder.emitInOrder(
                    event -> {
                        WriteRowsEventData data = event.getData();
                        values.add(((Number) data.getRows().get(0)[0]).intValue());
                        if (values.size() == 3) {
                            running.set(false);
                        }
                    },
                    error -> fail("Valid test row failed to decode", error));
        }
        assertEquals(List.of(11), values);
        DebeziumException failure =
                assertInstanceOf(DebeziumException.class, errorHandler.getProducerThrowable());
        if (reconnect) {
            assertTrue(failure.getMessage().contains("reconnected during parallel decoding"));
        } else {
            assertSame(connectionFailure, failure.getCause());
        }
        Mockito.verify(client, Mockito.never()).disconnect();
    }

    /**
     * Captures real source-reader checkpoint bytes while the FIFO holds an unfinished head batch
     * and a completed later batch. A fresh reader must replay only the events after that state.
     */
    @Test
    @Timeout(15)
    void restoresCheckpointTakenWithUnemittedDecodeBatches() throws Exception {
        EventDeserializer parser = new EventDeserializer();
        ParallelBinlogEventDecoder.configureRows(
                parser, Map.of(TABLE_ID, tableMap(ColumnType.LONG)), true);
        List<Integer> expected = List.of(41, 29, 54, 21, 76, 32, 10, 67, 28, 17, 64, 93);
        List<Event> binlog = new ArrayList<>();
        for (int i = 0; i < expected.size(); i++) {
            Event event = rowEvent(parser, EventType.EXT_WRITE_ROWS, 4, expected.get(i));
            EventHeaderV4 header = event.getHeader();
            header.setNextPosition(100L * (i + 1));
            binlog.add(event);
        }

        List<Integer> delivered = new ArrayList<>();
        DefaultSerializer<SourceSplitBase> serializer = new DefaultSerializer<>();
        CountDownLatch prefixPublished = new CountDownLatch(1);
        CountDownLatch backlogQueued = new CountDownLatch(1);
        CountDownLatch failure = new CountDownLatch(1);
        CountDownLatch blockedBatchStarted = new CountDownLatch(1);
        CountDownLatch laterBatchDecoded = new CountDownLatch(1);
        IOException injectedFailure = new IOException("Injected decoder worker failure");
        ThreadPoolExecutor workers =
                new ThreadPoolExecutor(
                        2, 2, 0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>()) {
                    private final AtomicInteger batchCount = new AtomicInteger();

                    @Override
                    protected <T> RunnableFuture<T> newTaskFor(Callable<T> task) {
                        int batch = batchCount.getAndIncrement();
                        return new FutureTask<T>(
                                () -> {
                                    if (batch == 1) {
                                        blockedBatchStarted.countDown();
                                        awaitGate(failure);
                                        throw injectedFailure;
                                    }
                                    return task.call();
                                }) {
                            @Override
                            protected void done() {
                                if (batch == 2 && !isCancelled()) {
                                    laterBatchDecoded.countDown();
                                }
                            }
                        };
                    }
                };

        byte[] checkpoint;
        ExecutorService fetchLoop = Executors.newSingleThreadExecutor();
        try (CheckpointReader original = new CheckpointReader(delivered);
                ParallelBinlogEventDecoder decoder =
                        new ParallelBinlogEventDecoder(4, workers, () -> true)) {
            original.reader.addSplits(
                    List.of(
                            new IncrementalSplit(
                                    CheckpointReader.SPLIT_ID,
                                    List.of(new TableId("test", null, "changes")),
                                    CheckpointReader.offset(4),
                                    null,
                                    List.of())));
            decoder.enqueue(binlog.get(0));
            Future<?> fetching =
                    fetchLoop.submit(
                            () -> {
                                decoder.emitInOrder(
                                        event -> {
                                            original.publish(event);
                                            prefixPublished.countDown();
                                            awaitGate(backlogQueued);
                                        },
                                        error -> fail("Binlog fixture failed to decode", error));
                                return null;
                            });

            awaitGate(prefixPublished);
            original.reader.pollNext(original.collector);
            assertEquals(List.of(41), delivered);
            for (Event event : binlog.subList(1, binlog.size())) {
                decoder.enqueue(event);
            }
            backlogQueued.countDown();
            awaitGate(blockedBatchStarted);
            awaitGate(laterBatchDecoded);

            synchronized (original.collector.getCheckpointLock()) {
                checkpoint = serializer.serialize(original.reader.snapshotState(1L).get(0));
            }
            original.reader.notifyCheckpointComplete(1L);
            assertEquals(100L, checkpointPosition(serializer.deserialize(checkpoint)));
            assertEquals(List.of(41), delivered);
            assertTrue(original.records.isEmpty(), "No queued decode batch may reach the fetcher");

            failure.countDown();
            ExecutionException terminated =
                    assertThrows(ExecutionException.class, () -> fetching.get(5, TimeUnit.SECONDS));
            assertSame(injectedFailure, terminated.getCause().getCause());
        } finally {
            fetchLoop.shutdownNow();
        }

        AtomicBoolean running = new AtomicBoolean(true);
        try (CheckpointReader restored = new CheckpointReader(delivered);
                ParallelBinlogEventDecoder decoder =
                        new ParallelBinlogEventDecoder(
                                2, Executors.defaultThreadFactory(), running::get)) {
            restored.reader.addSplits(List.of(serializer.deserialize(checkpoint)));
            long resumePosition = checkpointPosition(restored.reader.snapshotState(2L).get(0));
            // This in-memory binlog fixture returns the events a fresh replication stream
            // would read after the restored file position.
            for (Event event : binlog) {
                EventHeaderV4 header = event.getHeader();
                if (header.getNextPosition() > resumePosition) {
                    decoder.enqueue(event);
                }
            }
            decoder.emitInOrder(
                    event -> {
                        restored.publish(event);
                        if (event.getHeader() == binlog.get(binlog.size() - 1).getHeader()) {
                            running.set(false);
                        }
                    },
                    error -> fail("Restored binlog fixture failed to decode", error));
            for (int i = 1; i < binlog.size(); i++) {
                restored.reader.pollNext(restored.collector);
            }
            assertEquals(expected, delivered);
            assertEquals(1200L, checkpointPosition(restored.reader.snapshotState(3L).get(0)));
        }
    }

    private static long checkpointPosition(SourceSplitBase split) {
        return ((BinlogOffset) split.asIncrementalSplit().getStartupOffset()).getPosition();
    }

    private static void awaitGate(CountDownLatch gate) {
        try {
            assertTrue(
                    gate.await(5, TimeUnit.SECONDS), "Timed out waiting for the checkpoint gate");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted waiting for the checkpoint gate", e);
        }
    }

    /**
     * Uses the real record emitter and source split state with replication and sink I/O in memory.
     */
    private static final class CheckpointReader implements AutoCloseable {
        private static final String SPLIT_ID = "incremental-split-0";
        private static final String BINLOG = "binlog.000001";
        private static final Schema VALUE_SCHEMA =
                SchemaBuilder.struct()
                        .name("test.Envelope")
                        .field("op", Schema.STRING_SCHEMA)
                        .field("id", Schema.INT32_SCHEMA)
                        .build();
        private final BlockingQueue<RecordsWithSplitIds<SourceRecords>> records =
                new LinkedBlockingQueue<>(16);
        private final Collector<Integer> collector;
        private final IncrementalSourceReader<Integer, SourceConfig> reader;

        @SuppressWarnings("unchecked")
        private CheckpointReader(List<Integer> output) throws Exception {
            this.collector =
                    new Collector<Integer>() {
                        @Override
                        public void collect(Integer value) {
                            output.add(value);
                        }

                        @Override
                        public Object getCheckpointLock() {
                            return this;
                        }
                    };
            SourceReader.Context context =
                    Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
            SourceConfig config = Mockito.mock(SourceConfig.class);
            Mockito.when(config.getStartupConfig())
                    .thenReturn(new StartupConfig(StartupMode.INITIAL, null, null, null));
            DebeziumDeserializationSchema<Integer> schema =
                    Mockito.mock(DebeziumDeserializationSchema.class);
            Mockito.doAnswer(
                            invocation -> {
                                SourceRecord record = invocation.getArgument(0);
                                Collector<Integer> target = invocation.getArgument(1);
                                target.collect(((Struct) record.value()).getInt32("id"));
                                return null;
                            })
                    .when(schema)
                    .deserialize(Mockito.any(), Mockito.any());
            IncrementalSourceSplitReader<SourceConfig> fetcher =
                    Mockito.mock(IncrementalSourceSplitReader.class);
            CountDownLatch stop = new CountDownLatch(1);
            Mockito.when(fetcher.fetch())
                    .thenAnswer(
                            ignored -> {
                                stop.await();
                                return new RecordsBySplits<>(Map.of(), Set.of());
                            });
            Mockito.doAnswer(
                            ignored -> {
                                stop.countDown();
                                return null;
                            })
                    .when(fetcher)
                    .wakeUp();
            OffsetFactory offsets = Mockito.mock(OffsetFactory.class);
            Mockito.when(offsets.specific(Mockito.anyMap()))
                    .thenAnswer(
                            invocation -> {
                                Map<String, String> offset = invocation.getArgument(0);
                                return new BinlogOffset(offset);
                            });
            reader =
                    new IncrementalSourceReader<>(
                            Mockito.mock(DataSourceDialect.class),
                            records,
                            () -> fetcher,
                            new IncrementalSourceRecordEmitter<>(schema, offsets, context),
                            new SourceReaderOptions(ReadonlyConfig.fromMap(Map.of())),
                            context,
                            config,
                            schema);
        }

        @Override
        public void close() {
            reader.close();
        }

        private void publish(Event event) {
            EventHeaderV4 header = event.getHeader();
            WriteRowsEventData insert = event.getData();
            int id = ((Number) insert.getRows().get(0)[0]).intValue();
            SourceRecord record =
                    new SourceRecord(
                            Map.of("server", "test"),
                            offset(header.getNextPosition()).getOffset(),
                            "test",
                            null,
                            null,
                            VALUE_SCHEMA,
                            new Struct(VALUE_SCHEMA).put("op", "c").put("id", id));
            records.add(
                    new RecordsBySplits<>(
                            Map.of(SPLIT_ID, List.of(new SourceRecords(List.of(record)))),
                            Set.of()));
        }

        private static BinlogOffset offset(long position) {
            return new BinlogOffset(BINLOG, position);
        }
    }

    private static Event rowEvent(
            EventDeserializer parser, EventType type, int width, int... values) throws IOException {
        byte[] body = rowBody(type, width, values);
        EventHeaderV4 header = header(type);
        header.setEventLength(header.getHeaderLength() + body.length);
        EventData data =
                parser.getEventDataDeserializer(type).deserialize(new ByteArrayInputStream(body));
        return new Event(header, data);
    }

    private static byte[] rowBody(EventType type, int width, int... values) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeLong(TABLE_ID, 6);
        bytes.writeInteger(0, 2);
        bytes.writeInteger(2, 2);
        bytes.write(1);
        bytes.write(1);
        if (type == EventType.EXT_UPDATE_ROWS) {
            bytes.write(1);
        }
        for (int value : values) {
            bytes.write(0);
            bytes.writeInteger(value, width);
        }
        return bytes.toByteArray();
    }

    private static EventHeaderV4 header(EventType type) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        header.setEventLength(header.getHeaderLength());
        return header;
    }

    private static TableMapEventData tableMap(ColumnType columnType) {
        TableMapEventData map = new TableMapEventData();
        map.setTableId(TABLE_ID);
        map.setColumnTypes(new byte[] {(byte) columnType.getCode()});
        map.setColumnMetadata(new int[1]);
        return map;
    }
}
