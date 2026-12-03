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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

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
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.io.ByteArrayOutputStream;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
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

    private static Event rowEvent(
            EventDeserializer parser, EventType type, int width, int... values) throws IOException {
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
        byte[] body = bytes.toByteArray();
        EventHeaderV4 header = header(type);
        header.setEventLength(header.getHeaderLength() + body.length);
        EventData data =
                parser.getEventDataDeserializer(type).deserialize(new ByteArrayInputStream(body));
        return new Event(header, data);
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
