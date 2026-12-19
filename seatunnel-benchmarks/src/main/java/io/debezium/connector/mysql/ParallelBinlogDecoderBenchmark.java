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

import org.apache.seatunnel.benchmark.BenchmarkBase;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.TableMapEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.ColumnType;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import com.github.shyiko.mysql.binlog.io.ByteArrayOutputStream;

import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** Compares the MySQL CDC synchronous and FIFO decoders using identical prepared binlog frames. */
@Threads(1)
@Fork(1)
@Warmup(iterations = 2, time = 1)
@Measurement(iterations = 3, time = 1)
@OutputTimeUnit(TimeUnit.SECONDS)
public class ParallelBinlogDecoderBenchmark extends BenchmarkBase {
    private static final int EVENT_COUNT = 128;
    private static final int ROWS_PER_EVENT = 16;
    private static final int INVOCATION_ROWS = EVENT_COUNT * ROWS_PER_EVENT;
    private static final long TABLE_ID = 42L;

    @Param({"1", "2", "3"})
    public int decodeThreads;

    @Param({"24", "460"})
    public int payloadBytes;

    private final AtomicBoolean running = new AtomicBoolean();
    private final Semaphore completed = new Semaphore(0);
    private EventDeserializer parser;
    private byte[][] frames;
    private byte[] expectedPayload;
    private int rowsEmitted;
    private volatile Exception failure;
    private ParallelBinlogEventDecoder parallel;
    private ExecutorService emitter;

    @Setup
    public void setup() throws IOException {
        expectedPayload = new byte[payloadBytes];
        Arrays.fill(expectedPayload, (byte) 'x');
        frames = new byte[EVENT_COUNT][];
        for (int index = 0; index < frames.length; index++) {
            frames[index] = rowFrame(index * ROWS_PER_EVENT + 1, expectedPayload);
        }
        TableMapEventData tableMap = new TableMapEventData();
        tableMap.setTableId(TABLE_ID);
        tableMap.setColumnTypes(
                new byte[] {(byte) ColumnType.LONG.getCode(), (byte) ColumnType.VARCHAR.getCode()});
        tableMap.setColumnMetadata(new int[] {0, 512});
        if (decodeThreads > 1) {
            running.set(true);
            parallel =
                    new ParallelBinlogEventDecoder(
                            decodeThreads, Executors.defaultThreadFactory(), running::get);
            emitter = Executors.newSingleThreadExecutor();
            emitter.execute(
                    () -> {
                        try {
                            parallel.emitInOrder(
                                    this::verifyRows,
                                    error -> {
                                        throw new IllegalStateException(error);
                                    });
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            if (running.get()) {
                                recordFailure(e);
                            }
                        } catch (Exception e) {
                            recordFailure(e);
                        }
                    });
        }
        parser =
                parallel == null
                        ? new EventDeserializer()
                        : new EventDeserializer(parallel.frameHeaders());
        ParallelBinlogEventDecoder.configureRows(
                parser, Map.of(TABLE_ID, tableMap), parallel != null);
    }

    /**
     * Measures parsing and ordered delivery. Verifying every identifier and payload also gives both
     * modes the same consumer work and prevents an incomplete batch from counting as success.
     */
    @Benchmark
    @OperationsPerInvocation(INVOCATION_ROWS)
    public void decodeRows() throws Exception {
        for (byte[] frame : frames) {
            Event event = parser.nextEvent(new ByteArrayInputStream(frame));
            if (parallel == null) {
                verifyRows(event);
            } else {
                parallel.enqueue(event);
            }
            if (failure != null) {
                throw failure;
            }
        }
        if (!completed.tryAcquire(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting for the decoded rows");
        }
        if (failure != null) {
            throw failure;
        }
    }

    @TearDown
    public void tearDown() throws InterruptedException {
        running.set(false);
        if (parallel != null) {
            parallel.close();
            emitter.shutdownNow();
            if (!emitter.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Binlog emitter did not stop");
            }
        }
    }

    private void recordFailure(Exception error) {
        failure = error;
        running.set(false);
        completed.release();
    }

    private void verifyRows(Event event) {
        WriteRowsEventData data = event.getData();
        for (Serializable[] row : data.getRows()) {
            if (!Integer.valueOf(++rowsEmitted).equals(row[0])
                    || !Arrays.equals(expectedPayload, (byte[]) row[1])) {
                throw new IllegalStateException("Unexpected binlog row at " + rowsEmitted);
            }
        }
        if (rowsEmitted == INVOCATION_ROWS) {
            rowsEmitted = 0;
            completed.release();
        }
    }

    /** Builds a complete EXT_WRITE_ROWS frame with no checksum for both parsers. */
    private static byte[] rowFrame(int firstId, byte[] payload) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        body.writeLong(TABLE_ID, 6);
        body.writeInteger(0, 2);
        body.writeInteger(2, 2);
        body.write(2);
        body.write(3);
        for (int index = 0; index < ROWS_PER_EVENT; index++) {
            body.write(0);
            body.writeInteger(firstId + index, 4);
            body.writeInteger(payload.length, 2);
            body.write(payload);
        }
        byte[] rowData = body.toByteArray();
        ByteArrayOutputStream frame = new ByteArrayOutputStream();
        frame.writeInteger(0, 4); // Timestamp
        frame.write(30); // EXT_WRITE_ROWS binlog event code
        frame.writeInteger(1, 4); // Server ID
        frame.writeLong(new EventHeaderV4().getHeaderLength() + rowData.length, 4);
        frame.writeInteger(0, 4); // Next position
        frame.writeInteger(0, 2); // Flags
        frame.write(rowData);
        return frame.toByteArray();
    }
}
