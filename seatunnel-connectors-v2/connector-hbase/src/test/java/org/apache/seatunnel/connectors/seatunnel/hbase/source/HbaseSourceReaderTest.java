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

package org.apache.seatunnel.connectors.seatunnel.hbase.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hbase.client.HbaseClient;
import org.apache.seatunnel.connectors.seatunnel.hbase.config.HbaseParameters;

import org.apache.hadoop.hbase.KeyValue;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.ResultScanner;
import org.apache.hadoop.hbase.util.Bytes;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class HbaseSourceReaderTest {

    private static class CountingCollector implements Collector<SeaTunnelRow> {
        private final Object checkpointLock = new Object();
        private int count;

        @Override
        public void collect(SeaTunnelRow record) {
            count++;
        }

        @Override
        public Object getCheckpointLock() {
            return checkpointLock;
        }

        public int getCount() {
            return count;
        }
    }

    private static class RecordingCollector implements Collector<SeaTunnelRow> {
        private final Object checkpointLock = new Object();
        private final List<SeaTunnelRow> rows = new ArrayList<>();

        @Override
        public void collect(SeaTunnelRow record) {
            rows.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return checkpointLock;
        }
    }

    @Test
    void testPollNextReadsAllSplits() throws Exception {
        HbaseParameters hbaseParameters = mock(HbaseParameters.class);
        when(hbaseParameters.getTable()).thenReturn("test_table");

        SourceReader.Context readerContext = mock(SourceReader.Context.class);
        HbaseClient hbaseClient = mock(HbaseClient.class);

        SeaTunnelRowType seaTunnelRowType =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf1:id", "cf1:name"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });

        HbaseSourceReader reader =
                new HbaseSourceReader(
                        hbaseParameters, readerContext, seaTunnelRowType, hbaseClient);

        HbaseSourceSplit split0 = new HbaseSourceSplit(0, Bytes.toBytes("a"), Bytes.toBytes("b"));
        HbaseSourceSplit split1 = new HbaseSourceSplit(1, Bytes.toBytes("b"), Bytes.toBytes("c"));

        Result result0 = mock(Result.class);
        when(result0.getRow()).thenReturn(Bytes.toBytes("row0"));
        when(result0.getValue(any(byte[].class), any(byte[].class)))
                .thenReturn(Bytes.toBytes("v0"));

        Result result1 = mock(Result.class);
        when(result1.getRow()).thenReturn(Bytes.toBytes("row1"));
        when(result1.getValue(any(byte[].class), any(byte[].class)))
                .thenReturn(Bytes.toBytes("v1"));

        ResultScanner scanner0 = mock(ResultScanner.class);
        when(scanner0.iterator()).thenReturn(Arrays.asList(result0).iterator());
        ResultScanner scanner1 = mock(ResultScanner.class);
        when(scanner1.iterator()).thenReturn(Arrays.asList(result1).iterator());

        when(hbaseClient.scan(eq(split0), eq(hbaseParameters), anyList())).thenReturn(scanner0);
        when(hbaseClient.scan(eq(split1), eq(hbaseParameters), anyList())).thenReturn(scanner1);

        reader.addSplits(Arrays.asList(split0, split1));
        reader.handleNoMoreSplits();

        CountingCollector collector = new CountingCollector();
        reader.pollNext(collector);
        reader.pollNext(collector);
        reader.pollNext(collector);

        assertEquals(2, collector.getCount());
        verify(hbaseClient, times(1)).scan(eq(split0), eq(hbaseParameters), anyList());
        verify(hbaseClient, times(1)).scan(eq(split1), eq(hbaseParameters), anyList());
        verify(scanner0, times(1)).close();
        verify(scanner1, times(1)).close();
        verify(readerContext, times(1)).signalNoMoreElement();
    }

    @Test
    void testPollNextReassemblesBatchedRows() throws Exception {
        HbaseParameters parameters = HbaseParameters.builder().table("test_table").batch(1).build();
        HbaseSourceSplit split = new HbaseSourceSplit(0, Bytes.toBytes("a"), Bytes.toBytes("z"));
        HbaseClient client = mock(HbaseClient.class);
        ResultScanner scanner = mock(ResultScanner.class);
        // A full batch may still be the last one for a key, even at the end of the scan.
        List<Result> results =
                Arrays.asList(
                        cellBatch("rk1", "a", "A", true),
                        cellBatch("rk1", "b", "B", false),
                        cellBatch("rk2", "b", "C", true),
                        cellBatch("rk3", "a", "D", true),
                        cellBatch("rk3", "b", "E", true));
        when(scanner.iterator()).thenReturn(results.iterator());
        when(client.scan(split, parameters, Arrays.asList("f:a", "f:b"))).thenReturn(scanner);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "f:a", "f:b"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });
        HbaseSourceReader reader =
                new HbaseSourceReader(
                        parameters, mock(SourceReader.Context.class), rowType, client);
        reader.addSplits(Collections.singletonList(split));
        RecordingCollector collector = new RecordingCollector();

        reader.pollNext(collector);

        assertEquals(3, collector.rows.size());
        assertArrayEquals(new Object[] {"rk1", "A", "B"}, collector.rows.get(0).getFields());
        assertArrayEquals(new Object[] {"rk2", null, "C"}, collector.rows.get(1).getFields());
        assertArrayEquals(new Object[] {"rk3", "D", "E"}, collector.rows.get(2).getFields());
    }

    @Test
    void testReplaySplitAfterFailureBetweenBatches() throws Exception {
        HbaseParameters parameters = HbaseParameters.builder().table("test_table").batch(1).build();
        HbaseSourceSplit split = new HbaseSourceSplit(0, Bytes.toBytes("a"), Bytes.toBytes("z"));
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "f:a", "f:b"},
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });
        Result first = cellBatch("rk1", "a", "A", false);
        Result fragment = cellBatch("rk2", "a", "B", true);
        ResultScanner interrupted = mock(ResultScanner.class, CALLS_REAL_METHODS);
        when(interrupted.next())
                .thenReturn(first, fragment)
                .thenThrow(new IOException("scan interrupted"));
        ResultScanner retry = mock(ResultScanner.class);
        when(retry.iterator())
                .thenReturn(
                        Arrays.asList(first, fragment, cellBatch("rk2", "b", "C", false))
                                .iterator());
        HbaseClient client = mock(HbaseClient.class);
        when(client.scan(split, parameters, Arrays.asList("f:a", "f:b")))
                .thenReturn(interrupted, retry);
        SourceReader.Context context = mock(SourceReader.Context.class);
        RecordingCollector output = new RecordingCollector();
        List<HbaseSourceSplit> pending;
        try (HbaseSourceReader reader =
                new HbaseSourceReader(parameters, context, rowType, client)) {
            reader.addSplits(Collections.singletonList(split));
            pending = reader.snapshotState(1L);
            assertThrows(UncheckedIOException.class, () -> reader.pollNext(output));
            verify(interrupted).close();
            assertEquals(1, output.rows.size());
            assertArrayEquals(new Object[] {"rk1", "A", null}, output.rows.get(0).getFields());
        }

        // The whole split is replayed. An append-only sink sees the completed prefix twice,
        // but the interrupted row must appear only once, with both cells.
        try (HbaseSourceReader reader =
                new HbaseSourceReader(parameters, context, rowType, client)) {
            reader.addSplits(pending);
            reader.pollNext(output);
            verify(retry).close();
            assertEquals(3, output.rows.size());
            assertArrayEquals(new Object[] {"rk1", "A", null}, output.rows.get(1).getFields());
            assertArrayEquals(new Object[] {"rk2", "B", "C"}, output.rows.get(2).getFields());
        }
    }

    private static Result cellBatch(
            String rowKey, String qualifier, String value, boolean mayHaveMoreCells) {
        KeyValue cell =
                new KeyValue(
                        Bytes.toBytes(rowKey),
                        Bytes.toBytes("f"),
                        Bytes.toBytes(qualifier),
                        Bytes.toBytes(value));
        return Result.create(Collections.singletonList(cell), null, false, mayHaveMoreCells);
    }

    @Test
    void testPollNextResolvesDeclaredColumnsAndTypedCells() throws Exception {
        HbaseParameters hbaseParameters = mock(HbaseParameters.class);
        when(hbaseParameters.getTable()).thenReturn("test_table");

        SourceReader.Context readerContext = mock(SourceReader.Context.class);
        HbaseClient hbaseClient = mock(HbaseClient.class);

        // The row type deliberately does not start with the row key and mixes two families, so a
        // wrong family/qualifier resolution would produce nulls instead of the expected values.
        SeaTunnelRowType seaTunnelRowType =
                new SeaTunnelRowType(
                        new String[] {
                            "cf1:name",
                            "rowkey",
                            "cf2:create_date",
                            "cf2:create_time",
                            "cf1:update_ts"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });

        byte[] rowKey = Bytes.toBytes("row-1");
        Result result =
                Result.create(
                        Arrays.asList(
                                // Result.create keeps the given order, so cells must stay sorted by
                                // family and qualifier for lookups to work.
                                new KeyValue(
                                        rowKey,
                                        Bytes.toBytes("cf1"),
                                        Bytes.toBytes("name"),
                                        Bytes.toBytes("alice")),
                                new KeyValue(
                                        rowKey,
                                        Bytes.toBytes("cf1"),
                                        Bytes.toBytes("update_ts"),
                                        Bytes.toBytes("2026-11-30 08:30:00")),
                                new KeyValue(
                                        rowKey,
                                        Bytes.toBytes("cf2"),
                                        Bytes.toBytes("create_date"),
                                        Bytes.toBytes("2026-11-30")),
                                new KeyValue(
                                        rowKey,
                                        Bytes.toBytes("cf2"),
                                        Bytes.toBytes("create_time"),
                                        Bytes.toBytes("08:30:00"))));

        HbaseSourceSplit split = new HbaseSourceSplit(0, Bytes.toBytes("a"), Bytes.toBytes("b"));
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
        when(hbaseClient.scan(eq(split), eq(hbaseParameters), anyList())).thenReturn(scanner);

        HbaseSourceReader reader =
                new HbaseSourceReader(
                        hbaseParameters, readerContext, seaTunnelRowType, hbaseClient);
        reader.addSplits(Collections.singletonList(split));
        reader.handleNoMoreSplits();

        RecordingCollector collector = new RecordingCollector();
        reader.pollNext(collector);

        assertEquals(1, collector.rows.size());
        SeaTunnelRow row = collector.rows.get(0);
        assertEquals("alice", row.getField(0));
        assertEquals("row-1", row.getField(1));
        assertEquals(LocalDate.of(2026, 11, 30), row.getField(2));
        assertEquals(LocalTime.of(8, 30, 0), row.getField(3));
        assertEquals(LocalDateTime.of(2026, 11, 30, 8, 30, 0), row.getField(4));
    }

    @Test
    void testTrailingSeparatorResolvesTheSameQualifierAsTheScan() throws Exception {
        HbaseParameters hbaseParameters = mock(HbaseParameters.class);
        when(hbaseParameters.getTable()).thenReturn("test_table");

        SourceReader.Context readerContext = mock(SourceReader.Context.class);
        HbaseClient hbaseClient = mock(HbaseClient.class);

        // "cf1:name:" is accepted by the historical validation because the one-argument split
        // drops the trailing empty token. The scan requests "name", so the reader must look up the
        // same qualifier instead of the literal "name:".
        SeaTunnelRowType seaTunnelRowType =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf1:name:"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});

        byte[] rowKey = Bytes.toBytes("row-1");
        Result result =
                Result.create(
                        Collections.singletonList(
                                new KeyValue(
                                        rowKey,
                                        Bytes.toBytes("cf1"),
                                        Bytes.toBytes("name"),
                                        Bytes.toBytes("alice"))));

        HbaseSourceSplit split = new HbaseSourceSplit(0, Bytes.toBytes("a"), Bytes.toBytes("b"));
        ResultScanner scanner = mock(ResultScanner.class);
        when(scanner.iterator()).thenReturn(Collections.singletonList(result).iterator());
        when(hbaseClient.scan(eq(split), eq(hbaseParameters), anyList())).thenReturn(scanner);

        HbaseSourceReader reader =
                new HbaseSourceReader(
                        hbaseParameters, readerContext, seaTunnelRowType, hbaseClient);
        reader.addSplits(Collections.singletonList(split));
        reader.handleNoMoreSplits();

        RecordingCollector collector = new RecordingCollector();
        reader.pollNext(collector);

        assertEquals(1, collector.rows.size());
        assertEquals("alice", collector.rows.get(0).getField(1));
    }
}
