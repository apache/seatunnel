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

package org.apache.seatunnel.connectors.seatunnel.bigtable.source;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.bigtable.client.BigtableClient;
import org.apache.seatunnel.connectors.seatunnel.bigtable.config.BigtableParameters;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.google.api.gax.rpc.ServerStream;
import com.google.cloud.bigtable.data.v2.BigtableDataClient;
import com.google.cloud.bigtable.data.v2.models.Query;
import com.google.cloud.bigtable.data.v2.models.Row;
import com.google.cloud.bigtable.data.v2.models.RowCell;
import com.google.protobuf.ByteString;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link BigtableSourceReader}.
 *
 * <p>Covers:
 *
 * <ul>
 *   <li>Checkpoint state includes the in-flight split (Issue 1 fix)
 *   <li>Streaming read path — rows emitted via forEach, not buffered (Issue 2 fix)
 *   <li>rowkey_column config drives row-key field mapping (Issue 3 fix)
 * </ul>
 */
class BigtableSourceReaderTest {

    private BigtableClient mockClient;
    private BigtableDataClient mockDataClient;
    private SourceReader.Context mockContext;
    private SeaTunnelRowType rowType;
    private BigtableParameters parameters;

    @BeforeEach
    void setUp() {
        mockClient = mock(BigtableClient.class);
        mockDataClient = mock(BigtableDataClient.class);
        when(mockClient.getDataClient()).thenReturn(mockDataClient);

        mockContext = mock(SourceReader.Context.class);

        rowType =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });

        parameters = BigtableParameters.builder().projectId("p").instanceId("i").table("t").build();
    }

    /** Matches production lifecycle: open() initializes the client before pollNext(). */
    private BigtableSourceReader createOpenedReader(
            BigtableParameters params, SeaTunnelRowType type) throws Exception {
        BigtableSourceReader reader =
                new BigtableSourceReader(params, mockContext, type, mockClient);
        reader.open();
        return reader;
    }

    @SuppressWarnings("unchecked")
    private void mockReadStream(Runnable duringForEach) {
        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            if (duringForEach != null) {
                                duringForEach.run();
                            }
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);
    }

    // -------------------------------------------------------------------------
    // Issue 1: snapshotState must include the currently-being-read split
    // -------------------------------------------------------------------------

    /**
     * When a split is being read (between addSplits and end of readSplit), snapshotState must
     * include it so that a failover can re-enqueue it.
     */
    @Test
    void testSnapshotStateIncludesInFlightSplit() throws Exception {
        BigtableSourceSplit split = new BigtableSourceSplit(0, "a", "z");
        final List<BigtableSourceSplit>[] capturedState = new List[1];

        BigtableSourceReader reader = createOpenedReader(parameters, rowType);
        reader.addSplits(Collections.singletonList(split));

        mockReadStream(() -> capturedState[0] = reader.snapshotState(1L));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        assertTrue(
                capturedState[0].stream().anyMatch(s -> s.splitId().equals(split.splitId())),
                "snapshotState taken during readSplit() must include the in-flight split");
    }

    /**
     * Checkpoint taken mid-scan must persist the last emitted rowkey so failover can resume inside
     * the split instead of re-scanning from split start.
     */
    @SuppressWarnings("unchecked")
    @Test
    void testSnapshotStateCapturesLastReadRowKeyDuringScan() throws Exception {
        BigtableSourceSplit split = new BigtableSourceSplit(0, "a", "z");
        final List<BigtableSourceSplit>[] capturedState = new List[1];

        Row fakeRow = mock(Row.class);
        RowCell cell = mock(RowCell.class);
        when(cell.getFamily()).thenReturn("cf");
        when(cell.getQualifier()).thenReturn(ByteString.copyFromUtf8("name"));
        when(cell.getValue()).thenReturn(ByteString.copyFromUtf8("bob"));
        when(fakeRow.getCells()).thenReturn(Collections.singletonList(cell));
        when(fakeRow.getKey()).thenReturn(ByteString.copyFromUtf8("row-490"));

        BigtableSourceReader reader = createOpenedReader(parameters, rowType);
        reader.addSplits(Collections.singletonList(split));

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            capturedState[0] = reader.snapshotState(99L);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        assertEquals(1, capturedState[0].size());
        assertEquals("row-490", capturedState[0].get(0).getLastReadRowKey());
        assertEquals("row-490", capturedState[0].get(0).getResumeStartRowKey());
    }

    /**
     * A split restored from checkpoint with {@code lastReadRowKey} must use that key as the scan
     * start when {@link BigtableSourceReader} issues the read request.
     */
    @SuppressWarnings("unchecked")
    @Test
    void testRestoredSplitResumesFromLastReadRowKey() throws Exception {
        BigtableSourceSplit restoredSplit = new BigtableSourceSplit(0, "a", "z", "row-490");

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(invocation -> null).when(fakeStream).forEach(any());
        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        when(mockDataClient.readRows(queryCaptor.capture())).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(parameters, rowType);
        reader.addSplits(Collections.singletonList(restoredSplit));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        assertEquals("row-490", restoredSplit.getResumeStartRowKey());
        assertTrue(
                queryCaptor.getValue().toString().contains("row-490"),
                "Query should scan from restored lastReadRowKey");
    }

    /**
     * After readSplit() completes, currentSplit is cleared. A snapshot taken after that must NOT
     * re-include the already-finished split.
     */
    @Test
    void testSnapshotStateAfterReadDoesNotDuplicateSplit() throws Exception {
        BigtableSourceSplit split = new BigtableSourceSplit(0, "", "");

        BigtableSourceReader reader = createOpenedReader(parameters, rowType);
        reader.addSplits(Collections.singletonList(split));

        mockReadStream(null);

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        List<BigtableSourceSplit> state = reader.snapshotState(2L);
        assertTrue(state.isEmpty(), "State after completed read must be empty");
    }

    // -------------------------------------------------------------------------
    // Issue 2: rows must be emitted via streaming forEach, not buffered
    // -------------------------------------------------------------------------

    /**
     * Verifies that each row is emitted individually via output.collect() inside the forEach
     * lambda, rather than being buffered first.
     */
    @SuppressWarnings("unchecked")
    @Test
    void testRowsEmittedStreamingNotBuffered() throws Exception {
        BigtableSourceSplit split = new BigtableSourceSplit(0, "", "");

        Row fakeRow = mock(Row.class);
        RowCell cell = mock(RowCell.class);
        when(cell.getFamily()).thenReturn("cf");
        when(cell.getQualifier()).thenReturn(ByteString.copyFromUtf8("name"));
        when(cell.getValue()).thenReturn(ByteString.copyFromUtf8("alice"));
        when(fakeRow.getCells()).thenReturn(Collections.singletonList(cell));
        when(fakeRow.getKey()).thenReturn(ByteString.copyFromUtf8("row-1"));

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(parameters, rowType);
        reader.addSplits(Collections.singletonList(split));

        Object lock = new Object();
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(lock);

        reader.pollNext(collector);

        ArgumentCaptor<SeaTunnelRow> captor = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(collector).collect(captor.capture());
        assertEquals("alice", captor.getValue().getField(1));
    }

    // -------------------------------------------------------------------------
    // Issue 3: rowkey_column config drives field mapping
    // -------------------------------------------------------------------------

    /**
     * When rowkey_column is configured, the named field should receive the row key value, not the
     * default literal "rowkey".
     */
    @SuppressWarnings("unchecked")
    @Test
    void testRowkeyColumnConfigMapsCorrectField() throws Exception {
        SeaTunnelRowType customRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "cf:value"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.STRING_TYPE, BasicType.STRING_TYPE
                        });

        BigtableParameters paramsWithRowkeyCol =
                BigtableParameters.builder()
                        .projectId("p")
                        .instanceId("i")
                        .table("t")
                        .rowkeyColumns(Collections.singletonList("id"))
                        .build();

        Row fakeRow = mock(Row.class);
        RowCell cell = mock(RowCell.class);
        when(cell.getFamily()).thenReturn("cf");
        when(cell.getQualifier()).thenReturn(ByteString.copyFromUtf8("value"));
        when(cell.getValue()).thenReturn(ByteString.copyFromUtf8("hello"));
        when(fakeRow.getCells()).thenReturn(Collections.singletonList(cell));
        when(fakeRow.getKey()).thenReturn(ByteString.copyFromUtf8("my-key"));

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(paramsWithRowkeyCol, customRowType);
        reader.addSplits(Collections.singletonList(new BigtableSourceSplit(0, "", "")));

        Object lock = new Object();
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(lock);

        reader.pollNext(collector);

        ArgumentCaptor<SeaTunnelRow> captor = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(collector).collect(captor.capture());
        assertEquals("my-key", captor.getValue().getField(0));
        assertEquals("hello", captor.getValue().getField(1));
    }

    /**
     * The row-type to cell mapping is resolved once per reader, so every declared column must still
     * be filled from the cell of its own family, the latest version must win, and columns without a
     * cell must stay null.
     */
    @SuppressWarnings("unchecked")
    @Test
    void testConvertRowMapsDeclaredColumnsPerFamily() throws Exception {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:name", "cf2:name", "cf:age", "cf:absent"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.STRING_TYPE
                        });

        Row fakeRow =
                Row.create(
                        ByteString.copyFromUtf8("row-1"),
                        java.util.Arrays.asList(
                                RowCell.create(
                                        "cf",
                                        ByteString.copyFromUtf8("name"),
                                        2_000L,
                                        Collections.emptyList(),
                                        ByteString.copyFromUtf8("latest")),
                                RowCell.create(
                                        "cf",
                                        ByteString.copyFromUtf8("name"),
                                        1_000L,
                                        Collections.emptyList(),
                                        ByteString.copyFromUtf8("stale")),
                                RowCell.create(
                                        "cf2",
                                        ByteString.copyFromUtf8("name"),
                                        2_000L,
                                        Collections.emptyList(),
                                        ByteString.copyFromUtf8("other-family")),
                                RowCell.create(
                                        "cf",
                                        ByteString.copyFromUtf8("age"),
                                        2_000L,
                                        Collections.emptyList(),
                                        ByteString.copyFrom(
                                                java.nio.ByteBuffer.allocate(4)
                                                        .putInt(42)
                                                        .array())),
                                RowCell.create(
                                        "cf",
                                        ByteString.copyFromUtf8("undeclared"),
                                        2_000L,
                                        Collections.emptyList(),
                                        ByteString.copyFromUtf8("ignored"))));

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(parameters, type);
        reader.addSplits(Collections.singletonList(new BigtableSourceSplit(0, "", "")));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        ArgumentCaptor<SeaTunnelRow> captor = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(collector).collect(captor.capture());
        SeaTunnelRow row = captor.getValue();
        assertEquals("row-1", row.getField(0));
        assertEquals("latest", row.getField(1));
        assertEquals("other-family", row.getField(2));
        assertEquals(42, row.getField(3));
        assertNull(row.getField(4));
    }
    /**
     * Every supported field type must be decoded from its cell encoding, including the numeric
     * types that are read directly from the cell instead of a copied byte array.
     */
    @SuppressWarnings("unchecked")
    @Test
    void testConvertRowDecodesAllSupportedFieldTypes() throws Exception {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {
                            "rowkey",
                            "cf:tiny",
                            "cf:small",
                            "cf:int",
                            "cf:big",
                            "cf:float",
                            "cf:double",
                            "cf:bool",
                            "cf:bytes",
                            "cf:dec",
                            "cf:date",
                            "cf:time",
                            "cf:ts",
                            "cf:str"
                        },
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            PrimitiveByteArrayType.INSTANCE,
                            new DecimalType(10, 2),
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            BasicType.STRING_TYPE
                        });

        Row fakeRow =
                Row.create(
                        ByteString.copyFromUtf8("row-1"),
                        Arrays.asList(
                                cell("tiny", new byte[] {7}),
                                cell("small", new byte[] {1, 2}),
                                cell("int", ByteBuffer.allocate(4).putInt(123456).array()),
                                cell("big", ByteBuffer.allocate(8).putLong(9876543210L).array()),
                                cell("float", ByteBuffer.allocate(4).putFloat(1.5F).array()),
                                cell("double", ByteBuffer.allocate(8).putDouble(2.25D).array()),
                                cell("bool", new byte[] {1}),
                                cell("bytes", new byte[] {1, 2, 3}),
                                cell(
                                        "dec",
                                        "123.45".getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                                cell(
                                        "date",
                                        "2026-11-30"
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                                cell(
                                        "time",
                                        "23:45:01"
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                                cell(
                                        "ts",
                                        "2026-11-30 23:45:01"
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8)),
                                cell(
                                        "str",
                                        "hello"
                                                .getBytes(
                                                        java.nio.charset.StandardCharsets.UTF_8))));

        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(parameters, type);
        reader.addSplits(Collections.singletonList(new BigtableSourceSplit(0, "", "")));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());

        reader.pollNext(collector);

        ArgumentCaptor<SeaTunnelRow> captor = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(collector).collect(captor.capture());
        SeaTunnelRow row = captor.getValue();
        assertEquals("row-1", row.getField(0));
        assertEquals((byte) 7, row.getField(1));
        assertEquals((short) 258, row.getField(2));
        assertEquals(123456, row.getField(3));
        assertEquals(9876543210L, row.getField(4));
        assertEquals(1.5F, row.getField(5));
        assertEquals(2.25D, row.getField(6));
        assertEquals(true, row.getField(7));
        assertEquals(
                Arrays.toString(new byte[] {1, 2, 3}), Arrays.toString((byte[]) row.getField(8)));
        assertEquals(new BigDecimal("123.45"), row.getField(9));
        assertEquals(LocalDate.of(2026, 11, 30), row.getField(10));
        assertEquals(LocalTime.of(23, 45, 1), row.getField(11));
        assertEquals(LocalDateTime.of(2026, 11, 30, 23, 45, 1), row.getField(12));
        assertEquals("hello", row.getField(13));
    }

    /**
     * A Bigtable qualifier is arbitrary bytes, so a configured field name that carries the Unicode
     * replacement character used to select a non-UTF-8 qualifier through replacement decoding. The
     * byte lookup must keep that existing configuration working instead of silently dropping the
     * value.
     */
    @Test
    void testMalformedQualifierStillMatchesTheConfiguredReplacementCharacterName()
            throws Exception {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:na\uFFFDme"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        byte[] malformed = new byte[] {'n', 'a', (byte) 0xFE, 'm', 'e'};

        SeaTunnelRow row =
                readSingleRow(
                        type,
                        Row.create(
                                ByteString.copyFromUtf8("row-1"),
                                Collections.singletonList(
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFrom(malformed),
                                                2_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("legacy")))));

        assertEquals("legacy", row.getField(1));
    }

    /**
     * A configured qualifier that cannot round-trip through UTF-8 (an unpaired surrogate) is
     * encoded as a different byte sequence. The reader must keep the previous missing-cell behavior
     * for such a name instead of letting a real cell that holds the substituted bytes populate the
     * field, as the old decoded-name comparison could never match the original Java string.
     */
    @Test
    void testUnrepresentableDeclaredQualifierDoesNotAliasSubstitutedBytes() throws Exception {
        String declaredQualifier = "na" + Character.MIN_HIGH_SURROGATE + "me";
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:" + declaredQualifier},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});

        SeaTunnelRow row =
                readSingleRow(
                        type,
                        Row.create(
                                ByteString.copyFromUtf8("row-1"),
                                Collections.singletonList(
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFromUtf8("na?me"),
                                                2_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("leaked")))));

        assertNull(row.getField(1));
    }

    /**
     * An exact UTF-8 qualifier and a malformed qualifier can both map to the same configured name.
     * The reader keeps the first cell it encounters in row order, whatever lookup matched it, so
     * with the exact cell first the exact value is the one the row carries.
     */
    @Test
    void testFirstCellInRowOrderWinsBetweenExactAndMalformedQualifiers() throws Exception {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:na\uFFFDme"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        byte[] malformed = new byte[] {'n', 'a', (byte) 0xFE, 'm', 'e'};

        SeaTunnelRow row =
                readSingleRow(
                        type,
                        Row.create(
                                ByteString.copyFromUtf8("row-1"),
                                Arrays.asList(
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFromUtf8("na\uFFFDme"),
                                                2_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("exact")),
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFrom(malformed),
                                                1_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("legacy")))));

        assertEquals("exact", row.getField(1));
    }

    /**
     * The reversed order of the case above: the malformed qualifier comes first even though it is
     * the older cell. The reader does not re-rank matches, so the legacy-decoded match supplies the
     * value and the later exact cell is ignored. This pins the first-match result the reader
     * inherited from the previous implementation for either input order.
     */
    @Test
    void testFirstCellInRowOrderWinsWhenTheMalformedQualifierComesFirst() throws Exception {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"rowkey", "cf:na\uFFFDme"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        byte[] malformed = new byte[] {'n', 'a', (byte) 0xFE, 'm', 'e'};

        SeaTunnelRow row =
                readSingleRow(
                        type,
                        Row.create(
                                ByteString.copyFromUtf8("row-1"),
                                Arrays.asList(
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFrom(malformed),
                                                1_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("legacy")),
                                        RowCell.create(
                                                "cf",
                                                ByteString.copyFromUtf8("na\uFFFDme"),
                                                2_000L,
                                                Collections.emptyList(),
                                                ByteString.copyFromUtf8("exact")))));

        assertEquals("legacy", row.getField(1));
    }

    @SuppressWarnings("unchecked")
    private SeaTunnelRow readSingleRow(SeaTunnelRowType type, Row fakeRow) throws Exception {
        ServerStream<Row> fakeStream = mock(ServerStream.class);
        Mockito.doAnswer(
                        invocation -> {
                            Consumer<Row> action = invocation.getArgument(0);
                            action.accept(fakeRow);
                            return null;
                        })
                .when(fakeStream)
                .forEach(any());
        when(mockDataClient.readRows(any(Query.class))).thenReturn(fakeStream);

        BigtableSourceReader reader = createOpenedReader(parameters, type);
        reader.addSplits(Collections.singletonList(new BigtableSourceSplit(0, "", "")));

        Collector<SeaTunnelRow> collector = mock(Collector.class);
        when(collector.getCheckpointLock()).thenReturn(new Object());
        reader.pollNext(collector);

        ArgumentCaptor<SeaTunnelRow> captor = ArgumentCaptor.forClass(SeaTunnelRow.class);
        verify(collector).collect(captor.capture());
        return captor.getValue();
    }

    private static RowCell cell(String qualifier, byte[] value) {
        return RowCell.create(
                "cf",
                ByteString.copyFromUtf8(qualifier),
                2_000L,
                Collections.emptyList(),
                ByteString.copyFrom(value));
    }
}
