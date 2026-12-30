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

package org.apache.seatunnel.connectors.seatunnel.clickhouse.source;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.exception.ClickhouseConnectorException;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.shard.Shard;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.sink.file.ClickhouseTable;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.source.split.ClickhouseSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.clickhouse.util.ClickhouseProxy;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import com.clickhouse.client.ClickHouseColumn;
import com.clickhouse.client.ClickHouseException;
import com.clickhouse.client.ClickHouseNode;
import com.clickhouse.client.ClickHouseRecord;
import com.clickhouse.client.ClickHouseRequest;
import com.clickhouse.client.ClickHouseResponse;
import com.clickhouse.client.ClickHouseValue;
import com.clickhouse.client.data.ClickHouseIntegerValue;
import com.clickhouse.client.data.ClickHouseLongValue;
import com.clickhouse.client.data.ClickHouseSimpleRecord;
import com.clickhouse.client.data.ClickHouseStringValue;
import lombok.extern.slf4j.Slf4j;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@Slf4j
public class ClickhouseValueReaderTest {

    private ClickhouseProxy mockProxy;
    private ClickHouseNode node;

    private ClickhouseValueReader reader;
    private ClickhouseSourceSplit split;
    private SeaTunnelRowType rowType;
    private ClickhouseSourceTable sourceTable;
    private static final int BATCH_SIZE = 10;

    @BeforeEach
    public void init() throws ClickHouseException {
        String[] fieldNames = new String[] {"id", "name", "age"};
        SeaTunnelDataType<?>[] fieldTypes =
                new SeaTunnelDataType<?>[] {
                    BasicType.LONG_TYPE, BasicType.STRING_TYPE, BasicType.INT_TYPE
                };
        rowType = new SeaTunnelRowType(fieldNames, fieldTypes);

        ClickhouseTable mockClickhouseTable = Mockito.mock(ClickhouseTable.class);
        when(mockClickhouseTable.getSortingKey()).thenReturn("id");

        sourceTable =
                ClickhouseSourceTable.builder()
                        .tablePath(TablePath.of("test_db", "test_table"))
                        .batchSize(BATCH_SIZE)
                        .clickhouseTable(mockClickhouseTable)
                        .build();

        node = ClickHouseNode.builder().host("localhost").port(8123).build();

        Shard shard = new Shard(1, 1, node);

        ClickhousePart part1 = new ClickhousePart("part1", "test_db", "test_table", shard);
        ClickhousePart part2 = new ClickhousePart("part2", "test_db", "test_table", shard);
        List<ClickhousePart> parts = Arrays.asList(part1, part2);

        split =
                new ClickhouseSourceSplit(
                        TablePath.of("test_db", "test_table"),
                        TablePath.of("test_db", "test_table"),
                        new ArrayList<>(parts),
                        shard,
                        "",
                        "split-1");

        mockProxy = Mockito.mock(ClickhouseProxy.class, Mockito.RETURNS_DEEP_STUBS);

        initStreamValueReaderMock();

        reader = new ClickhouseValueReader(split, rowType, sourceTable);

        ReflectionUtils.setField(reader, ClickhouseValueReader.class, "proxy", mockProxy);
    }

    @Test
    public void testHasNextWithFullBatch() {
        List<SeaTunnelRow> mockRows = createMockRows(BATCH_SIZE);

        when(mockProxy.batchFetchRecords(any(), eq(sourceTable.getTablePath()), eq(rowType)))
                .thenReturn(mockRows);

        Assertions.assertTrue(reader.hasNext());

        List<SeaTunnelRow> result = reader.next();
        Assertions.assertEquals(BATCH_SIZE, result.size());
        Assertions.assertEquals(0, reader.currentPartIndex);

        // In keyset mode, lastOrderingKeyValues should be updated, offset remains 0
        List<ClickhousePart> parts = new ArrayList<>(split.getParts());
        Assertions.assertNotNull(parts.get(0).getLastOrderingKeyValues());
        Assertions.assertEquals(
                (long) (BATCH_SIZE - 1), parts.get(0).getLastOrderingKeyValues().get(0));
        Assertions.assertFalse(parts.get(0).isEndOfPart());
    }

    @Test
    public void testHasNextWithPartialBatch() {
        // Create mock data
        int partialSize = BATCH_SIZE - 2;
        List<SeaTunnelRow> mockRows = createMockRows(partialSize);

        when(mockProxy.batchFetchRecords(any(), eq(sourceTable.getTablePath()), eq(rowType)))
                .thenReturn(mockRows);

        Assertions.assertTrue(reader.hasNext());

        List<SeaTunnelRow> result = reader.next();
        Assertions.assertEquals(partialSize, result.size());

        // In keyset mode, lastOrderingKeyValues should be updated to last row id, and no EOS
        List<ClickhousePart> parts = new ArrayList<>(split.getParts());
        Assertions.assertNotNull(parts.get(0).getLastOrderingKeyValues());
        Assertions.assertEquals(
                (long) (partialSize - 1), parts.get(0).getLastOrderingKeyValues().get(0));

        Assertions.assertTrue(reader.hasNext());
    }

    @Test
    public void testHasNextWithEmptyBatch() {
        // create empty test data
        List<SeaTunnelRow> mockRows = new ArrayList<>();

        when(mockProxy.batchFetchRecords(any(), eq(sourceTable.getTablePath()), eq(rowType)))
                .thenReturn(mockRows);

        Assertions.assertFalse(reader.hasNext());

        List<SeaTunnelRow> result = reader.next();
        Assertions.assertEquals(0, result.size());

        // Make sure that part is marked as end of part
        List<ClickhousePart> parts = new ArrayList<>(split.getParts());
        Assertions.assertTrue(parts.get(0).isEndOfPart());
        Assertions.assertTrue(parts.get(0).isEndOfPart());

        Assertions.assertEquals(2, reader.currentPartIndex);
    }

    @Test
    public void testHasNextWithMultipleParts() {
        List<SeaTunnelRow> mockRows1 = createMockRows(BATCH_SIZE);

        int partialSize = 5;
        List<SeaTunnelRow> mockRows2 = createMockRows(partialSize);

        List<ClickhousePart> parts = split.getParts();

        // Return different data for different parts
        when(mockProxy.batchFetchRecords(any(), eq(sourceTable.getTablePath()), eq(rowType)))
                .thenAnswer(
                        invocation -> {
                            ClickhousePart part = parts.get(reader.currentPartIndex);
                            if ("part1".equals(part.getName())) {
                                return part.getLastOrderingKeyValues() == null
                                        ? mockRows1
                                        : new ArrayList<>();
                            } else {
                                return part.getLastOrderingKeyValues() == null
                                        ? mockRows2
                                        : new ArrayList<>();
                            }
                        });

        // First part - Full Batch
        Assertions.assertTrue(reader.hasNext());
        List<SeaTunnelRow> result1 = reader.next();
        Assertions.assertEquals(BATCH_SIZE, result1.size());
        Assertions.assertEquals(0, reader.currentPartIndex);

        // Second part - Some Batches
        Assertions.assertTrue(reader.hasNext());
        Assertions.assertTrue(parts.get(0).isEndOfPart());

        List<SeaTunnelRow> result2 = reader.next();
        Assertions.assertEquals(partialSize, result2.size());
        Assertions.assertEquals(1, reader.currentPartIndex);

        // All parts have been processed. hasNext should return false
        Assertions.assertFalse(reader.hasNext());
        Assertions.assertTrue(parts.get(1).isEndOfPart());
    }

    @Test
    public void testPartStrategyReadWithNoSortingKey() {
        ReflectionUtils.setField(
                reader, ClickhouseValueReader.class, "shouldUseStreamReader", true);

        Assertions.assertTrue(reader.hasNext());
        List<SeaTunnelRow> result = reader.next();
        Assertions.assertEquals(BATCH_SIZE, result.size());

        Assertions.assertTrue(reader.hasNext());
        List<SeaTunnelRow> nextResult = reader.next();
        Assertions.assertEquals(BATCH_SIZE, nextResult.size());

        Assertions.assertFalse(reader.hasNext());
    }

    @Test
    public void testSqlStrategyReadWithNoSortingKey() {
        ReflectionUtils.setField(
                sourceTable, ClickhouseSourceTable.class, "isSqlStrategyRead", true);
        ReflectionUtils.setField(
                reader, ClickhouseValueReader.class, "shouldUseStreamReader", true);

        Assertions.assertTrue(reader.hasNext());

        List<SeaTunnelRow> result = reader.next();
        Assertions.assertEquals(BATCH_SIZE, result.size());

        Assertions.assertFalse(reader.hasNext());
    }

    @Test
    public void testSqlStrategyReadWithSortingKey() {
        ReflectionUtils.setField(
                sourceTable, ClickhouseSourceTable.class, "isSqlStrategyRead", true);

        when(sourceTable.getClickhouseTable().getSortingKey()).thenReturn("id");
        sourceTable.setFilterQuery("age > 18");

        // In Keyset mode, we expect multiple batches without relying on sqlOffset
        List<SeaTunnelRow> firstBatch = createMockRows(BATCH_SIZE);
        List<SeaTunnelRow> secondBatch = createMockRows(5);
        List<SeaTunnelRow> emptyBatch = new ArrayList<>();

        // Simulate: first call returns firstBatch, second call returns secondBatch, then empty
        Mockito.when(
                        mockProxy.batchFetchRecords(
                                any(), eq(sourceTable.getTablePath()), eq(rowType)))
                .thenReturn(firstBatch)
                .thenReturn(secondBatch)
                .thenReturn(emptyBatch);

        Assertions.assertTrue(reader.hasNext());
        List<SeaTunnelRow> result1 = reader.next();
        Assertions.assertEquals(BATCH_SIZE, result1.size());

        Assertions.assertTrue(reader.hasNext());
        List<SeaTunnelRow> result2 = reader.next();
        Assertions.assertEquals(5, result2.size());

        Assertions.assertFalse(reader.hasNext());

        ArgumentCaptor<String> queries = ArgumentCaptor.forClass(String.class);
        Mockito.verify(mockProxy, Mockito.times(3))
                .batchFetchRecords(queries.capture(), eq(sourceTable.getTablePath()), any());
        Assertions.assertTrue(queries.getAllValues().get(0).contains("WHERE (age > 18)"));
        Assertions.assertTrue(queries.getAllValues().get(1).contains("AND (age > 18)"));
    }

    @Test
    public void testBatchFetchRecordsAndTableId() throws Exception {
        // mock proxy query response
        ClickhouseProxy proxy = Mockito.spy(new ClickhouseProxy(node));
        Field requestField = ClickhouseProxy.class.getDeclaredField("clickhouseRequest");
        requestField.setAccessible(true);
        ClickHouseRequest mockRequest = Mockito.mock(ClickHouseRequest.class);
        requestField.set(proxy, mockRequest);

        mockClickhouseQueryAndResponse(proxy, mockRequest, createMockClickHouseRecords());

        // test values and tableId return by batchFetchRecords
        TablePath tablePath = sourceTable.getTablePath();
        List<SeaTunnelRow> rows =
                proxy.batchFetchRecords("select * from test_db.test_table", tablePath, rowType);
        Assertions.assertEquals(BATCH_SIZE, rows.size());

        for (int i = 0; i < BATCH_SIZE; i++) {
            Assertions.assertEquals((long) i, rows.get(i).getField(0));
            Assertions.assertEquals("name" + i, rows.get(i).getField(1));
            Assertions.assertEquals(20 + i, rows.get(i).getField(2));
            Assertions.assertEquals(tablePath.getFullName(), rows.get(i).getTableId());
        }
    }

    @Test
    public void testBuildKeysetWhereCondition() throws Exception {
        Optional<Method> methodOpt =
                ReflectionUtils.getDeclaredMethod(
                        ClickhouseValueReader.class,
                        "buildKeysetWhereCondition",
                        String.class,
                        List.class);
        Assertions.assertTrue(methodOpt.isPresent());

        Method buildKeysetWhereConditionMethod = methodOpt.get();

        // Test a single sort key
        String sortingKey = "id";
        List<Object> keyValues = Collections.singletonList(100L);
        Object result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, keyValues);
        Assertions.assertEquals("(id) > (100)", result);

        // Test the composite sort key
        sortingKey = "id, name";
        keyValues = Arrays.asList(100L, "test");
        result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, keyValues);
        Assertions.assertEquals("(id, name) > (100, 'test')", result);

        // Test values containing special characters
        sortingKey = "id, name";
        keyValues = Arrays.asList(100L, "test'with quote");
        result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, keyValues);
        Assertions.assertEquals("(id, name) > (100, 'test''with quote')", result);

        // Test the list of null key values
        result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, null);
        Assertions.assertEquals("", result);

        result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, new ArrayList<>());
        Assertions.assertEquals("", result);

        // The number of test keys and values does not match
        sortingKey = "id, name, age";
        keyValues = Arrays.asList(100L, "test");
        result = buildKeysetWhereConditionMethod.invoke(reader, sortingKey, keyValues);
        Assertions.assertEquals("", result);
    }

    /**
     * The next page starts after the last sorting key of the previous page. The cursor has to be
     * exactly the stored value, otherwise the next query finds rows again or skips rows.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testTimestampCursorKeepsFraction(boolean sqlStrategyRead) {
        List<SeaTunnelRow> stored =
                Stream.of(
                                "2024-01-01T10:00:05",
                                "2024-01-01T10:00:05.400",
                                "2024-01-01T10:00:05.400001",
                                "2024-01-01T10:00:05.999999999",
                                "2024-01-01T10:00:06")
                        .map(ts -> new SeaTunnelRow(new Object[] {LocalDateTime.parse(ts), 1}))
                        .collect(Collectors.toList());
        List<String> cursors = new ArrayList<>();
        List<SeaTunnelRow> read =
                readAllPages(
                        sqlStrategyRead,
                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                        stored,
                        literal -> LocalDateTime.parse(literal.replace("'", "").replace(' ', 'T')),
                        cursors);

        Assertions.assertEquals(stored, read);
        Assertions.assertEquals(
                Arrays.asList(
                        "'2024-01-01 10:00:05.4'",
                        "'2024-01-01 10:00:05.999999999'",
                        "'2024-01-01 10:00:06'"),
                cursors);
    }

    /** The server compares a Float32 column with the literal as Float64. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFloatCursorIsTheStoredValue(boolean sqlStrategyRead) {
        List<SeaTunnelRow> stored = new ArrayList<>();
        // 0.1f is above 0.1 and 0.7f is below 0.7
        for (float key : new float[] {-0.7f, 1.0E-5f, 0.1f, 0.7f, 1.5f}) {
            for (int id = 1; id <= 3; id++) {
                stored.add(new SeaTunnelRow(new Object[] {key, id}));
            }
        }
        List<SeaTunnelRow> read =
                readAllPages(
                        sqlStrategyRead,
                        BasicType.FLOAT_TYPE,
                        stored,
                        Double::parseDouble,
                        new ArrayList<>());

        Assertions.assertEquals(stored, read);
    }

    /**
     * Reads a table with the sorting key (k, id) from a proxy that answers like the server: the
     * rows after the cursor, two per page.
     */
    private <T extends Comparable<? super T>> List<SeaTunnelRow> readAllPages(
            boolean sqlStrategyRead,
            SeaTunnelDataType<?> keyType,
            List<SeaTunnelRow> stored,
            Function<String, T> parseLiteral,
            List<String> cursors) {
        SeaTunnelRowType keyRowType =
                new SeaTunnelRowType(
                        new String[] {"k", "id"},
                        new SeaTunnelDataType<?>[] {keyType, BasicType.INT_TYPE});
        when(sourceTable.getClickhouseTable().getSortingKey()).thenReturn("k, id");
        sourceTable.setSqlStrategyRead(sqlStrategyRead);
        split.getParts().remove(1);

        Pattern cursor = Pattern.compile("\\(k, id\\) > \\((.+), (\\d+)\\)");
        when(mockProxy.batchFetchRecords(any(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            Matcher matcher = cursor.matcher(invocation.getArgument(0));
                            if (!matcher.find()) {
                                return stored.subList(0, 2);
                            }
                            cursors.add(matcher.group(1));
                            T lastKey = parseLiteral.apply(matcher.group(1));
                            int lastId = Integer.parseInt(matcher.group(2));
                            return stored.stream()
                                    .filter(
                                            row -> {
                                                int order =
                                                        parseLiteral
                                                                .apply(storedValue(row.getField(0)))
                                                                .compareTo(lastKey);
                                                return order > 0
                                                        || order == 0
                                                                && (int) row.getField(1) > lastId;
                                            })
                                    .limit(2)
                                    .collect(Collectors.toList());
                        });

        ClickhouseValueReader keyReader = new ClickhouseValueReader(split, keyRowType, sourceTable);
        ReflectionUtils.setField(keyReader, ClickhouseValueReader.class, "proxy", mockProxy);
        List<SeaTunnelRow> read = new ArrayList<>();
        for (int page = 0; page < 20 && keyReader.hasNext(); page++) {
            read.addAll(keyReader.next());
        }
        return read;
    }

    private static String storedValue(Object key) {
        return key instanceof Float ? Double.toString(((Float) key).doubleValue()) : key.toString();
    }

    @Test
    public void testIsAllSortKeyInRowType() throws Exception {
        Optional<Method> methodOpt =
                ReflectionUtils.getDeclaredMethod(
                        ClickhouseValueReader.class, "isAllSortKeyInRowType");
        Assertions.assertTrue(methodOpt.isPresent());

        Method isAllSortKeyInRowTypeMethod = methodOpt.get();

        // Test case 1: Valid composite sorting key
        when(sourceTable.getClickhouseTable().getSortingKey()).thenReturn("id, age");
        boolean result = (boolean) isAllSortKeyInRowTypeMethod.invoke(reader);
        Assertions.assertTrue(result);

        // Test case 2: Empty sorting key
        when(sourceTable.getClickhouseTable().getSortingKey()).thenReturn("");
        result = (boolean) isAllSortKeyInRowTypeMethod.invoke(reader);
        Assertions.assertFalse(result);

        // Test case 3: row type not contains all sort key
        when(sourceTable.getClickhouseTable().getSortingKey())
                .thenReturn("id, name, age, non_existent_field");
        result = (boolean) isAllSortKeyInRowTypeMethod.invoke(reader);
        Assertions.assertFalse(result);
    }

    @Test
    public void testStreamReaderSurfacesAsyncQueryFailure() throws ClickHouseException {
        // Force the streaming (asynchronous) read strategy.
        ReflectionUtils.setField(
                reader, ClickhouseValueReader.class, "shouldUseStreamReader", true);

        // The asynchronous thread fails while executing the streaming query.
        ClickHouseRequest mockRequest = Mockito.mock(ClickHouseRequest.class);
        ClickHouseRequest mockQueryRequest = Mockito.mock(ClickHouseRequest.class);
        Mockito.when(mockProxy.getClickhouseConnection()).thenReturn(mockRequest);
        Mockito.when(mockRequest.query(any(String.class))).thenReturn(mockQueryRequest);
        Mockito.when(mockQueryRequest.executeAndWait())
                .thenThrow(ClickHouseException.of("simulated query failure", node));

        // The failure must be reported instead of being silently turned into an end of stream.
        ClickhouseConnectorException exception =
                Assertions.assertThrows(
                        ClickhouseConnectorException.class,
                        () ->
                                Assertions.assertTimeoutPreemptively(
                                        Duration.ofSeconds(30), () -> reader.hasNext()));
        Assertions.assertTrue(
                String.valueOf(exception).contains("simulated query failure")
                        || (exception.getCause() != null
                                && String.valueOf(exception.getCause())
                                        .contains("simulated query failure")),
                "the query failure should be preserved: " + exception);
    }

    /**
     * A reader that is waiting for its next batch must fail on interrupt instead of swallowing it:
     * the wait loop has to end, the interrupt has to be reported as a read failure, and the
     * interrupt flag has to stay set so the engine can still observe the cancellation.
     */
    @Test
    public void testStreamReaderHasNextFailsOnInterruptWhileWaitingForBatch() throws Exception {
        // Force the streaming (asynchronous) read strategy.
        ReflectionUtils.setField(
                reader, ClickhouseValueReader.class, "shouldUseStreamReader", true);

        // Keep the streaming query in flight, so the reader waits for its first batch (eos stays
        // false) and enters the polling branch of StreamValueReader#hasNext().
        CountDownLatch queryStarted = new CountDownLatch(1);
        CountDownLatch releaseQuery = new CountDownLatch(1);
        ClickHouseRequest mockRequest = Mockito.mock(ClickHouseRequest.class);
        ClickHouseRequest mockQueryRequest = Mockito.mock(ClickHouseRequest.class);
        Mockito.when(mockProxy.getClickhouseConnection()).thenReturn(mockRequest);
        Mockito.when(mockRequest.query(any(String.class))).thenReturn(mockQueryRequest);
        Mockito.when(mockQueryRequest.executeAndWait())
                .thenAnswer(
                        invocation -> {
                            queryStarted.countDown();
                            releaseQuery.await(30, TimeUnit.SECONDS);
                            return Mockito.mock(ClickHouseResponse.class);
                        });

        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptFlagRestored = new AtomicBoolean();
        Thread consumer =
                new Thread(
                        () -> {
                            try {
                                reader.hasNext();
                            } catch (Throwable t) {
                                interruptFlagRestored.set(Thread.currentThread().isInterrupted());
                                thrown.set(t);
                            }
                        },
                        "clickhouse-reader-interrupt-test");
        consumer.setDaemon(true);
        try {
            consumer.start();
            Assertions.assertTrue(
                    queryStarted.await(30, TimeUnit.SECONDS),
                    "the streaming query should have been started");

            consumer.interrupt();
            consumer.join(30_000);
            Assertions.assertFalse(
                    consumer.isAlive(), "hasNext() swallowed the interrupt and kept polling");
        } finally {
            releaseQuery.countDown();
            consumer.interrupt();
        }

        Throwable failure = thrown.get();
        Assertions.assertTrue(
                failure instanceof ClickhouseConnectorException,
                "the interrupt should fail the read: " + failure);
        Assertions.assertTrue(
                failure.getCause() instanceof InterruptedException,
                "the interrupt should be preserved as the cause: " + failure);
        Assertions.assertTrue(
                interruptFlagRestored.get(),
                "the interrupt flag should be restored so the cancellation stays visible");
    }

    @Test
    public void testStreamReaderCloseReleasesBlockedProducer() throws Exception {
        ReflectionUtils.setField(
                reader, ClickhouseValueReader.class, "shouldUseStreamReader", true);

        CountDownLatch queueFilled = new CountDownLatch(1);
        CountDownLatch responseClosed = new CountDownLatch(1);
        AtomicReference<Thread> producer = new AtomicReference<>();
        ClickHouseRecord record = createMockClickHouseRecords().get(0);
        ClickHouseRequest request = Mockito.mock(ClickHouseRequest.class);
        ClickHouseRequest query = Mockito.mock(ClickHouseRequest.class);
        ClickHouseResponse response = Mockito.mock(ClickHouseResponse.class);
        when(mockProxy.getClickhouseConnection()).thenReturn(request);
        when(request.query(any(String.class))).thenReturn(query);
        when(query.executeAndWait()).thenReturn(response);
        when(response.records())
                .thenReturn(
                        () ->
                                IntStream.range(0, 4 * BATCH_SIZE)
                                        .mapToObj(
                                                index -> {
                                                    if (index == 2 * BATCH_SIZE) {
                                                        producer.set(Thread.currentThread());
                                                        queueFilled.countDown();
                                                    }
                                                    return record;
                                                })
                                        .iterator());
        Mockito.doAnswer(
                        invocation -> {
                            responseClosed.countDown();
                            return null;
                        })
                .when(response)
                .close();

        try {
            Assertions.assertTrue(
                    Assertions.assertTimeoutPreemptively(
                            Duration.ofSeconds(10), () -> reader.hasNext()));
            Assertions.assertTrue(queueFilled.await(5, TimeUnit.SECONDS));
            reader.close();
            Assertions.assertTrue(responseClosed.await(5, TimeUnit.SECONDS));
        } finally {
            if (producer.get() != null) {
                producer.get().interrupt();
            }
            reader.close();
        }
    }

    @Test
    public void testReaderAcceptsLegacyTableWithoutTimestampScales() {
        sourceTable.setTimestampTzScales(null);
        Assertions.assertDoesNotThrow(() -> new ClickhouseValueReader(split, rowType, sourceTable))
                .close();
    }

    private void initStreamValueReaderMock() throws ClickHouseException {
        mockClickhouseQueryAndResponse(mockProxy, null, createMockClickHouseRecords());
    }

    private void mockClickhouseQueryAndResponse(
            ClickhouseProxy proxy,
            ClickHouseRequest mockRequest,
            List<ClickHouseRecord> mockRecords)
            throws ClickHouseException {
        if (mockRequest == null) {
            mockRequest = Mockito.mock(ClickHouseRequest.class);
        }
        ClickHouseRequest mockQueryRequest = Mockito.mock(ClickHouseRequest.class);
        ClickHouseResponse mockResponse = Mockito.mock(ClickHouseResponse.class);

        when(proxy.getClickhouseConnection()).thenReturn(mockRequest);
        when(mockRequest.query(any(String.class))).thenReturn(mockQueryRequest);
        when(mockQueryRequest.executeAndWait()).thenReturn(mockResponse);
        when(mockResponse.records()).thenReturn(mockRecords);
        when(mockResponse.stream()).thenReturn(mockRecords.stream());
    }

    private List<SeaTunnelRow> createMockRows(int size) {
        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            SeaTunnelRow row = new SeaTunnelRow(3);
            row.setField(0, (long) i);
            row.setField(1, "name" + i);
            row.setField(2, 20 + i);
            rows.add(row);
        }
        return rows;
    }

    private List<ClickHouseRecord> createMockClickHouseRecords() {
        List<ClickHouseRecord> records = new ArrayList<>();

        List<ClickHouseColumn> clickHouseColumns = new ArrayList<>();
        clickHouseColumns.add(ClickHouseColumn.of("id", "Int32"));
        clickHouseColumns.add(ClickHouseColumn.of("name", "String"));
        clickHouseColumns.add(ClickHouseColumn.of("age", "Int8"));

        for (int i = 0; i < BATCH_SIZE; i++) {

            ClickHouseValue[] clickHouseValues = new ClickHouseValue[3];
            clickHouseValues[0] = ClickHouseLongValue.of((long) i);
            clickHouseValues[1] = ClickHouseStringValue.of("name" + i);
            clickHouseValues[2] = ClickHouseIntegerValue.of(20 + i);

            ClickHouseRecord mockRecord =
                    ClickHouseSimpleRecord.of(clickHouseColumns, clickHouseValues);
            records.add(mockRecord);
        }
        return records;
    }
}
