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

package org.apache.seatunnel.connectors.seatunnel.databend.sink;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.databend.config.DatabendSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.databend.exception.DatabendConnectorException;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import com.databend.jdbc.DatabendConnection;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DatabendSinkWriterTest {

    @Test
    public void testGenerateMergeSql() throws Exception {
        // Create a mock DatabendSinkWriter
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);

        // Set up the real method to test
        when(sinkWriter.generateMergeSql()).thenCallRealMethod();

        // Use reflection to set private fields
        setPrivateField(sinkWriter, "conflictKey", "id");
        setPrivateField(sinkWriter, "sinkTablePath", TablePath.of("test_db", "target_table"));
        setPrivateField(sinkWriter, "streamName", "cdc_stream");
        setPrivateField(sinkWriter, "enableDelete", true);
        setPrivateField(sinkWriter, "targetTableName", "target_table");

        // Mock catalogTable
        org.apache.seatunnel.api.table.catalog.CatalogTable catalogTable =
                mock(org.apache.seatunnel.api.table.catalog.CatalogTable.class);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "score"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.DOUBLE_TYPE
                        });
        when(catalogTable.getSeaTunnelRowType()).thenReturn(rowType);
        setPrivateField(sinkWriter, "catalogTable", catalogTable);
        setPrivateField(sinkWriter, "runtimeRowType", rowType);

        // Call the method
        String mergeSql = sinkWriter.generateMergeSql();

        // Expected SQL
        String expectedSql =
                "MERGE INTO test_db.target_table a "
                        + "USING (SELECT raw_data:id as id, raw_data:name as name, raw_data:score as score, action "
                        + "FROM test_db.cdc_stream "
                        + "QUALIFY ROW_NUMBER() OVER(PARTITION BY id ORDER BY add_time DESC) = 1) b "
                        + "ON a.id = b.id "
                        + "WHEN MATCHED AND b.action IN ('insert', 'update') THEN UPDATE * "
                        + "WHEN MATCHED AND b.action = 'delete' THEN DELETE "
                        + "WHEN NOT MATCHED AND b.action!='delete' THEN INSERT *";

        assertEquals(expectedSql, mergeSql);
    }

    @Test
    public void testGenerateMergeSqlWithoutDelete() throws Exception {
        // Create a mock DatabendSinkWriter
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);

        // Set up the real method to test
        when(sinkWriter.generateMergeSql()).thenCallRealMethod();

        // Use reflection to set private fields
        setPrivateField(sinkWriter, "conflictKey", "id");
        setPrivateField(sinkWriter, "sinkTablePath", TablePath.of("test_db", "target_table"));
        setPrivateField(sinkWriter, "streamName", "cdc_stream");
        setPrivateField(sinkWriter, "enableDelete", false);
        setPrivateField(sinkWriter, "targetTableName", "target_table");

        // Mock catalogTable
        org.apache.seatunnel.api.table.catalog.CatalogTable catalogTable =
                mock(org.apache.seatunnel.api.table.catalog.CatalogTable.class);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "score"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.DOUBLE_TYPE
                        });
        when(catalogTable.getSeaTunnelRowType()).thenReturn(rowType);
        setPrivateField(sinkWriter, "catalogTable", catalogTable);
        setPrivateField(sinkWriter, "runtimeRowType", rowType);

        // Call the method
        String mergeSql = sinkWriter.generateMergeSql();

        // Expected SQL without DELETE clause
        String expectedSql =
                "MERGE INTO test_db.target_table a "
                        + "USING (SELECT raw_data:id as id, raw_data:name as name, raw_data:score as score, action "
                        + "FROM test_db.cdc_stream "
                        + "QUALIFY ROW_NUMBER() OVER(PARTITION BY id ORDER BY add_time DESC) = 1) b "
                        + "ON a.id = b.id "
                        + "WHEN MATCHED AND b.action IN ('insert', 'update') THEN UPDATE * "
                        + "WHEN NOT MATCHED AND b.action!='delete' THEN INSERT *";

        assertEquals(expectedSql, mergeSql);
    }

    @Test
    public void testGetConflictKeyValue() throws Exception {
        // Create a mock DatabendSinkWriter
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);

        // Get the method to test
        Method method =
                DatabendSinkWriter.class.getDeclaredMethod(
                        "getConflictKeyValue", SeaTunnelRow.class);
        method.setAccessible(true);

        // Mock catalogTable
        org.apache.seatunnel.api.table.catalog.CatalogTable catalogTable =
                mock(org.apache.seatunnel.api.table.catalog.CatalogTable.class);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "score"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.DOUBLE_TYPE
                        });
        when(catalogTable.getSeaTunnelRowType()).thenReturn(rowType);
        setPrivateField(sinkWriter, "catalogTable", catalogTable);
        setPrivateField(sinkWriter, "runtimeRowType", rowType);

        // Create test row
        Object[] fields = {1, "test", 95.5};
        SeaTunnelRow row = new SeaTunnelRow(fields);

        // Set conflict key
        setPrivateField(sinkWriter, "conflictKey", "id");

        // Call the method
        String conflictKeyValue = (String) method.invoke(sinkWriter, row);

        // Expected value - should be 1
        assertEquals("1", conflictKeyValue);
    }

    @Test
    public void testGetConflictKeyValueWithNullValue() throws Exception {
        // Create a mock DatabendSinkWriter
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);

        // Get the method to test
        Method method =
                DatabendSinkWriter.class.getDeclaredMethod(
                        "getConflictKeyValue", SeaTunnelRow.class);
        method.setAccessible(true);

        // Mock catalogTable
        org.apache.seatunnel.api.table.catalog.CatalogTable catalogTable =
                mock(org.apache.seatunnel.api.table.catalog.CatalogTable.class);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name", "score"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE, BasicType.DOUBLE_TYPE
                        });
        when(catalogTable.getSeaTunnelRowType()).thenReturn(rowType);
        setPrivateField(sinkWriter, "catalogTable", catalogTable);
        setPrivateField(sinkWriter, "runtimeRowType", rowType);

        // Create test row with null conflict key value
        Object[] fields = {null, "test", 95.5};
        SeaTunnelRow row = new SeaTunnelRow(fields);

        // Set conflict key
        setPrivateField(sinkWriter, "conflictKey", "id");

        // Call the method - should throw IllegalArgumentException wrapped in
        // InvocationTargetException
        InvocationTargetException exception =
                assertThrows(
                        InvocationTargetException.class,
                        () -> {
                            method.invoke(sinkWriter, row);
                        });

        // Verify the cause is IllegalArgumentException
        assertEquals(IllegalArgumentException.class, exception.getCause().getClass());
    }

    @Test
    public void testConvertRowToJsonUsesRestoredRuntimeSchema() throws Exception {
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);

        SeaTunnelRowType restoredRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE
                        });
        setPrivateField(sinkWriter, "runtimeRowType", restoredRowType);
        setPrivateField(sinkWriter, "objectMapper", new ObjectMapper());

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "restored"});

        Method method =
                DatabendSinkWriter.class.getDeclaredMethod("convertRowToJson", SeaTunnelRow.class);
        method.setAccessible(true);

        assertEquals("{\"id\":1,\"name\":\"restored\"}", method.invoke(sinkWriter, row));
    }

    @Test
    public void testPrepareCommitCarriesRuntimeSchema() throws Exception {
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);
        SeaTunnelRowType runtimeRowType =
                new SeaTunnelRowType(
                        new String[] {"id"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE
                        });
        setPrivateField(sinkWriter, "runtimeRowType", runtimeRowType);
        when(sinkWriter.prepareCommit()).thenCallRealMethod();

        DatabendSinkCommitterInfo commitInfo = sinkWriter.prepareCommit().get();

        assertEquals(runtimeRowType, commitInfo.getRuntimeRowType());
    }

    @Test
    public void testAggregatedCommitterUsesRuntimeSchemaFromCommitInfo() throws Exception {
        DatabendSinkConfig config = mock(DatabendSinkConfig.class);
        when(config.isCdcMode()).thenReturn(true);
        when(config.getConflictKey()).thenReturn("id");
        when(config.isEnableDelete()).thenReturn(true);
        DatabendSinkAggregatedCommitter committer =
                new DatabendSinkAggregatedCommitter(
                        config, "test_db", "target_table", "raw_table", "cdc_stream");
        SeaTunnelRowType runtimeRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE
                        });
        committer.combine(
                Collections.singletonList(
                        new DatabendSinkCommitterInfo(null, null, runtimeRowType)));

        Method method = DatabendSinkAggregatedCommitter.class.getDeclaredMethod("generateMergeSql");
        method.setAccessible(true);
        String mergeSql = (String) method.invoke(committer);

        org.junit.jupiter.api.Assertions.assertTrue(mergeSql.contains("raw_data:id as id"));
        org.junit.jupiter.api.Assertions.assertTrue(mergeSql.contains("raw_data:name as name"));
        org.junit.jupiter.api.Assertions.assertFalse(mergeSql.contains("raw_data:score as score"));
        org.junit.jupiter.api.Assertions.assertTrue(
                mergeSql.contains(
                        "WHEN MATCHED AND b.action IN ('insert', 'update') THEN UPDATE * "));
    }

    @Test
    public void testCloseMergesCdcRowsAlreadyFlushedToRawTable() throws Exception {
        Statement statement = mock(Statement.class);
        DatabendSinkWriter sinkWriter = mockCdcWriter(statement);

        // write() flushes a batch once batch_size is reached, which resets the batch count.
        setPrivateField(sinkWriter, "batchCount", 1);
        Method executeBatch = DatabendSinkWriter.class.getDeclaredMethod("executeBatch");
        executeBatch.setAccessible(true);
        executeBatch.invoke(sinkWriter);

        sinkWriter.close();

        verify(statement).execute(startsWith("MERGE INTO test_db.target_table"));
    }

    @Test
    public void testCloseSkipsMergeWhenNoCdcRowsWereFlushed() throws Exception {
        Statement statement = mock(Statement.class);
        DatabendSinkWriter sinkWriter = mockCdcWriter(statement);

        sinkWriter.close();

        verify(statement, never()).execute(startsWith("MERGE INTO"));
    }

    @Test
    public void testProcessRowWritesTimeAsText() throws Exception {
        // databend-jdbc's setObject throws "Unsupported object type" for a LocalTime, so a TIME
        // value has to reach the driver as text, the type the column is created with.
        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);
        PreparedStatement preparedStatement = mock(PreparedStatement.class);
        setPrivateField(sinkWriter, "preparedStatement", preparedStatement);
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            1, LocalTime.of(8, 0), LocalTime.of(10, 15, 30, 123_000_000)
                        });

        Method processRow =
                DatabendSinkWriter.class.getDeclaredMethod("processRow", SeaTunnelRow.class);
        processRow.setAccessible(true);
        processRow.invoke(sinkWriter, row);

        verify(preparedStatement).setObject(1, 1);
        verify(preparedStatement).setString(2, "08:00:00");
        verify(preparedStatement).setString(3, "10:15:30.123");
        verify(preparedStatement, never()).setObject(anyInt(), any(LocalTime.class));
        verify(preparedStatement).addBatch();
    }

    /** 2023-11-14 22:13:20 UTC. */
    private static final long CLOCK_MILLIS = 1_700_000_000_000L;

    @Test
    public void testEventsOfABurstGetDistinctIncreasingAddTimes() {
        long last = 0L;
        for (int i = 0; i < 10000; i++) {
            long next = DatabendSinkWriter.nextAddTimeMicros(CLOCK_MILLIS, last);
            org.junit.jupiter.api.Assertions.assertTrue(next > last);
            last = next;
        }
        // Microsecond steps keep a burst close to the clock: millisecond steps would be 10 s ahead.
        assertEquals(CLOCK_MILLIS * 1000 + 9999, last);
    }

    @Test
    public void testAddTimeKeepsIncreasingWhenTheClockStepsBack() {
        long last = DatabendSinkWriter.nextAddTimeMicros(CLOCK_MILLIS, 0L);

        assertEquals(last + 1, DatabendSinkWriter.nextAddTimeMicros(CLOCK_MILLIS - 1000, last));
        assertEquals(
                (CLOCK_MILLIS + 5) * 1000,
                DatabendSinkWriter.nextAddTimeMicros(CLOCK_MILLIS + 5, last + 1));
    }

    @Test
    public void testAddTimeIsWrittenInTheLocalTimeOfTheJvmWithMicroseconds() {
        long micros = CLOCK_MILLIS * 1000 + 123_456;

        assertEquals(
                "2023-11-14 22:13:20.123456",
                inTimeZone("UTC", () -> DatabendSinkWriter.formatAddTime(micros)));
        assertEquals(
                "2023-11-15 06:13:20.123456",
                inTimeZone("Asia/Shanghai", () -> DatabendSinkWriter.formatAddTime(micros)));
    }

    /**
     * add_time is local time, so when daylight saving time ends the written times repeat an hour:
     * one second later is written as almost an hour earlier. The field comment of lastAddTimeMicros
     * states this limit.
     */
    @Test
    public void testAddTimeRepeatsAnHourWhenDaylightSavingTimeEnds() {
        // 2026-11-01 05:59:59 UTC is 01:59:59 EDT, one second later is 01:00:00 EST.
        long beforeMicros = 1_793_512_799_000_000L;
        long afterMicros = beforeMicros + 1_000_000;

        assertEquals(
                "2026-11-01 01:59:59.0",
                inTimeZone(
                        "America/New_York", () -> DatabendSinkWriter.formatAddTime(beforeMicros)));
        assertEquals(
                "2026-11-01 01:00:00.0",
                inTimeZone(
                        "America/New_York", () -> DatabendSinkWriter.formatAddTime(afterMicros)));
    }

    /**
     * Goes through write() and processCdcRow() to the add_time parameter of the raw table insert:
     * it is bound with setString, keeps its microseconds, and increases within one millisecond. The
     * driver's setTimestamp would drop everything below milliseconds.
     */
    @Test
    public void testWriteBindsTheAddTimeOfEachCdcRowAsAStringWithMicroseconds() throws Exception {
        Connection connection = mock(Connection.class);
        PreparedStatement cdcStatement = mock(PreparedStatement.class);
        when(connection.prepareStatement(startsWith("INSERT INTO test_db.raw_table")))
                .thenReturn(cdcStatement);
        DatabendSinkWriter sinkWriter = cdcWriter(connection);
        // Every row arrives in the same millisecond.
        sinkWriter.clockMillis = () -> CLOCK_MILLIS + 123;

        inTimeZone(
                "UTC",
                () -> {
                    for (int id = 1; id <= 3; id++) {
                        sinkWriter.write(new SeaTunnelRow(new Object[] {id, "name" + id}));
                    }
                    return null;
                });

        ArgumentCaptor<String> addTimes = ArgumentCaptor.forClass(String.class);
        verify(cdcStatement, times(3)).setString(eq(4), addTimes.capture());
        verify(cdcStatement, never()).setTimestamp(eq(4), any());
        verify(cdcStatement, never()).setTimestamp(eq(4), any(), any());
        assertEquals(
                Arrays.asList(
                        "2023-11-14 22:13:20.123",
                        "2023-11-14 22:13:20.123001",
                        "2023-11-14 22:13:20.123002"),
                addTimes.getAllValues());
        for (int i = 1; i < addTimes.getAllValues().size(); i++) {
            Timestamp previous = Timestamp.valueOf(addTimes.getAllValues().get(i - 1));
            Timestamp current = Timestamp.valueOf(addTimes.getAllValues().get(i));
            assertTrue(current.after(previous), addTimes.getAllValues().toString());
        }
    }

    /** A real writer in CDC mode, with the raw table insert prepared on {@code connection}. */
    private static DatabendSinkWriter cdcWriter(Connection connection) {
        DatabendSinkConfig config = mock(DatabendSinkConfig.class);
        when(config.isCdcMode()).thenReturn(true);
        when(config.getConflictKey()).thenReturn("id");
        CatalogTable catalogTable = mock(CatalogTable.class);
        when(catalogTable.getSeaTunnelRowType())
                .thenReturn(
                        new SeaTunnelRowType(
                                new String[] {"id", "name"},
                                new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                                    BasicType.INT_TYPE, BasicType.STRING_TYPE
                                }));
        return new DatabendSinkWriter(
                mock(SinkWriter.Context.class),
                connection,
                catalogTable,
                config,
                null,
                "test_db",
                "target_table",
                "raw_table",
                "cdc_stream",
                10,
                30);
    }

    /**
     * Goes through write() of a real writer in traditional mode to the insert statement it
     * prepared. databend-jdbc's setObject throws "Unsupported object type" for a LocalDateTime, and
     * its setTimestamp keeps only milliseconds, so a TIMESTAMP value is bound as text with its
     * microseconds.
     */
    @Test
    public void testWriteBindsTimestampAsTextWithMicroseconds() throws Exception {
        Connection connection = mock(Connection.class);
        PreparedStatement preparedStatement = mock(PreparedStatement.class);
        when(connection.prepareStatement(startsWith("INSERT INTO test_db.target_table")))
                .thenReturn(preparedStatement);
        DatabendSinkWriter sinkWriter =
                traditionalWriter(
                        connection,
                        new SeaTunnelRowType(
                                new String[] {"id", "whole_hour", "micros", "nanos", "day"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.INT_TYPE,
                                    LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                    LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                    LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                    LocalTimeType.LOCAL_DATE_TYPE
                                }));
        LocalDate date = LocalDate.of(2024, 3, 10);

        sinkWriter.write(
                new SeaTunnelRow(
                        new Object[] {
                            1,
                            LocalDateTime.of(2024, 3, 10, 10, 0),
                            LocalDateTime.of(2024, 3, 11, 10, 15, 30, 123_456_000),
                            LocalDateTime.of(2024, 3, 12, 10, 15, 30, 123_456_789),
                            date
                        }));

        verify(preparedStatement).setObject(1, 1);
        verify(preparedStatement).setString(2, "2024-03-10 10:00:00.000000");
        verify(preparedStatement).setString(3, "2024-03-11 10:15:30.123456");
        verify(preparedStatement).setString(4, "2024-03-12 10:15:30.123456");
        verify(preparedStatement, never()).setObject(anyInt(), any(LocalDateTime.class));
        verify(preparedStatement, never()).setTimestamp(anyInt(), any());
        verify(preparedStatement, never()).setTimestamp(anyInt(), any(), any());
        // The driver accepts a LocalDate, so a DATE value is still passed as is.
        verify(preparedStatement).setObject(5, date);
        verify(preparedStatement).addBatch();
        // One row is below the batch size, so nothing is executed yet.
        verify(preparedStatement, never()).executeBatch();
    }

    /**
     * Goes through write() of a real writer in traditional mode. databend-jdbc 0.3.7 sends a byte[]
     * parameter as the raw bytes, which a BINARY column parses as hex: {0x00, 0xFF, 0x10} fails the
     * insert, and the four bytes of the text "CAFE" are stored as the two bytes 0xCA 0xFE. So a
     * BYTES value is bound as its hex text.
     */
    @Test
    public void testWriteBindsBytesAsHexText() throws Exception {
        Connection connection = mock(Connection.class);
        PreparedStatement preparedStatement = mock(PreparedStatement.class);
        when(connection.prepareStatement(startsWith("INSERT INTO test_db.target_table")))
                .thenReturn(preparedStatement);
        DatabendSinkWriter sinkWriter =
                traditionalWriter(
                        connection,
                        new SeaTunnelRowType(
                                new String[] {"id", "payload", "hex_digit_bytes", "empty", "none"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.INT_TYPE,
                                    PrimitiveByteArrayType.INSTANCE,
                                    PrimitiveByteArrayType.INSTANCE,
                                    PrimitiveByteArrayType.INSTANCE,
                                    PrimitiveByteArrayType.INSTANCE
                                }));

        sinkWriter.write(
                new SeaTunnelRow(
                        new Object[] {
                            1,
                            new byte[] {0x00, (byte) 0xFF, 0x10},
                            "CAFE".getBytes(StandardCharsets.US_ASCII),
                            new byte[0],
                            null
                        }));

        verify(preparedStatement).setObject(1, 1);
        verify(preparedStatement).setString(2, "00FF10");
        verify(preparedStatement).setString(3, "43414645");
        verify(preparedStatement).setString(4, "");
        verify(preparedStatement).setNull(5, Types.VARCHAR);
        verify(preparedStatement, never()).setObject(anyInt(), any(byte[].class));
        verify(preparedStatement, never()).setBytes(anyInt(), any());
        verify(preparedStatement).addBatch();
    }

    /**
     * write() of a real writer in traditional mode discovers the target schema through USE and
     * DESCRIBE; the temporary USE statement must be closed after use, both on the normal path and
     * when execute fails, otherwise every schema lookup leaks a statement. A failed USE falls back
     * to the inferred row type, so the write still succeeds.
     */
    @Test
    public void testWriteClosesUseStatementDuringSchemaLookup() throws Exception {
        Connection connection = mock(Connection.class);
        Statement useStatement = mock(Statement.class);
        PreparedStatement describeStatement = mock(PreparedStatement.class);
        ResultSet describeResultSet = mock(ResultSet.class);
        PreparedStatement insertStatement = mock(PreparedStatement.class);
        when(connection.createStatement()).thenReturn(useStatement);
        when(connection.prepareStatement("DESCRIBE test_db.target_table"))
                .thenReturn(describeStatement);
        when(describeStatement.executeQuery()).thenReturn(describeResultSet);
        when(describeResultSet.next()).thenReturn(true, false);
        when(describeResultSet.getString("Field")).thenReturn("id");
        when(describeResultSet.getString("Type")).thenReturn("INT");
        when(connection.prepareStatement(startsWith("INSERT INTO test_db.target_table")))
                .thenReturn(insertStatement);
        DatabendSinkWriter sinkWriter =
                traditionalWriter(
                        connection,
                        new SeaTunnelRowType(
                                new String[] {"id", "name"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.INT_TYPE, BasicType.STRING_TYPE
                                }));
        // Force the first write to go through schema discovery and insert preparation.
        setPrivateField(sinkWriter, "preparedStatement", null);

        sinkWriter.write(new SeaTunnelRow(new Object[] {1, "Alice"}));

        verify(useStatement).execute("USE test_db");
        verify(useStatement).close();
        verify(insertStatement).setObject(1, 1);
        verify(insertStatement).setObject(2, "Alice");
        verify(insertStatement).addBatch();

        Statement failingStatement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(failingStatement);
        when(failingStatement.execute("USE test_db")).thenThrow(new SQLException("USE failed"));
        when(connection.prepareStatement(startsWith("INSERT INTO test_db.target_table")))
                .thenReturn(insertStatement);
        DatabendSinkWriter fallbackWriter =
                traditionalWriter(
                        connection,
                        new SeaTunnelRowType(
                                new String[] {"id", "name"},
                                new SeaTunnelDataType<?>[] {
                                    BasicType.INT_TYPE, BasicType.STRING_TYPE
                                }));
        setPrivateField(fallbackWriter, "preparedStatement", null);

        fallbackWriter.write(new SeaTunnelRow(new Object[] {2, "Bob"}));

        verify(failingStatement).execute("USE test_db");
        verify(failingStatement).close();
        verify(insertStatement).setObject(1, 2);
        verify(insertStatement).setObject(2, "Bob");
        verify(insertStatement, times(2)).addBatch();
    }

    /**
     * A real writer in traditional mode, with its insert statement prepared on {@code connection}.
     */
    private static DatabendSinkWriter traditionalWriter(
            Connection connection, SeaTunnelRowType rowType) {
        DatabendSinkConfig config = mock(DatabendSinkConfig.class);
        when(config.isCdcMode()).thenReturn(false);
        CatalogTable catalogTable = mock(CatalogTable.class);
        when(catalogTable.getSeaTunnelRowType()).thenReturn(rowType);
        return new DatabendSinkWriter(
                mock(SinkWriter.Context.class),
                connection,
                catalogTable,
                config,
                null,
                "test_db",
                "target_table",
                null,
                null,
                10,
                30);
    }

    private static String inTimeZone(String zone, Supplier<String> action) {
        TimeZone previous = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone(zone));
        try {
            return action.get();
        } finally {
            TimeZone.setDefault(previous);
        }
    }

    private DatabendSinkWriter mockCdcWriter(Statement statement) throws Exception {
        Connection connection = mock(Connection.class);
        when(connection.createStatement()).thenReturn(statement);
        when(connection.getAutoCommit()).thenReturn(true);
        ResultSet resultSet = mock(ResultSet.class);
        when(statement.executeQuery(anyString())).thenReturn(resultSet);
        PreparedStatement cdcStatement = mock(PreparedStatement.class);
        when(cdcStatement.executeBatch()).thenReturn(new int[] {1});

        DatabendSinkWriter sinkWriter = mock(DatabendSinkWriter.class);
        setPrivateField(sinkWriter, "connection", connection);
        setPrivateField(sinkWriter, "cdcPreparedStatement", cdcStatement);
        setPrivateField(sinkWriter, "isCdcMode", true);
        setPrivateField(sinkWriter, "sinkTablePath", TablePath.of("test_db", "target_table"));
        setPrivateField(sinkWriter, "rawTableName", "raw_table");
        setPrivateField(sinkWriter, "streamName", "cdc_stream");
        setPrivateField(sinkWriter, "targetTableName", "target_table");
        setPrivateField(sinkWriter, "conflictKey", "id");
        setPrivateField(
                sinkWriter,
                "runtimeRowType",
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new org.apache.seatunnel.api.table.type.SeaTunnelDataType[] {
                            BasicType.INT_TYPE, BasicType.STRING_TYPE
                        }));
        doCallRealMethod().when(sinkWriter).close();
        doCallRealMethod().when(sinkWriter).generateMergeSql();
        return sinkWriter;
    }

    // Helper method to set private fields using reflection
    private void setPrivateField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    /**
     * A writer the sink cannot create, here because the url sets a rejected binary_format, must not
     * leave its connection open: the factory closes it once and rethrows the original error.
     */
    @Test
    public void testRejectedWriterClosesItsConnection() throws Exception {
        DatabendConnection connection = connectionWithBinaryFormat("base64");

        DatabendConnectorException e =
                assertThrows(
                        DatabendConnectorException.class,
                        () -> bytesSink().createWriter(mock(SinkWriter.Context.class), connection));

        assertTrue(e.getMessage().contains("binary_format=base64"), e.getMessage());
        verify(connection, times(1)).close();
    }

    /** A failing close is kept as suppressed, so the original error still reaches the user. */
    @Test
    public void testRejectedWriterKeepsItsErrorWhenTheCloseFails() throws Exception {
        DatabendConnection connection = connectionWithBinaryFormat("base64");
        doThrow(new SQLException("close failed")).when(connection).close();

        DatabendConnectorException e =
                assertThrows(
                        DatabendConnectorException.class,
                        () -> bytesSink().createWriter(mock(SinkWriter.Context.class), connection));

        assertTrue(e.getMessage().contains("binary_format=base64"), e.getMessage());
        assertEquals(1, e.getSuppressed().length);
        assertEquals("close failed", e.getSuppressed()[0].getMessage());
        verify(connection, times(1)).close();
    }

    private static DatabendSink bytesSink() {
        Map<String, Object> options = new HashMap<>();
        options.put("url", "jdbc:databend://localhost:8000");
        options.put("username", "root");
        options.put("password", "");
        options.put("database", "db");
        options.put("table", "t");
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("databend", "db", "t"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 0, true, null, null))
                                .column(
                                        PhysicalColumn.of(
                                                "payload",
                                                PrimitiveByteArrayType.INSTANCE,
                                                0,
                                                true,
                                                null,
                                                null))
                                .build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");
        return new DatabendSink(table, ReadonlyConfig.fromMap(options));
    }

    /** A databend-jdbc connection whose binary_format url property is the given value. */
    private static DatabendConnection connectionWithBinaryFormat(String format) throws Exception {
        DatabendConnection connection = mock(DatabendConnection.class);
        when(connection.isWrapperFor(DatabendConnection.class)).thenReturn(true);
        when(connection.unwrap(DatabendConnection.class)).thenReturn(connection);
        when(connection.binaryFormat()).thenReturn(format);
        return connection;
    }
}
