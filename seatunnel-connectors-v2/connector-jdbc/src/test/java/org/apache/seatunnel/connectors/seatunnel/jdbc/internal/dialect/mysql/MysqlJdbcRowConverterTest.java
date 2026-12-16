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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql;

import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.JdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.GenericDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.starrocks.StarRocksDialect;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import javax.sql.rowset.serial.SerialBlob;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Calendar;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MysqlJdbcRowConverterTest {

    @Test
    public void testTimestampReadAndWritePreserveLocalFields() throws Exception {
        for (LocalDateTime expected :
                new LocalDateTime[] {
                    LocalDateTime.parse("2026-01-01T12:34:56.123456"),
                    LocalDateTime.parse("2026-03-08T02:30:00.123456"),
                    LocalDateTime.parse("2026-11-01T01:30:00.654321")
                }) {
            TableSchema schema = timestampSchema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
            MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
            ResultSet resultSet = mock(ResultSet.class);
            when(resultSet.getObject(1, LocalDateTime.class)).thenReturn(expected);
            SeaTunnelRow row = converter.toInternal(resultSet, schema);
            assertEquals(expected, row.getField(0));

            PreparedStatement statement = mock(PreparedStatement.class);
            converter.toExternal(schema, schema, row, statement);
            verify(statement).setObject(1, expected);
            verify(statement, never()).setTimestamp(eq(1), any(Timestamp.class));
        }
    }

    @Test
    public void testTimestampNullBindingIsUnchanged() throws Exception {
        TableSchema schema = timestampSchema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        ResultSet resultSet = mock(ResultSet.class);
        SeaTunnelRow row = converter.toInternal(resultSet, schema);
        assertEquals(null, row.getField(0));
        PreparedStatement statement = mock(PreparedStatement.class);
        converter.toExternal(schema, row, statement);
        verify(statement).setObject(1, null);
        verify(statement, never()).setTimestamp(eq(1), any(Timestamp.class));
    }

    @Test
    public void testTimestampBindingFailureIsNotRetriedWithTimestamp() throws Exception {
        TableSchema schema = timestampSchema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        LocalDateTime value = LocalDateTime.parse("2026-01-01T12:34:56.123456");
        PreparedStatement statement = mock(PreparedStatement.class);
        SQLException failure = new SQLException("binding failed", "22007");
        doThrow(failure).when(statement).setObject(1, value);
        JdbcConnectorException actual =
                assertThrows(
                        JdbcConnectorException.class,
                        () ->
                                new MysqlJdbcRowConverter()
                                        .toExternal(
                                                schema,
                                                new SeaTunnelRow(new Object[] {value}),
                                                statement));
        assertSame(failure, actual.getCause());
        verify(statement, never()).setTimestamp(eq(1), any(Timestamp.class));
    }

    @Test
    public void testDefaultAndStarRocksTimestampBindingsAreUnchanged() throws Exception {
        LocalDateTime value = LocalDateTime.parse("2026-01-01T12:34:56.123456");
        TableSchema schema = timestampSchema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        for (JdbcRowConverter converter :
                new JdbcRowConverter[] {
                    new GenericDialect().getRowConverter(), new StarRocksDialect().getRowConverter()
                }) {
            PreparedStatement statement = mock(PreparedStatement.class);
            converter.toExternal(schema, new SeaTunnelRow(new Object[] {value}), statement);
            ArgumentCaptor<Timestamp> timestamp = ArgumentCaptor.forClass(Timestamp.class);
            verify(statement).setTimestamp(eq(1), timestamp.capture());
            assertEquals(value, timestamp.getValue().toLocalDateTime());
            verify(statement, never()).setObject(1, value);
        }
    }

    @Test
    public void testTimestampTzBindingAndUtcFallbackAreUnchanged() throws Exception {
        TableSchema schema = timestampSchema(LocalTimeType.OFFSET_DATE_TIME_TYPE);
        OffsetDateTime value = OffsetDateTime.parse("2026-01-01T12:34:56.123456+08:00");
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        PreparedStatement statement = mock(PreparedStatement.class);
        converter.toExternal(schema, new SeaTunnelRow(new Object[] {value}), statement);
        verify(statement).setObject(1, value);

        PreparedStatement legacy = mock(PreparedStatement.class);
        doThrow(new SQLException("unsupported")).when(legacy).setObject(1, value);
        converter.toExternal(schema, new SeaTunnelRow(new Object[] {value}), legacy);
        ArgumentCaptor<Timestamp> timestamp = ArgumentCaptor.forClass(Timestamp.class);
        ArgumentCaptor<Calendar> calendar = ArgumentCaptor.forClass(Calendar.class);
        verify(legacy).setTimestamp(eq(1), timestamp.capture(), calendar.capture());
        assertEquals(value.toInstant(), timestamp.getValue().toInstant());
        assertEquals("UTC", calendar.getValue().getTimeZone().getID());
    }

    private TableSchema timestampSchema(LocalTimeType<?> type) {
        return TableSchema.builder()
                .column(PhysicalColumn.builder().name("timestamp_col").dataType(type).build())
                .build();
    }

    @Test
    public void testTimeReadAndWritePreserveMicroseconds() throws Exception {
        LocalTime expected = LocalTime.parse("12:34:56.123456");
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("time_col")
                                        .dataType(LocalTimeType.LOCAL_TIME_TYPE)
                                        .build())
                        .build();
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        ResultSet resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1, LocalTime.class)).thenReturn(expected);

        SeaTunnelRow result = converter.toInternal(resultSet, tableSchema);
        assertEquals(expected, result.getField(0));

        PreparedStatement statement = mock(PreparedStatement.class);
        converter.toExternal(tableSchema, new SeaTunnelRow(new Object[] {expected}), statement);
        ArgumentCaptor<Timestamp> timestamp = ArgumentCaptor.forClass(Timestamp.class);
        verify(statement).setTimestamp(org.mockito.ArgumentMatchers.eq(1), timestamp.capture());
        assertEquals(expected.getNano(), timestamp.getValue().getNanos());
    }

    @Test
    public void testStringReadPreservesDriverDecodingAndNulls() throws SQLException {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("value")
                                        .dataType(BasicType.STRING_TYPE)
                                        .build())
                        .build();
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        when(rs.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnClassName(1)).thenReturn(String.class.getName());
        // Object and string getters can use different CLOB encodings.
        for (String expected : new String[] {"中文é", "", null}) {
            when(rs.getObject(1)).thenReturn(expected == null ? null : "object getter value");
            when(rs.getString(1)).thenReturn(expected);
            assertEquals(expected, converter.toInternal(rs, schema).getField(0));
        }
        verify(rs, never()).getObject(1);
        verify(rs, times(3)).getString(1);

        ResultSet starRocks = mock(ResultSet.class);
        when(starRocks.getObject(1)).thenReturn("legacy");
        when(starRocks.getString(1)).thenReturn("legacy");
        assertEquals(
                "legacy",
                new StarRocksDialect().getRowConverter().toInternal(starRocks, schema).getField(0));
        verify(starRocks, never()).getMetaData();
    }

    @Test
    public void testStringReadPreservesBlobFallbackAndRelease() throws SQLException {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("value")
                                        .dataType(BasicType.STRING_TYPE)
                                        .build())
                        .build();
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        String expected = "中文 Blob é";
        for (boolean metadataSupported : new boolean[] {true, false}) {
            ResultSet rs = mock(ResultSet.class);
            ResultSetMetaData metadata = mock(ResultSetMetaData.class);
            when(metadata.getColumnClassName(1)).thenReturn(java.sql.Blob.class.getName());
            if (metadataSupported) {
                when(rs.getMetaData()).thenReturn(metadata);
            } else {
                when(rs.getMetaData()).thenThrow(new SQLFeatureNotSupportedException());
            }
            SerialBlob blob = new SerialBlob(expected.getBytes(StandardCharsets.UTF_8));
            when(rs.getObject(1)).thenReturn(blob);
            when(rs.getString(1)).thenReturn("driver Blob locator");
            assertEquals(expected, converter.toInternal(rs, schema).getField(0));
            assertThrows(SQLException.class, blob::length);
        }
    }

    @Test
    public void testStringReadTracksTheCurrentResultSet() throws SQLException {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("value")
                                        .dataType(BasicType.STRING_TYPE)
                                        .build())
                        .build();
        MysqlJdbcRowConverter converter = new MysqlJdbcRowConverter();
        ResultSet text = mock(ResultSet.class);
        ResultSetMetaData textMetadata = mock(ResultSetMetaData.class);
        when(text.getMetaData()).thenReturn(textMetadata);
        when(textMetadata.getColumnClassName(1)).thenReturn(String.class.getName());
        when(text.getObject(1)).thenReturn("object getter value");
        when(text.getString(1)).thenReturn("first");
        assertEquals("first", converter.toInternal(text, schema).getField(0));

        ResultSet binary = mock(ResultSet.class);
        ResultSetMetaData binaryMetadata = mock(ResultSetMetaData.class);
        when(binary.getMetaData()).thenReturn(binaryMetadata);
        when(binaryMetadata.getColumnClassName(1)).thenReturn(java.sql.Blob.class.getName());
        String expected = "中文 Blob é";
        SerialBlob blob = new SerialBlob(expected.getBytes(StandardCharsets.UTF_8));
        when(binary.getObject(1)).thenReturn(blob);
        when(binary.getString(1)).thenReturn("driver Blob locator");
        assertEquals(expected, converter.toInternal(binary, schema).getField(0));
        assertThrows(SQLException.class, blob::length);

        when(text.getString(1)).thenReturn("second");
        assertEquals("second", converter.toInternal(text, schema).getField(0));
    }
}
