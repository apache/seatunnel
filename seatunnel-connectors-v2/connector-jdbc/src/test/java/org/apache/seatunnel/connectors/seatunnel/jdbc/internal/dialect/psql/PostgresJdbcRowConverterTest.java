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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.postgresql.util.PGobject;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PostgresJdbcRowConverterTest {

    private PostgresJdbcRowConverter converter;

    @BeforeEach
    public void setUp() {
        converter = new PostgresJdbcRowConverter();
    }

    // Helper methods for test setup
    private TableSchema createTableSchema(
            String col2Name, Object col2DataType, String col2SourceType) {
        List<Column> columns = new ArrayList<>();
        columns.add(PhysicalColumn.builder().name("id").dataType(BasicType.INT_TYPE).build());
        PhysicalColumn.PhysicalColumnBuilder builder =
                PhysicalColumn.builder()
                        .name(col2Name)
                        .dataType((SeaTunnelDataType<?>) col2DataType);
        if (col2SourceType != null) {
            builder.sourceType(col2SourceType);
        }
        columns.add(builder.build());
        return TableSchema.builder().columns(columns).build();
    }

    private void stubCatalogTypeLookup(PreparedStatement statement) throws SQLException {
        Connection connection = mock(Connection.class);
        PreparedStatement lookup = mock(PreparedStatement.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(statement.getConnection()).thenReturn(connection);
        when(connection.prepareStatement(any())).thenReturn(lookup);
        when(lookup.executeQuery()).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true);
    }

    private void setupMockResultSet(
            ResultSet rs, String col1Type, String col2Type, Object col1Value, Object col2Value)
            throws SQLException {
        ResultSetMetaData metaData = mock(ResultSetMetaData.class);
        when(rs.getMetaData()).thenReturn(metaData);
        when(metaData.getColumnCount()).thenReturn(2);
        when(metaData.getColumnTypeName(1)).thenReturn(col1Type);
        when(metaData.getColumnTypeName(2)).thenReturn(col2Type);
        // Handle multiple calls to getObject() - return same value each time
        when(rs.getObject(1)).thenReturn(col1Value, col1Value);
        when(rs.getObject(2)).thenReturn(col2Value, col2Value);
        // Configure getInt() for INT type columns
        if (col1Value instanceof Integer) {
            when(rs.getInt(1)).thenReturn((Integer) col1Value);
        }
    }

    private void assertOffsetDateTime(
            OffsetDateTime offsetDateTime,
            int year,
            int month,
            int day,
            int hour,
            int minute,
            ZoneOffset offset) {
        Assertions.assertEquals(year, offsetDateTime.getYear());
        Assertions.assertEquals(month, offsetDateTime.getMonthValue());
        Assertions.assertEquals(day, offsetDateTime.getDayOfMonth());
        Assertions.assertEquals(hour, offsetDateTime.getHour());
        Assertions.assertEquals(minute, offsetDateTime.getMinute());
        Assertions.assertEquals(offset, offsetDateTime.getOffset());
    }

    @Test
    public void testStringReadDoesNotLookUpColumnByName() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        TableSchema schema = spy(createTableSchema("value", BasicType.STRING_TYPE, "VARCHAR"));
        when(rs.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnTypeName(2)).thenReturn("varchar");
        when(rs.getInt(1)).thenReturn(1);
        when(rs.getObject(2)).thenReturn("value");
        when(rs.getString(2)).thenReturn("value");

        SeaTunnelRow row = converter.toInternal(rs, schema);

        Assertions.assertEquals("value", row.getField(1));
        verify(schema, never()).getColumn("value");
    }

    @Test
    public void testNumericReadDoesNotQueryResultSetMetadata() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema schema = createTableSchema("value", BasicType.LONG_TYPE, "INT8");
        when(rs.getObject(1)).thenReturn(1);
        when(rs.getObject(2)).thenReturn(42L);
        when(rs.getInt(1)).thenReturn(1);
        when(rs.getLong(2)).thenReturn(42L);

        SeaTunnelRow row = converter.toInternal(rs, schema);

        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals(42L, row.getField(1));
        verify(rs, never()).getMetaData();
    }

    @Test
    public void testToInternalWithTimestampTzFromPGobject() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("timestamp_tz_col", LocalTimeType.OFFSET_DATE_TIME_TYPE, null);

        PGobject pgObject = new PGobject();
        pgObject.setType("timestamptz");
        pgObject.setValue("2023-05-07 14:30:00+08:00");

        setupMockResultSet(rs, "INT4", "TIMESTAMPTZ", 1, pgObject);

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));

        OffsetDateTime offsetDateTime = (OffsetDateTime) row.getField(1);
        Assertions.assertNotNull(
                offsetDateTime, "timestamp_tz_col should not be null when reading from PGobject");
        assertOffsetDateTime(offsetDateTime, 2023, 5, 7, 14, 30, ZoneOffset.ofHours(8));
    }

    @Test
    public void testToInternalWithTimestampTzFromString() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("timestamp_tz_col", LocalTimeType.OFFSET_DATE_TIME_TYPE, null);

        setupMockResultSet(rs, "INT4", "TIMESTAMPTZ", 1, "2023-05-07 14:30:00+08:00");

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));

        OffsetDateTime offsetDateTime = (OffsetDateTime) row.getField(1);
        Assertions.assertNotNull(
                offsetDateTime, "timestamp_tz_col should not be null when reading from string");
        assertOffsetDateTime(offsetDateTime, 2023, 5, 7, 14, 30, ZoneOffset.ofHours(8));
    }

    @Test
    public void testToInternalWithNullTimestampTz() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("timestamp_tz_col", LocalTimeType.OFFSET_DATE_TIME_TYPE, null);

        setupMockResultSet(rs, "INT4", "TIMESTAMPTZ", 1, null);

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertNull(row.getField(1), "timestamp_tz_col should be null");
    }

    @Test
    public void testTimeReadAndWritePreserveMicroseconds() throws SQLException {
        LocalTime expected = LocalTime.parse("12:34:56.123456");
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("time_col", LocalTimeType.LOCAL_TIME_TYPE, "time(6)");
        setupMockResultSet(rs, "INT4", "TIME", 1, expected);
        when(rs.getObject(2, LocalTime.class)).thenReturn(expected);

        SeaTunnelRow result = converter.toInternal(rs, tableSchema);
        Assertions.assertEquals(expected, result.getField(1));

        PreparedStatement statement = mock(PreparedStatement.class);
        converter.toExternal(
                tableSchema, null, new SeaTunnelRow(new Object[] {1, expected}), statement);
        verify(statement).setObject(2, expected);
    }

    @Test
    public void testToInternalWithGeometryType() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("geometry_col", BasicType.STRING_TYPE, "GEOMETRY");

        setupMockResultSet(rs, "INT4", "GEOMETRY", 1, "POINT(1 2)");

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals("POINT(1 2)", row.getField(1));
    }

    @Test
    public void testToInternalWithNullGeometryType() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("geometry_col", BasicType.STRING_TYPE, "GEOMETRY");

        setupMockResultSet(rs, "INT4", "GEOMETRY", 1, null);

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertNull(row.getField(1), "geometry_col should be null");
    }

    @Test
    public void testToExternalWithGeometryType() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("geometry_col", BasicType.STRING_TYPE, "geometry");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "0102FF"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());

        Object arg = captor.getValue();
        Assertions.assertTrue(arg instanceof PGobject);
        PGobject pg = (PGobject) arg;
        Assertions.assertEquals("geometry", pg.getType());
        Assertions.assertEquals("0102FF", pg.getValue());
    }

    @Test
    public void testToExternalWithGeometryTypeFromDatabaseSchema() throws SQLException {
        TableSchema writeSchema = createTableSchema("geometry_col", BasicType.STRING_TYPE, null);
        TableSchema databaseSchema =
                createTableSchema("geometry_col", BasicType.STRING_TYPE, "geometry");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "0102FF"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(writeSchema, databaseSchema, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());

        Object arg = captor.getValue();
        Assertions.assertTrue(arg instanceof PGobject);
        PGobject pg = (PGobject) arg;
        Assertions.assertEquals("geometry", pg.getType());
        Assertions.assertEquals("0102FF", pg.getValue());
    }

    @Test
    public void testToInternalWithGeographyType() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("geography_col", BasicType.STRING_TYPE, "GEOGRAPHY");

        setupMockResultSet(rs, "INT4", "GEOGRAPHY", 1, "POINT(1 2)");

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals("POINT(1 2)", row.getField(1));
    }

    @Test
    public void testToInternalWithNormalDecimalValue() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);

        setupMockResultSet(rs, "INT4", "NUMERIC", 1, null);
        when(rs.getBigDecimal(2)).thenReturn(new BigDecimal("123.45"));

        SeaTunnelRow row = new PostgresJdbcRowConverter(true).toInternal(rs, tableSchema);

        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertEquals(new BigDecimal("123.45"), row.getField(1));
    }

    @Test
    public void testToInternalWithNumericSpecialValueAsNull() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);

        setupMockResultSet(rs, "INT4", "NUMERIC", 1, null);
        when(rs.getBigDecimal(2))
                .thenThrow(
                        new PSQLException(
                                "Bad value for type BigDecimal : NaN",
                                PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));
        when(rs.getString(2)).thenReturn("NaN");

        SeaTunnelRow row = new PostgresJdbcRowConverter(true).toInternal(rs, tableSchema);

        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertNull(row.getField(1));
    }

    @Test
    public void testToInternalWithNumericSpecialValueWithoutNarrowing() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);

        setupMockResultSet(rs, "INT4", "NUMERIC", 1, null);
        when(rs.getBigDecimal(2))
                .thenThrow(
                        new PSQLException(
                                "Bad value for type BigDecimal : NaN",
                                PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));

        Assertions.assertThrows(
                SQLException.class,
                () -> new PostgresJdbcRowConverter().toInternal(rs, tableSchema));
    }

    @Test
    public void testToInternalWithBinaryNumericInfinityAsNull() throws SQLException {
        // In the binary protocol pgjdbc cannot decode the sign word of Infinity and -Infinity
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);
        for (int sign : new int[] {0xD000, 0xF000}) {
            ResultSet rs = mockBinaryNumeric(binaryNumericHeader(0, sign));

            SeaTunnelRow row = new PostgresJdbcRowConverter(true).toInternal(rs, tableSchema);

            Assertions.assertEquals(1, row.getField(0));
            Assertions.assertNull(row.getField(1), "sign " + Integer.toHexString(sign));
        }
    }

    @Test
    public void testToInternalKeepsBinaryNumericInfinityErrorWithoutOption() throws SQLException {
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);
        ResultSet rs = mockBinaryNumeric(binaryNumericHeader(0, 0xD000));

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new PostgresJdbcRowConverter().toInternal(rs, tableSchema));
    }

    @Test
    public void testToInternalRethrowsBinaryNumericErrorForOrdinaryValue() throws SQLException {
        // One digit word: not an infinity even though the driver failed to decode the value
        TableSchema tableSchema = createTableSchema("decimal_col", new DecimalType(10, 2), null);
        ResultSet rs = mockBinaryNumeric(new byte[] {0, 1, 0, 0, (byte) 0xD0, 0, 0, 0, 0, 1});

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new PostgresJdbcRowConverter(true).toInternal(rs, tableSchema));
    }

    @Test
    public void testIsBinaryNumericInfinity() throws SQLException {
        Assertions.assertTrue(
                PostgresJdbcRowConverter.isBinaryNumericInfinity(
                        mockBinaryNumeric(binaryNumericHeader(0, 0xD000)), 2));
        Assertions.assertTrue(
                PostgresJdbcRowConverter.isBinaryNumericInfinity(
                        mockBinaryNumeric(binaryNumericHeader(0, 0xF000)), 2));
        // A digit word, the NaN sign (decoded as a Double by the driver) or a positive sign
        Assertions.assertFalse(
                PostgresJdbcRowConverter.isBinaryNumericInfinity(
                        mockBinaryNumeric(binaryNumericHeader(1, 0xD000)), 2));
        Assertions.assertFalse(
                PostgresJdbcRowConverter.isBinaryNumericInfinity(
                        mockBinaryNumeric(binaryNumericHeader(0, 0xC000)), 2));
        Assertions.assertFalse(
                PostgresJdbcRowConverter.isBinaryNumericInfinity(
                        mockBinaryNumeric(binaryNumericHeader(0, 0x0000)), 2));
    }

    /** A NUMERIC column at index 2 whose binary value the driver cannot decode. */
    private ResultSet mockBinaryNumeric(byte[] rawValue) throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        setupMockResultSet(rs, "INT4", "NUMERIC", 1, null);
        IllegalArgumentException invalidSign =
                new IllegalArgumentException("invalid sign in \"numeric\" value");
        when(rs.getBigDecimal(2)).thenThrow(invalidSign);
        when(rs.getString(2)).thenThrow(invalidSign);
        when(rs.getBytes(2)).thenReturn(rawValue);
        return rs;
    }

    /** Builds the 8-byte header of a binary PostgreSQL numeric value without digit words. */
    private static byte[] binaryNumericHeader(int digitCount, int sign) {
        return new byte[] {
            (byte) (digitCount >> 8), (byte) digitCount, 0, 0, (byte) (sign >> 8), (byte) sign, 0, 0
        };
    }

    @Test
    public void testNumericSpecialValueIsLoggedOncePerColumn() {
        PostgresJdbcRowConverter converter = new PostgresJdbcRowConverter(true);

        // The first occurrence per column is logged, the following ones are not
        Assertions.assertTrue(converter.shouldLogNumericSpecialValue(2));
        Assertions.assertFalse(converter.shouldLogNumericSpecialValue(2));
        Assertions.assertFalse(converter.shouldLogNumericSpecialValue(2));
        // Another column is logged again on its first occurrence
        Assertions.assertTrue(converter.shouldLogNumericSpecialValue(3));
    }

    @Test
    public void testToInternalWithNullGeographyType() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        TableSchema tableSchema =
                createTableSchema("geography_col", BasicType.STRING_TYPE, "GEOGRAPHY");

        setupMockResultSet(rs, "INT4", "GEOGRAPHY", 1, null);

        SeaTunnelRow row = converter.toInternal(rs, tableSchema);

        Assertions.assertNotNull(row);
        Assertions.assertEquals(1, row.getField(0));
        Assertions.assertNull(row.getField(1), "geography_col should be null");
    }

    @Test
    public void testToExternalWithGeographyType() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("geography_col", BasicType.STRING_TYPE, "geography");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "0102FF"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());

        Object arg = captor.getValue();
        Assertions.assertTrue(arg instanceof PGobject);
        PGobject pg = (PGobject) arg;
        Assertions.assertEquals("geography", pg.getType());
        Assertions.assertEquals("0102FF", pg.getValue());
    }

    @Test
    public void testToExternalKeepsQuotedMixedCaseEnumType() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("elementType", BasicType.STRING_TYPE, "\"ChapterElementType\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "paragraph"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        Assertions.assertTrue(captor.getValue() instanceof PGobject);
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("\"ChapterElementType\"", pg.getType());
        Assertions.assertEquals("paragraph", pg.getValue());
    }

    @Test
    public void testToExternalKeepsQuotedEnumAfterSchemaQualifier() throws SQLException {
        TableSchema tableSchema =
                createTableSchema(
                        "elementType", BasicType.STRING_TYPE, "public.\"ChapterElementType\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "paragraph"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("public.\"ChapterElementType\"", pg.getType());
    }

    @Test
    public void testToExternalKeepsSchemaQualifiedQuotedEnum() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("roles", BasicType.STRING_TYPE, "tenant.\"Role\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "ADMIN"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("tenant.\"Role\"", pg.getType());
        Assertions.assertEquals("ADMIN", pg.getValue());
    }

    @Test
    public void testToExternalKeepsQuotedEnumWithSpace() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("status", BasicType.STRING_TYPE, "\"Order Status\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "open"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("\"Order Status\"", pg.getType());
    }

    @Test
    public void testToExternalKeepsEscapedQuoteInEnumName() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("status", BasicType.STRING_TYPE, "\"Order\"\"Status\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "open"});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "open", Types.OTHER);
    }

    @Test
    public void testToExternalKeepsSchemaQualifiedEscapedQuoteEnum() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("status", BasicType.STRING_TYPE, "tenant.\"Order\"\"Status\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "closed"});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "closed", Types.OTHER);
    }

    @Test
    public void testToExternalKeepsUserSchemaTypeNamedText() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("label", BasicType.STRING_TYPE, "tenant.\"text\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "literal"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("tenant.\"text\"", pg.getType());
    }

    @Test
    public void testToExternalKeepsQuotedUppercaseTextAsUserType() throws SQLException {
        TableSchema tableSchema = createTableSchema("label", BasicType.STRING_TYPE, "\"TEXT\"");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "literal"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("\"TEXT\"", pg.getType());
    }

    @Test
    public void testToExternalLeavesPgCatalogTextOnStringBinding() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("body", BasicType.STRING_TYPE, "pg_catalog.text");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "plain"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setString(2, "plain");
    }

    @Test
    public void testToExternalBindsUnquotedEnumType() throws SQLException {
        TableSchema tableSchema = createTableSchema("state", BasicType.STRING_TYPE, "ticket_state");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "open"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        PGobject pg = (PGobject) captor.getValue();
        Assertions.assertEquals("ticket_state", pg.getType());
        Assertions.assertEquals("open", pg.getValue());
    }

    @Test
    public void testToExternalLeavesJsonbOnStringBinding() throws SQLException {
        TableSchema tableSchema = createTableSchema("input", BasicType.STRING_TYPE, "jsonb");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "{\"a\":1}"});
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setString(2, "{\"a\":1}");
    }

    @Test
    public void testToExternalKeepsQuotedEnumArrayElementType() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("roles", ArrayType.STRING_ARRAY_TYPE, "\"Role\"[]");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, new String[] {"ADMIN"}});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "{\"ADMIN\"}", Types.OTHER);
        verify(statement, never()).setArray(eq(2), any(Array.class));
    }

    @Test
    public void testToExternalKeepsSchemaQualifiedEnumArray() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("roles", ArrayType.STRING_ARRAY_TYPE, "tenant.\"Role\"[]");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, new String[] {"ADMIN"}});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "{\"ADMIN\"}", Types.OTHER);
        verify(statement, never()).setArray(eq(2), any(Array.class));
    }

    @Test
    public void testToExternalBindsSchemaQualifiedUnquotedEnumArray() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("moods", ArrayType.STRING_ARRAY_TYPE, "public.mood[]");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, new String[] {"happy", "sad"}});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "{\"happy\",\"sad\"}", Types.OTHER);
        verify(statement, never()).setArray(eq(2), any(Array.class));
    }

    @Test
    public void testToExternalBindsEscapedQuoteEnumArray() throws SQLException {
        TableSchema tableSchema =
                createTableSchema("statuses", ArrayType.STRING_ARRAY_TYPE, "\"Order\"\"Status\"[]");

        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, new String[] {"OPEN", "CLOSED"}});
        PreparedStatement statement = mock(PreparedStatement.class);
        stubCatalogTypeLookup(statement);

        converter.toExternal(tableSchema, null, row, statement);

        verify(statement).setObject(2, "{\"OPEN\",\"CLOSED\"}", Types.OTHER);
        verify(statement, never()).setArray(eq(2), any(Array.class));
    }
}
