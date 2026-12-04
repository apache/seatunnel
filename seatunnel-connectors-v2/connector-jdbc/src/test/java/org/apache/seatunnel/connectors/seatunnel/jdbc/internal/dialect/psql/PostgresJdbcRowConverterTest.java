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
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.JdbcDialectLoader;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.cockroachdb.CockroachDBRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.dsql.DsqlJdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.highgo.HighGoDialectFactory;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.highgo.HighGoJdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.opengauss.OpenGaussJdbcRowConverter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.postgresql.util.PGobject;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.math.BigDecimal;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.mockito.Mockito.eq;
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

    /**
     * Guards the runtime loader entry and serializable vendor converters across compatibility
     * modes.
     */
    @Test
    public void testVendorRuntimeFactoriesPreserveBindingAndNumericSemantics() throws Exception {
        for (String url :
                new String[] {"jdbc:highgo://localhost/test", "jdbc:opengauss://localhost/test"}) {
            for (String mode : new String[] {"postgres", "postgresLow"}) {
                for (boolean numericAsNull : new boolean[] {false, true}) {
                    if (url.startsWith("jdbc:highgo:")) {
                        JdbcDialect legacyFactoryDialect =
                                new HighGoDialectFactory().create(mode, "lowercase");
                        Assertions.assertEquals(
                                "postgresLow".equals(mode),
                                !legacyFactoryDialect
                                        .getUpsertStatement(
                                                "public",
                                                "target",
                                                new String[] {"id", "value"},
                                                new String[] {"id"})
                                        .isPresent());
                        assertStringBinding(
                                (PostgresJdbcRowConverter) legacyFactoryDialect.getRowConverter());
                    }
                    JdbcConnectionConfig config =
                            JdbcConnectionConfig.builder()
                                    .numericSpecialValueAsNull(numericAsNull)
                                    .build();
                    JdbcDialect dialect =
                            JdbcDialectLoader.load(url, mode, null, "lowercase", config);
                    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
                        output.writeObject(dialect);
                    }
                    try (ObjectInputStream input =
                            new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
                        dialect = (JdbcDialect) input.readObject();
                    }
                    Assertions.assertEquals("lowercase", ((PostgresDialect) dialect).fieldIde);
                    Optional<String> upsert =
                            dialect.getUpsertStatement(
                                    "public",
                                    "target",
                                    new String[] {"id", "value"},
                                    new String[] {"id"});
                    if (url.startsWith("jdbc:opengauss:")) {
                        Assertions.assertTrue(upsert.get().contains("ON DUPLICATE KEY UPDATE"));
                    } else if ("postgresLow".equals(mode)) {
                        Assertions.assertFalse(upsert.isPresent());
                    } else {
                        Assertions.assertTrue(upsert.get().contains("ON CONFLICT"));
                    }
                    assertStringBinding((PostgresJdbcRowConverter) dialect.getRowConverter());
                    ResultSet rs = mock(ResultSet.class);
                    TableSchema schema =
                            createTableSchema("decimal_col", new DecimalType(10, 2), null);
                    setupMockResultSet(rs, "INT4", "NUMERIC", 1, null);
                    when(rs.getBigDecimal(2))
                            .thenThrow(
                                    new PSQLException(
                                            "Bad value for type BigDecimal : NaN",
                                            PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));
                    when(rs.getString(2)).thenReturn("NaN");
                    if (numericAsNull) {
                        SeaTunnelRow row = dialect.getRowConverter().toInternal(rs, schema);
                        Assertions.assertEquals(1, row.getField(0));
                        Assertions.assertNull(row.getField(1));
                    } else {
                        JdbcDialect strictDialect = dialect;
                        Assertions.assertThrows(
                                SQLException.class,
                                () -> strictDialect.getRowConverter().toInternal(rs, schema));
                    }
                }
            }
        }
    }

    @Test
    public void testGreenplumNativeRuntimeUsesStringBinding() throws Exception {
        JdbcDialect dialect =
                JdbcDialectLoader.load(
                        "jdbc:pivotal:greenplum://localhost:5432;DatabaseName=test",
                        "postgres",
                        null,
                        "",
                        null);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(dialect);
        }
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            dialect = (JdbcDialect) input.readObject();
        }
        assertStringBinding((PostgresJdbcRowConverter) dialect.getRowConverter());
    }

    @Test
    public void testCockroachDbJsonUsesStringBinding() throws SQLException {
        assertStringBinding(new CockroachDBRowConverter());
    }

    @Test
    public void testOpenGaussJsonUsesStringBinding() throws SQLException {
        assertStringBinding(new OpenGaussJdbcRowConverter());
    }

    @Test
    public void testDsqlJsonUsesStringBinding() throws SQLException {
        assertStringBinding(new DsqlJdbcRowConverter());
    }

    @Test
    public void testHighGoJsonUsesStringBinding() throws SQLException {
        assertStringBinding(new HighGoJdbcRowConverter());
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
    public void testToExternalWithPostgresJsonTargetType() throws SQLException {
        assertPostgresTypedObject("json", "{\"id\":1}");
    }

    @Test
    public void testToExternalWithPostgresJsonbTargetType() throws SQLException {
        assertPostgresTypedObject("jsonb", "{\"id\":1}");
    }

    @Test
    public void testToExternalWithPostgresUuidTargetType() throws SQLException {
        assertPostgresTypedObject("uuid", "550e8400-e29b-41d4-a716-446655440000");
    }

    @Test
    public void testIncomingUuidWithoutMatchingTargetColumnUsesStringBinding() throws SQLException {
        String uuid = "550e8400-e29b-41d4-a716-446655440000";
        TableSchema input = createTableSchema("source_id", BasicType.STRING_TYPE, "uuid");
        TableSchema target = createTableSchema("other_id", BasicType.STRING_TYPE, "uuid");
        PreparedStatement statement = mock(PreparedStatement.class);
        converter.toExternal(input, target, new SeaTunnelRow(new Object[] {1, uuid}), statement);
        verify(statement).setString(2, uuid);
    }

    private void assertPostgresTypedObject(String sourceType, String value) throws SQLException {
        TableSchema tableSchema = createTableSchema("value", BasicType.STRING_TYPE, null);
        TableSchema databaseTableSchema =
                createTableSchema("value", BasicType.STRING_TYPE, sourceType);
        PreparedStatement statement = mock(PreparedStatement.class);

        converter.toExternal(
                tableSchema,
                databaseTableSchema,
                new SeaTunnelRow(new Object[] {1, value}),
                statement);

        ArgumentCaptor<Object> captor = ArgumentCaptor.forClass(Object.class);
        verify(statement).setObject(eq(2), captor.capture());
        Object valueObject = captor.getValue();
        Assertions.assertTrue(valueObject instanceof PGobject);
        PGobject object = (PGobject) valueObject;
        Assertions.assertEquals(sourceType, object.getType());
        Assertions.assertEquals(value, object.getValue());
    }

    private void assertStringBinding(PostgresJdbcRowConverter rowConverter) throws SQLException {
        for (String sourceType : new String[] {"json", "jsonb", "uuid"}) {
            String value =
                    "uuid".equals(sourceType)
                            ? "123e4567-e89b-12d3-a456-426614174000"
                            : "{\"key\":\"value\"}";
            TableSchema tableSchema = createTableSchema("value", BasicType.STRING_TYPE, null);
            TableSchema databaseTableSchema =
                    createTableSchema("value", BasicType.STRING_TYPE, sourceType);
            PreparedStatement statement = mock(PreparedStatement.class);
            rowConverter.toExternal(
                    tableSchema,
                    databaseTableSchema,
                    new SeaTunnelRow(new Object[] {1, value}),
                    statement);
            verify(statement).setString(2, value);
        }
    }
}
