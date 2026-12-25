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

package org.apache.seatunnel.connectors.seatunnel.jdbc.utils;

import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import com.ibm.db2.jcc.DBTimestamp;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Calendar;
import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class JdbcFieldTypeUtilsTest {

    @Test
    public void testGetLocalDateTimeUsesTypedGetter() throws SQLException {
        LocalDateTime expected = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123456789);
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalDateTime.class)).thenReturn(expected);

        assertEquals(expected, JdbcFieldTypeUtils.getLocalDateTime(rs, 1));
    }

    @Test
    public void testGetLocalDateTimeFallsBackForJdbc3Driver() throws SQLException {
        LocalDateTime expected = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 123456789);
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalDateTime.class)).thenThrow(new AbstractMethodError());
        when(rs.getTimestamp(eq(1), any(Calendar.class))).thenReturn(Timestamp.valueOf(expected));

        assertEquals(expected, JdbcFieldTypeUtils.getLocalDateTime(rs, 1));
    }

    @Test
    public void testGetLocalDateTimePreservesNullForJdbc3Driver() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalDateTime.class)).thenThrow(new AbstractMethodError());
        when(rs.getTimestamp(eq(1), any(Calendar.class))).thenReturn(null);

        assertNull(JdbcFieldTypeUtils.getLocalDateTime(rs, 1));
    }

    @Test
    public void testGetLocalDateTimePropagatesUnrelatedLinkageError() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        NoClassDefFoundError failure = new NoClassDefFoundError("driver dependency");
        when(rs.getObject(1, LocalDateTime.class)).thenThrow(failure);

        assertSame(
                failure,
                assertThrows(
                        NoClassDefFoundError.class,
                        () -> JdbcFieldTypeUtils.getLocalDateTime(rs, 1)));
    }

    @Test
    public void testGetLocalTimePreservesMicroseconds() throws SQLException {
        LocalTime expected = LocalTime.parse("12:34:56.123456");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalTime.class)).thenReturn(expected);

        assertEquals(expected, JdbcFieldTypeUtils.getLocalTime(rs, 1));
    }

    @Test
    public void testGetLocalTimeFallsBackToFractionalText() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalTime.class)).thenThrow(new SQLFeatureNotSupportedException());
        when(rs.getString(1)).thenReturn("12:34:56.123456");

        assertEquals(LocalTime.parse("12:34:56.123456"), JdbcFieldTypeUtils.getLocalTime(rs, 1));
    }

    @Test
    public void testGetLocalTimeFallsBackToOffsetTimeText() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalTime.class)).thenThrow(new SQLException("unsupported time type"));
        when(rs.getString(1)).thenReturn("12:34:56.123456+08:00");

        assertEquals(LocalTime.parse("12:34:56.123456"), JdbcFieldTypeUtils.getLocalTime(rs, 1));
    }

    @Test
    public void testGetLocalTimeFallsBackToShortOffsetTimeText() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1, LocalTime.class)).thenThrow(new SQLException("unsupported time type"));
        when(rs.getString(1)).thenReturn("12:34:56.123456+08");

        assertEquals(LocalTime.parse("12:34:56.123456"), JdbcFieldTypeUtils.getLocalTime(rs, 1));
    }

    @Test
    public void testGetLocalTimeReportsUnparseableFallbackTextAsSqlException() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        SQLException original = new SQLException("unsupported time type");
        when(rs.getObject(1, LocalTime.class)).thenThrow(original);
        when(rs.getString(1)).thenReturn("24:00:00");

        SQLException exception =
                org.junit.jupiter.api.Assertions.assertThrows(
                        SQLException.class, () -> JdbcFieldTypeUtils.getLocalTime(rs, 1));
        assertEquals(original, exception.getCause());
    }

    @Test
    public void testGetOffsetDateTimeFromTimestampUsesInstant() throws SQLException {
        Instant instant = Instant.parse("2025-01-01T00:00:00Z");
        Timestamp timestamp = Timestamp.from(instant);

        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(timestamp);
        // getString is called as the primary parse path for Timestamp objects;
        // return an ISO-8601 string so parseOffsetDateTimeFromString can convert it.
        when(rs.getString(1)).thenReturn("2025-01-01T00:00:00Z");
        OffsetDateTime result = JdbcFieldTypeUtils.getOffsetDateTime(rs, 1);

        assertEquals(instant, result.toInstant());
        assertEquals(ZoneOffset.UTC, result.getOffset());
    }

    @Test
    public void testGetOffsetDateTimeFromDate() throws SQLException {
        Instant instant = Instant.parse("2025-02-02T12:34:56Z");
        Date date = Date.from(instant);

        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(date);
        OffsetDateTime result = JdbcFieldTypeUtils.getOffsetDateTime(rs, 1);

        assertEquals(instant, result.toInstant());
        assertEquals(ZoneOffset.UTC, result.getOffset());
    }

    @Test
    public void testGetOffsetDateTimeFromEpochMilli() throws SQLException {
        Instant instant = Instant.parse("2025-03-03T08:00:00Z");
        long epochMilli = instant.toEpochMilli();

        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(epochMilli);
        OffsetDateTime result = JdbcFieldTypeUtils.getOffsetDateTime(rs, 1);

        assertEquals(instant, result.toInstant());
        assertEquals(ZoneOffset.UTC, result.getOffset());
    }

    @Test
    public void testGetOffsetDateTimeFromIsoString() throws SQLException {
        Instant instant = Instant.parse("2025-04-04T16:20:30Z");
        String value = "2025-04-04T16:20:30Z";

        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(value);
        OffsetDateTime result = JdbcFieldTypeUtils.getOffsetDateTime(rs, 1);

        assertEquals(instant, result.toInstant());
        assertEquals(ZoneOffset.UTC, result.getOffset());
    }

    @Test
    public void testGetOffsetDateTimeFromDb2TimestampPreservesOffsetAndTruncatesPicos()
            throws SQLException {
        DBTimestamp timestamp =
                DBTimestamp.valueOfDBString("2010-10-28-00.22.33.123456789012-05:00");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(1)).thenReturn(timestamp);

        OffsetDateTime result = JdbcFieldTypeUtils.getOffsetDateTime(rs, 1);

        assertEquals(OffsetDateTime.parse("2010-10-28T00:22:33.123456789-05:00"), result);
        verify(rs, never()).getString(1);
    }

    @Test
    public void testInvalidDb2TimestampHasColumnContextWithoutRowValue() throws SQLException {
        DBTimestamp timestamp = mock(DBTimestamp.class);
        when(timestamp.toDBString(true)).thenReturn(null, "", "invalid-private-value");
        ResultSet rs = mock(ResultSet.class);
        when(rs.getObject(3)).thenReturn(timestamp);
        for (int i = 0; i < 3; i++) {
            SQLException error =
                    assertThrows(
                            SQLException.class, () -> JdbcFieldTypeUtils.getOffsetDateTime(rs, 3));
            assertEquals(
                    "Invalid com.ibm.db2.jcc.DBTimestamp value at column 3", error.getMessage());
            assertNull(error.getCause());
        }
    }

    @Test
    public void testGetBigDecimalWithNormalValue() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getBigDecimal(1)).thenReturn(new BigDecimal("123.45"));

        assertEquals(new BigDecimal("123.45"), JdbcFieldTypeUtils.getBigDecimal(rs, 1));
    }

    @Test
    public void testGetBigDecimalWithNumericNaN() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getBigDecimal(1))
                .thenThrow(
                        new PSQLException(
                                "Bad value for type BigDecimal : NaN",
                                PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));
        when(rs.getString(1)).thenReturn("NaN");

        assertNull(JdbcFieldTypeUtils.getBigDecimal(rs, 1, true));
    }

    @Test
    public void testGetBigDecimalWithNumericInfinity() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getBigDecimal(1))
                .thenThrow(
                        new PSQLException(
                                "Bad value for type BigDecimal : Infinity",
                                PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));
        when(rs.getString(1)).thenReturn("Infinity");

        assertNull(JdbcFieldTypeUtils.getBigDecimal(rs, 1, true));
    }

    @Test
    public void testGetBigDecimalWithNumericNegativeInfinity() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getBigDecimal(1))
                .thenThrow(
                        new PSQLException(
                                "Bad value for type BigDecimal : -Infinity",
                                PSQLState.NUMERIC_VALUE_OUT_OF_RANGE));
        when(rs.getString(1)).thenReturn("-Infinity");

        assertNull(JdbcFieldTypeUtils.getBigDecimal(rs, 1, true));
    }

    @Test
    public void testGetBigDecimalWithNumericNaNInBinaryMode() throws SQLException {
        // In binary transfer mode the pgjdbc driver returns a Double for numeric special
        // values, so getBigDecimal fails with a ClassCastException instead of a SQLException
        ResultSet rs = mock(ResultSet.class);
        when(rs.getBigDecimal(1))
                .thenThrow(
                        new ClassCastException(
                                "java.lang.Double cannot be cast to java.math.BigDecimal"));
        when(rs.getString(1)).thenReturn("NaN");

        assertNull(JdbcFieldTypeUtils.getBigDecimal(rs, 1, true));
    }

    @Test
    public void testGetBigDecimalKeepsErrorWithoutNarrowing() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        SQLException expected =
                new PSQLException(
                        "Bad value for type BigDecimal : NaN",
                        PSQLState.NUMERIC_VALUE_OUT_OF_RANGE);
        when(rs.getBigDecimal(1)).thenThrow(expected);
        when(rs.getString(1)).thenReturn("NaN");

        assertSame(
                expected,
                assertThrows(SQLException.class, () -> JdbcFieldTypeUtils.getBigDecimal(rs, 1)));
    }

    @Test
    public void testGetBigDecimalRethrowsUnrelatedError() throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        SQLException expected = new SQLException("connection reset by peer");
        when(rs.getBigDecimal(1)).thenThrow(expected);
        when(rs.getString(1)).thenReturn("123.45");

        assertEquals(
                expected,
                assertThrows(
                        SQLException.class, () -> JdbcFieldTypeUtils.getBigDecimal(rs, 1, true)));
    }
}
