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

import javax.annotation.Nullable;

import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.Calendar;
import java.util.TimeZone;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class JdbcFieldTypeUtils {

    // IBM JDBC type returned for Db2 for z/OS TIMESTAMP WITH TIME ZONE columns.
    private static final String DB2_TIMESTAMP_CLASS_NAME = "com.ibm.db2.jcc.DBTimestamp";

    // Cache the driver method per class without pinning a connector's class loader.
    private static final ClassValue<Method> DB2_RENDER_TIMESTAMP =
            new ClassValue<Method>() {
                @Override
                protected Method computeValue(Class<?> type) {
                    try {
                        return type.getMethod("toDBString", boolean.class);
                    } catch (NoSuchMethodException e) {
                        throw new IllegalStateException("Db2 driver has no toDBString(boolean)", e);
                    }
                }
            };

    // Db2 external timestamp form: yyyy-mm-dd-hh.mm.ss.ffffffffffff+hh:mm.
    private static final Pattern DB2_TIMESTAMP_WITH_TIME_ZONE_PATTERN =
            Pattern.compile(
                    "^(\\d{4}-\\d{2}-\\d{2})-(\\d{2})\\.(\\d{2})\\.(\\d{2})(\\.\\d+)?([+-]\\d{2}:\\d{2})$");

    private JdbcFieldTypeUtils() {}

    public static Boolean getBoolean(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getBoolean);
    }

    public static Byte getByte(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getByte);
    }

    public static Short getShort(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getShort);
    }

    public static Integer getInt(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getInt);
    }

    public static Long getLong(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getLong);
    }

    public static Float getFloat(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getFloat);
    }

    public static Double getDouble(ResultSet resultSet, int columnIndex) throws SQLException {
        return getNullableValue(resultSet, columnIndex, ResultSet::getDouble);
    }

    public static String getString(ResultSet resultSet, int columnIndex) throws SQLException {
        Object obj = resultSet.getObject(columnIndex);
        if (obj == null) {
            return null;
        }

        // Add special handling for the BLOB data type.
        if (obj instanceof java.sql.Blob) {
            java.sql.Blob blob = (java.sql.Blob) obj;
            try {
                byte[] bytes = blob.getBytes(1, (int) blob.length());
                return new String(bytes, java.nio.charset.StandardCharsets.UTF_8);
            } finally {
                blob.free();
            }
        }
        return resultSet.getString(columnIndex);
    }

    public static BigDecimal getBigDecimal(ResultSet resultSet, int columnIndex)
            throws SQLException {
        return getBigDecimal(resultSet, columnIndex, false);
    }

    /**
     * Reads a DECIMAL/NUMERIC column value as {@link BigDecimal}.
     *
     * <p>PostgreSQL and its derivatives (e.g. Kingbase) allow the special numeric values {@code
     * NaN}, {@code Infinity} and {@code -Infinity} (supported since PostgreSQL 14), which have no
     * {@code BigDecimal} representation. The driver fails in that case with {@code PSQLException:
     * Bad value for type BigDecimal : NaN} (text protocol) or with a {@code ClassCastException}
     * (binary protocol, where the driver returns a {@code Double}). When {@code
     * numericSpecialValueAsNull} is enabled, these special values are read as {@code null}, so that
     * a single special value does not abort the whole job. Otherwise the original error is thrown.
     */
    public static BigDecimal getBigDecimal(
            ResultSet resultSet, int columnIndex, boolean numericSpecialValueAsNull)
            throws SQLException {
        try {
            return resultSet.getBigDecimal(columnIndex);
        } catch (SQLException | ClassCastException e) {
            if (numericSpecialValueAsNull && isNumericSpecialValue(resultSet, columnIndex)) {
                return null;
            }
            throw e;
        }
    }

    /**
     * Checks whether the value at the given column is a numeric special value that cannot be
     * represented as {@link BigDecimal}.
     *
     * <p>PostgreSQL allows the special numeric values {@code NaN}, {@code Infinity} and {@code
     * -Infinity} (supported since PostgreSQL 14). This method reads the raw value as a string and
     * reports whether it is one of those special values; it never throws.
     */
    public static boolean isNumericSpecialValue(ResultSet resultSet, int columnIndex) {
        try {
            return isNumericSpecialValueString(resultSet.getString(columnIndex));
        } catch (SQLException | RuntimeException e) {
            // The raw value cannot be read, so it cannot be identified as a special value
            return false;
        }
    }

    private static boolean isNumericSpecialValueString(@Nullable String value) {
        if (value == null) {
            return false;
        }
        String trimmed = value.trim();
        return "NaN".equalsIgnoreCase(trimmed)
                || "Infinity".equalsIgnoreCase(trimmed)
                || "-Infinity".equalsIgnoreCase(trimmed);
    }

    public static Date getDate(ResultSet resultSet, int columnIndex) throws SQLException {
        return resultSet.getDate(columnIndex);
    }

    public static Time getTime(ResultSet resultSet, int columnIndex) throws SQLException {
        return resultSet.getTime(columnIndex);
    }

    /**
     * Reads a JDBC TIME as LocalTime, falling back from JDBC 4.2 to plain and offset time text.
     *
     * <p>MySQL TIME values outside the 24-hour clock range are not representable as LocalTime; a
     * fallback parse failure is reported as SQLException instead of silently changing the value.
     */
    public static LocalTime getLocalTime(ResultSet resultSet, int columnIndex) throws SQLException {
        try {
            return resultSet.getObject(columnIndex, LocalTime.class);
        } catch (SQLException | AbstractMethodError e) {
            String value = resultSet.getString(columnIndex);
            if (value == null) {
                return null;
            }
            try {
                return LocalTime.parse(value.trim());
            } catch (DateTimeException ignored) {
                try {
                    return OffsetTime.parse(value.trim().replaceFirst("([+-]\\d{2})$", "$1:00"))
                            .toLocalTime();
                } catch (DateTimeException parseException) {
                    SQLException exception =
                            new SQLException(
                                    "Unable to parse JDBC TIME value at column "
                                            + columnIndex
                                            + ": "
                                            + value,
                                    e);
                    exception.addSuppressed(parseException);
                    throw exception;
                }
            }
        }
    }

    public static Timestamp getTimestamp(ResultSet resultSet, int columnIndex) throws SQLException {
        return resultSet.getTimestamp(columnIndex);
    }

    /**
     * Reads a NTZ (No Time Zone) timestamp column as {@link LocalDateTime}, free from JVM default
     * timezone influence.
     *
     * <p>Strategy:
     *
     * <ol>
     *   <li>Try {@code getObject(index, LocalDateTime.class)} first — supported by modern JDBC
     *       drivers (PostgreSQL ≥ 42.2, MySQL Connector/J ≥ 8.0, MariaDB Connector/J ≥ 3.x). This
     *       returns the wall-clock value exactly as stored, with no timezone conversion.
     *   <li>Try {@code getTimestamp(index, utcCalendar)}: passing a UTC {@link Calendar} forces the
     *       driver to treat the raw bytes as UTC epoch millis, then {@link
     *       Timestamp#toLocalDateTime()} reconstructs the wall-clock via UTC — again
     *       timezone-neutral. A new {@link Calendar} is created per call to avoid thread-safety
     *       issues with a shared mutable instance. Not supported by all drivers (e.g. Hive JDBC).
     *   <li>Last resort: plain {@code getTimestamp(index)} — may be affected by JVM timezone for
     *       drivers that apply session/JVM timezone conversion internally (e.g. Hive JDBC).
     * </ol>
     *
     * @param resultSet the JDBC result set
     * @param columnIndex 1-based column index
     * @return the wall-clock {@link LocalDateTime} exactly as stored in the DB, or {@code null}
     */
    public static LocalDateTime getLocalDateTime(ResultSet resultSet, int columnIndex)
            throws SQLException {
        // Prefer the modern JDBC 4.2 API — returns wall-clock value directly, no TZ involved
        try {
            return resultSet.getObject(columnIndex, LocalDateTime.class);
        } catch (SQLException | UnsupportedOperationException | AbstractMethodError ignored) {
            // JDBC 3 drivers such as jTDS cannot implement the JDBC 4.2 typed getter.
        }
        // Try UTC Calendar to avoid JVM-default-timezone influence.
        // A new Calendar is created per call to avoid thread-safety issues with a shared instance.
        try {
            Timestamp ts =
                    resultSet.getTimestamp(
                            columnIndex, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            return ts == null ? null : ts.toLocalDateTime();
        } catch (SQLException | UnsupportedOperationException ignored) {
            // Driver does not support getTimestamp(index, Calendar) — fall back (e.g. Hive JDBC)
        }
        // Last resort: plain getTimestamp() — may be affected by JVM timezone for some drivers
        Timestamp ts = resultSet.getTimestamp(columnIndex);
        return ts == null ? null : ts.toLocalDateTime();
    }

    public static byte[] getBytes(ResultSet resultSet, int columnIndex) throws SQLException {
        return resultSet.getBytes(columnIndex);
    }

    public static OffsetDateTime getOffsetDateTime(ResultSet resultSet, int columnIndex)
            throws SQLException {
        final Object obj = resultSet.getObject(columnIndex);
        if (obj == null) {
            return null;
        }

        // Handle OffsetDateTime directly
        if (obj instanceof OffsetDateTime) {
            return (OffsetDateTime) obj;
        }

        // Handle ZonedDateTime
        if (obj instanceof ZonedDateTime) {
            return ((ZonedDateTime) obj).toOffsetDateTime();
        }

        // Handle Instant
        if (obj instanceof Instant) {
            return ((Instant) obj).atOffset(ZoneOffset.UTC);
        }

        // DBTimestamp extends Timestamp, so handle it before the generic Timestamp branch.
        // ResultSet.getString() removes its offset, while toDBString(true) preserves it.
        if (DB2_TIMESTAMP_CLASS_NAME.equals(obj.getClass().getName())) {
            try {
                Method toDBString = DB2_RENDER_TIMESTAMP.get(obj.getClass());
                String db2Value = (String) toDBString.invoke(obj, true);
                if (db2Value != null) {
                    OffsetDateTime parsed = parseOffsetDateTimeFromString(db2Value);
                    if (parsed != null) {
                        return parsed;
                    }
                }
            } catch (DateTimeParseException e) {
                // Parsing exceptions contain the raw column value; do not propagate that value.
            } catch (ReflectiveOperationException
                    | IllegalStateException
                    | SecurityException
                    | ClassCastException e) {
                throw new SQLException(
                        "Cannot read " + DB2_TIMESTAMP_CLASS_NAME + " at column " + columnIndex, e);
            }
            throw new SQLException(
                    "Invalid " + DB2_TIMESTAMP_CLASS_NAME + " value at column " + columnIndex);
        }

        // Handle java.sql.Timestamp
        // Avoid using Timestamp.toInstant() directly because the Timestamp was constructed
        // with JVM-default-timezone semantics, which would shift the value by the JVM offset.
        // Instead, try to re-read the column as a string and parse it with timezone info preserved.
        if (obj instanceof Timestamp) {
            String strVal = resultSet.getString(columnIndex);
            if (strVal == null) {
                return null;
            }
            try {
                return parseOffsetDateTimeFromString(strVal);
            } catch (Exception e) {
                // Last resort: use the instant-based conversion (may shift by JVM offset)
                return ((Timestamp) obj).toInstant().atOffset(ZoneOffset.UTC);
            }
        }

        // Handle java.util.Date
        if (obj instanceof java.util.Date) {
            return ((java.util.Date) obj).toInstant().atOffset(ZoneOffset.UTC);
        }

        // Handle Long (epoch milliseconds)
        if (obj instanceof Long) {
            return Instant.ofEpochMilli((Long) obj).atOffset(ZoneOffset.UTC);
        }

        // Handle Oracle-specific TIMESTAMPLTZ / TIMESTAMPTZ types.
        // oracle.sql.TIMESTAMPLTZ and oracle.sql.TIMESTAMPTZ do not implement standard interfaces
        // and their toString() returns the Java object reference (e.g.
        // "oracle.sql.TIMESTAMPLTZ@xxx").
        // Fall back to ResultSet.getTimestamp() which the Oracle JDBC driver converts correctly.
        String objClassName = obj.getClass().getName();
        if (objClassName.equals("oracle.sql.TIMESTAMPLTZ")
                || objClassName.equals("oracle.sql.TIMESTAMPTZ")) {
            Timestamp oracleTs =
                    resultSet.getTimestamp(
                            columnIndex, Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            if (oracleTs == null) {
                return null;
            }
            return oracleTs.toInstant().atOffset(ZoneOffset.UTC);
        }

        // Try to parse as string
        String str = obj.toString();
        try {
            return parseOffsetDateTimeFromString(str);
        } catch (Exception e) {
            throw new SQLException(
                    "Failed to parse OffsetDateTime value: "
                            + str
                            + " (class: "
                            + obj.getClass().getName()
                            + ")",
                    e);
        }
    }

    public static OffsetDateTime parseOffsetDateTimeFromString(String str)
            throws DateTimeParseException {
        String trimmed = str.trim();
        // Treat empty string as "no value"
        if (trimmed.isEmpty()) {
            return null;
        }
        // Db2 can carry 12 fractional digits, while java.time supports nanoseconds. Truncate the
        // excess digits without rounding so that the represented instant is never advanced.
        trimmed = normalizeDb2OffsetDateTimeString(trimmed);
        // Try parsing as standard ISO-8601 OffsetDateTime
        OffsetDateTime directParsed = tryParseOffsetDateTime(trimmed);
        if (directParsed != null) {
            return directParsed;
        }
        // Normalize common relaxed forms and try again
        String normalized = normalizeOffsetDateTimeString(trimmed);
        OffsetDateTime normalizedParsed = tryParseOffsetDateTime(normalized);
        if (normalizedParsed != null) {
            return normalizedParsed;
        }
        // Finally, try parsing as ZonedDateTime and convert to OffsetDateTime
        OffsetDateTime zonedParsed = tryParseZonedDateTime(trimmed);
        if (zonedParsed != null) {
            return zonedParsed;
        }

        throw new DateTimeParseException(
                "Unable to parse OffsetDateTime from string: " + str, trimmed, 0);
    }

    private static OffsetDateTime tryParseOffsetDateTime(String value) {
        try {
            return OffsetDateTime.parse(value);
        } catch (DateTimeParseException ignore) {
            return null;
        }
    }

    private static OffsetDateTime tryParseZonedDateTime(String value) {
        try {
            return ZonedDateTime.parse(value).toOffsetDateTime();
        } catch (DateTimeParseException ignore) {
            return null;
        }
    }

    private static String normalizeOffsetDateTimeString(String value) {
        String normalized = value;
        if (normalized.endsWith(" UTC")) {
            normalized = normalized.substring(0, normalized.length() - 4) + "Z";
        }
        // Only replace the first space (between date and time) with 'T'.
        // Then remove any space before the timezone offset (+/-).
        // e.g. "2026-04-15 04:53:44.407 +08:00" → "2026-04-15T04:53:44.407+08:00"
        normalized = normalized.replaceFirst(" ", "T");
        normalized = normalized.replace(" +", "+").replace(" -", "-");
        if (normalized.matches(".*[+-]\\d{2}$")) {
            normalized = normalized + ":00";
        } else if (normalized.matches(".*[+-]\\d{4}$")) {
            normalized =
                    normalized.substring(0, normalized.length() - 2)
                            + ":"
                            + normalized.substring(normalized.length() - 2);
        }
        return normalized;
    }

    /**
     * Converts Db2's date-time separators and truncates fractional digits beyond nanoseconds. Other
     * representations pass through unchanged for the existing parsers to handle.
     */
    private static String normalizeDb2OffsetDateTimeString(String value) {
        Matcher matcher = DB2_TIMESTAMP_WITH_TIME_ZONE_PATTERN.matcher(value);
        if (!matcher.matches()) {
            return value;
        }
        String fraction = matcher.group(5) == null ? "" : matcher.group(5);
        if (fraction.length() > 10) {
            fraction = fraction.substring(0, 10);
        }
        return matcher.group(1)
                + "T"
                + matcher.group(2)
                + ":"
                + matcher.group(3)
                + ":"
                + matcher.group(4)
                + fraction
                + matcher.group(6);
    }

    private static <T> T getNullableValue(
            ResultSet resultSet,
            int columnIndex,
            ThrowingFunction<ResultSet, T, SQLException> getter)
            throws SQLException {
        final Object obj = resultSet.getObject(columnIndex);
        if (obj == null) {
            return null;
        }
        return getter.apply(resultSet, columnIndex);
    }

    @FunctionalInterface
    private interface ThrowingFunction<T, R, E extends Exception> {
        R apply(T t, int columnIndex) throws E;
    }
}
