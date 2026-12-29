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

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.math.NumberUtils;

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter.AbstractJdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcFieldTypeUtils;

import org.postgresql.util.PGobject;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_CIDR;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_GEOGRAPHY;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_GEOMETRY;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_INET;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_INTERVAL;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_MAC_ADDR;
import static org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresTypeConverter.PG_MAC_ADDR8;

@Slf4j
public class PostgresJdbcRowConverter extends AbstractJdbcRowConverter {

    private static final Set<String> BUILTIN_TYPE_NAMES =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    "text",
                                    "varchar",
                                    "bpchar",
                                    "char",
                                    "name",
                                    "json",
                                    "jsonb",
                                    "uuid",
                                    "xml",
                                    "citext",
                                    "bool",
                                    "boolean",
                                    "int2",
                                    "int4",
                                    "int8",
                                    "integer",
                                    "bigint",
                                    "smallint",
                                    "float4",
                                    "float8",
                                    "numeric",
                                    "decimal",
                                    "bytea",
                                    "date",
                                    "time",
                                    "timetz",
                                    "timestamp",
                                    "timestamptz",
                                    "interval",
                                    "money")));

    /** A binary PostgreSQL {@code numeric} special value consists of the four header words. */
    private static final int BINARY_NUMERIC_HEADER_LENGTH = 8;

    /** Sign words of the binary {@code numeric} infinities, see PostgreSQL {@code numeric.c}. */
    private static final int BINARY_NUMERIC_POSITIVE_INFINITY = 0xD000;

    private static final int BINARY_NUMERIC_NEGATIVE_INFINITY = 0xF000;

    /**
     * Looks up a user type by the decoded catalog {@code typname}. Parameter 2 is the schema, or
     * null when the name is unqualified and {@code current_schemas} should be searched.
     */
    private static final String LOOKUP_USER_TYPE_SQL =
            "SELECT t.oid FROM pg_catalog.pg_type t"
                    + " JOIN pg_catalog.pg_namespace n ON t.typnamespace = n.oid"
                    + " WHERE t.typname = ?"
                    + " AND (n.nspname = ? OR (? AND n.nspname = ANY (current_schemas(true))))"
                    + " ORDER BY t.oid DESC LIMIT 1";

    private final boolean numericSpecialValueAsNull;

    /**
     * Columns for which a numeric special value has already been logged. The warning is logged once
     * per column, so that a large table with many special values cannot flood the log.
     */
    private final Set<Integer> loggedNumericSpecialValueColumns = ConcurrentHashMap.newKeySet();

    /**
     * Catalog identities already confirmed on this converter. The key is the decoded schema and
     * type name, so a later row with the same escaped-quote type skips the lookup.
     */
    private final ConcurrentHashMap<String, Boolean> resolvedCatalogUserTypes =
            new ConcurrentHashMap<>();

    public PostgresJdbcRowConverter() {
        this(false);
    }

    public PostgresJdbcRowConverter(boolean numericSpecialValueAsNull) {
        this.numericSpecialValueAsNull = numericSpecialValueAsNull;
    }

    @Override
    public String converterName() {
        return DatabaseIdentifier.POSTGRESQL;
    }

    @Override
    protected void writeTime(PreparedStatement statement, int index, LocalTime time)
            throws SQLException {
        statement.setObject(index, time);
    }

    @Override
    protected void setValueToStatementByDataType(
            Object value,
            PreparedStatement statement,
            SeaTunnelDataType<?> seaTunnelDataType,
            int statementIndex,
            @Nullable String sourceType)
            throws SQLException {
        if (seaTunnelDataType.getSqlType().equals(SqlType.TIMESTAMP_TZ)) {
            if (value == null) {
                statement.setNull(statementIndex, java.sql.Types.TIMESTAMP_WITH_TIMEZONE);
            } else {
                PGobject timestampTzObject = new PGobject();
                timestampTzObject.setType("timestamptz");
                timestampTzObject.setValue(((OffsetDateTime) value).toString());
                statement.setObject(statementIndex, timestampTzObject);
            }
            return;
        }
        super.setValueToStatementByDataType(
                value, statement, seaTunnelDataType, statementIndex, sourceType);
    }

    @Override
    public SeaTunnelRow toInternal(ResultSet rs, TableSchema tableSchema) throws SQLException {
        SeaTunnelRowType typeInfo = tableSchema.toPhysicalRowDataType();
        Object[] fields = new Object[typeInfo.getTotalFields()];
        for (int fieldIndex = 0; fieldIndex < typeInfo.getTotalFields(); fieldIndex++) {
            SeaTunnelDataType<?> seaTunnelDataType = typeInfo.getFieldType(fieldIndex);
            int resultSetIndex = fieldIndex + 1;
            switch (seaTunnelDataType.getSqlType()) {
                case STRING:
                    String metaDataColumnType =
                            getStringColumnType(rs, tableSchema, typeInfo, fieldIndex);
                    if (PG_GEOMETRY.equalsIgnoreCase(metaDataColumnType)
                            || PG_GEOGRAPHY.equalsIgnoreCase(metaDataColumnType)) {
                        Object geoObj = rs.getObject(resultSetIndex);
                        fields[fieldIndex] = geoObj == null ? null : geoObj.toString();
                    } else {
                        fields[fieldIndex] = JdbcFieldTypeUtils.getString(rs, resultSetIndex);
                    }
                    break;
                case BOOLEAN:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getBoolean(rs, resultSetIndex);
                    break;
                case TINYINT:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getByte(rs, resultSetIndex);
                    break;
                case SMALLINT:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getShort(rs, resultSetIndex);
                    break;
                case INT:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getInt(rs, resultSetIndex);
                    break;
                case BIGINT:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getLong(rs, resultSetIndex);
                    break;
                case FLOAT:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getFloat(rs, resultSetIndex);
                    break;
                case DOUBLE:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getDouble(rs, resultSetIndex);
                    break;
                case DECIMAL:
                    fields[fieldIndex] = getDecimalValue(rs, resultSetIndex);
                    break;
                case DATE:
                    Date sqlDate = JdbcFieldTypeUtils.getDate(rs, resultSetIndex);
                    fields[fieldIndex] =
                            Optional.ofNullable(sqlDate).map(e -> e.toLocalDate()).orElse(null);
                    break;
                case TIME:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getLocalTime(rs, resultSetIndex);
                    break;
                case TIMESTAMP:
                    // Use getLocalDateTime() which avoids JVM-default-timezone influence.
                    // See JdbcFieldTypeUtils.getLocalDateTime() for full strategy details.
                    fields[fieldIndex] = JdbcFieldTypeUtils.getLocalDateTime(rs, resultSetIndex);
                    break;
                case TIMESTAMP_TZ:
                    // Enhanced PostgreSQL TIMESTAMP_TZ handling
                    fields[fieldIndex] = getPostgresOffsetDateTime(rs, resultSetIndex);
                    break;
                case BYTES:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getBytes(rs, resultSetIndex);
                    break;
                case NULL:
                    fields[fieldIndex] = null;
                    break;
                case ARRAY:
                    Array jdbcArray = rs.getArray(resultSetIndex);
                    if (jdbcArray == null) {
                        fields[fieldIndex] = null;
                        break;
                    }

                    Object arrayObject = jdbcArray.getArray();
                    if (((ArrayType) seaTunnelDataType)
                            .getTypeClass()
                            .equals(arrayObject.getClass())) {
                        fields[fieldIndex] = arrayObject;
                    } else {
                        throw new JdbcConnectorException(
                                CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                                "Unexpected value: " + seaTunnelDataType.getTypeClass());
                    }
                    break;
                case MAP:
                case ROW:
                default:
                    throw new JdbcConnectorException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                            "Unexpected value: " + seaTunnelDataType);
            }
        }
        return new SeaTunnelRow(fields);
    }

    /**
     * Reads a DECIMAL/NUMERIC column value as {@link BigDecimal}.
     *
     * <p>PostgreSQL allows the special numeric values {@code NaN}, {@code Infinity} and {@code
     * -Infinity} (supported since PostgreSQL 14), which have no {@code BigDecimal} representation.
     * The pgjdbc driver fails to convert them with {@code PSQLException: Bad value for type
     * BigDecimal : NaN} (text protocol), or in the binary protocol with a {@code
     * ClassCastException} for {@code NaN} (the driver returns a {@code Double}) and an {@code
     * IllegalArgumentException} for the infinities. When {@code numeric_special_value_as_null} is
     * enabled, such values are read as {@code null} and a warning is logged for the first
     * occurrence per column, so that a single special value does not abort the whole job. Otherwise
     * the original error is rethrown, which keeps the default behavior unchanged.
     */
    private BigDecimal getDecimalValue(ResultSet rs, int columnIndex) throws SQLException {
        BigDecimal value;
        try {
            value = JdbcFieldTypeUtils.getBigDecimal(rs, columnIndex, numericSpecialValueAsNull);
        } catch (IllegalArgumentException e) {
            // Binary protocol only: pgjdbc cannot decode the sign word of Infinity and -Infinity
            if (numericSpecialValueAsNull && isBinaryNumericInfinity(rs, columnIndex)) {
                logNumericSpecialValue(rs, columnIndex);
                return null;
            }
            throw e;
        }
        if (value == null
                && numericSpecialValueAsNull
                && JdbcFieldTypeUtils.isNumericSpecialValue(rs, columnIndex)) {
            logNumericSpecialValue(rs, columnIndex);
        }
        return value;
    }

    private void logNumericSpecialValue(ResultSet rs, int columnIndex) {
        if (shouldLogNumericSpecialValue(columnIndex)) {
            log.warn(
                    "The numeric special value at column '{}' cannot be represented as BigDecimal, reading it as null. Further special values in this column will not be logged",
                    getColumnLabel(rs, columnIndex));
        }
    }

    /**
     * Checks whether the raw bytes of the column are a binary PostgreSQL {@code numeric} {@code
     * Infinity} or {@code -Infinity}. The binary format starts with four 16-bit words: digit count,
     * weight, sign and display scale (see {@code numeric.c}); an infinity has no digits and the
     * sign word {@code 0xD000} or {@code 0xF000}. The text value cannot be used here, because in
     * the binary protocol {@code getString} decodes the same bytes and fails the same way.
     */
    static boolean isBinaryNumericInfinity(ResultSet rs, int columnIndex) {
        byte[] bytes;
        try {
            bytes = rs.getBytes(columnIndex);
        } catch (SQLException e) {
            // The raw value cannot be read, so it cannot be identified as an infinity
            return false;
        }
        if (bytes == null || bytes.length != BINARY_NUMERIC_HEADER_LENGTH) {
            return false;
        }
        int digitCount = ((bytes[0] & 0xFF) << 8) | (bytes[1] & 0xFF);
        int sign = ((bytes[4] & 0xFF) << 8) | (bytes[5] & 0xFF);
        return digitCount == 0
                && (sign == BINARY_NUMERIC_POSITIVE_INFINITY
                        || sign == BINARY_NUMERIC_NEGATIVE_INFINITY);
    }

    /**
     * Decides whether the numeric special value at the given column should be logged: the first
     * occurrence per column is logged, the following ones are skipped silently, so that the log
     * cannot be flooded when many rows contain special values.
     */
    boolean shouldLogNumericSpecialValue(int columnIndex) {
        return loggedNumericSpecialValueColumns.add(columnIndex);
    }

    private static String getColumnLabel(ResultSet rs, int columnIndex) {
        try {
            return rs.getMetaData().getColumnLabel(columnIndex);
        } catch (SQLException | RuntimeException e) {
            // The column label is only used to make the warning actionable, the index is enough
            return String.valueOf(columnIndex);
        }
    }

    /** Resolves native string types that need PostgreSQL-specific value conversion. */
    protected String getStringColumnType(
            ResultSet rs, TableSchema tableSchema, SeaTunnelRowType typeInfo, int fieldIndex)
            throws SQLException {
        return rs.getMetaData().getColumnTypeName(fieldIndex + 1);
    }

    @Override
    public PreparedStatement toExternal(
            TableSchema tableSchema,
            @Nullable TableSchema databaseTableSchema,
            SeaTunnelRow row,
            PreparedStatement statement)
            throws SQLException {
        SeaTunnelRowType rowType = tableSchema.toPhysicalRowDataType();
        String[] sourceTypes =
                tableSchema.getColumns().stream()
                        .filter(Column::isPhysical)
                        .map(Column::getSourceType)
                        .toArray(String[]::new);
        for (int fieldIndex = 0; fieldIndex < rowType.getTotalFields(); fieldIndex++) {
            try {
                SeaTunnelDataType<?> seaTunnelDataType = rowType.getFieldType(fieldIndex);
                int statementIndex = fieldIndex + 1;
                Object fieldValue = row.getField(fieldIndex);
                if (fieldValue == null) {
                    statement.setObject(statementIndex, null);
                    continue;
                }

                switch (seaTunnelDataType.getSqlType()) {
                    case STRING:
                        String sourceType =
                                resolveSourceType(
                                        rowType, fieldIndex, databaseTableSchema, sourceTypes);
                        if (sourceType != null
                                && (PG_GEOMETRY.equalsIgnoreCase(sourceType)
                                        || PG_GEOGRAPHY.equalsIgnoreCase(sourceType))) {
                            // handle PostGIS geometry/geography when represented as string
                            PGobject geometryObject = new PGobject();
                            geometryObject.setType(sourceType.toLowerCase(Locale.ROOT));
                            geometryObject.setValue((String) row.getField(fieldIndex));
                            statement.setObject(statementIndex, geometryObject);
                        } else if (PG_INET.equalsIgnoreCase(sourceType)
                                || PG_CIDR.equalsIgnoreCase(sourceType)
                                || PG_MAC_ADDR.equalsIgnoreCase(sourceType)
                                || PG_MAC_ADDR8.equalsIgnoreCase(sourceType)) {
                            // handle network address types of postgres
                            PGobject networkTypeObject = new PGobject();
                            networkTypeObject.setType(sourceType);
                            networkTypeObject.setValue(String.valueOf(row.getField(fieldIndex)));
                            statement.setObject(statementIndex, networkTypeObject);
                        } else if (PG_INTERVAL.equalsIgnoreCase(sourceType)) {
                            PGobject intervalObject = new PGobject();
                            intervalObject.setType(PG_INTERVAL);
                            String intervalVal = String.valueOf(row.getField(fieldIndex));
                            if (NumberUtils.isCreatable(intervalVal)) {
                                // postgres interval types are converted to microseconds (long) in
                                // Debezium, so if it is a number,
                                // it is formatted as a postgres interval value.
                                intervalVal = microsecondsToIntervalFormatVal(intervalVal);
                            }
                            intervalObject.setValue(intervalVal);
                            statement.setObject(statementIndex, intervalObject);
                        } else {
                            String enumType = postgresUserTypeName(sourceType);
                            if (enumType != null) {
                                bindPostgresUserType(
                                        statement,
                                        statementIndex,
                                        enumType,
                                        (String) row.getField(fieldIndex));
                            } else {
                                statement.setString(
                                        statementIndex, (String) row.getField(fieldIndex));
                            }
                        }
                        break;
                    case BOOLEAN:
                        statement.setBoolean(statementIndex, (Boolean) row.getField(fieldIndex));
                        break;
                    case TINYINT:
                        statement.setByte(statementIndex, (Byte) row.getField(fieldIndex));
                        break;
                    case SMALLINT:
                        statement.setShort(statementIndex, (Short) row.getField(fieldIndex));
                        break;
                    case INT:
                        statement.setInt(statementIndex, (Integer) row.getField(fieldIndex));
                        break;
                    case BIGINT:
                        statement.setLong(statementIndex, (Long) row.getField(fieldIndex));
                        break;
                    case FLOAT:
                        statement.setFloat(statementIndex, (Float) row.getField(fieldIndex));
                        break;
                    case DOUBLE:
                        statement.setDouble(statementIndex, (Double) row.getField(fieldIndex));
                        break;
                    case DECIMAL:
                        statement.setBigDecimal(
                                statementIndex, (BigDecimal) row.getField(fieldIndex));
                        break;
                    case DATE:
                        LocalDate localDate = (LocalDate) row.getField(fieldIndex);
                        statement.setDate(statementIndex, java.sql.Date.valueOf(localDate));
                        break;
                    case TIME:
                        writeTime(statement, statementIndex, (LocalTime) row.getField(fieldIndex));
                        break;
                    case TIMESTAMP:
                        LocalDateTime localDateTime = (LocalDateTime) row.getField(fieldIndex);
                        statement.setTimestamp(
                                statementIndex, java.sql.Timestamp.valueOf(localDateTime));
                        break;
                    case TIMESTAMP_TZ:
                        setValueToStatementByDataType(
                                row.getField(fieldIndex),
                                statement,
                                seaTunnelDataType,
                                statementIndex,
                                resolveSourceType(
                                        rowType, fieldIndex, databaseTableSchema, sourceTypes));
                        break;
                    case BYTES:
                        statement.setBytes(statementIndex, (byte[]) row.getField(fieldIndex));
                        break;
                    case NULL:
                        statement.setNull(statementIndex, java.sql.Types.NULL);
                        break;
                    case ARRAY:
                        SeaTunnelDataType elementType =
                                ((ArrayType) seaTunnelDataType).getElementType();
                        Object[] array = (Object[]) row.getField(fieldIndex);
                        if (array == null) {
                            statement.setNull(statementIndex, java.sql.Types.ARRAY);
                            break;
                        }
                        String arraySourceType =
                                resolveSourceType(
                                        rowType, fieldIndex, databaseTableSchema, sourceTypes);
                        String enumElementType = postgresEnumArrayElementType(arraySourceType);
                        if (enumElementType != null
                                && SqlType.STRING.equals(elementType.getSqlType())) {
                            bindPostgresUserTypeArray(
                                    statement, statementIndex, enumElementType, array);
                            break;
                        }
                        if (SqlType.TINYINT.equals(elementType.getSqlType())) {
                            Short[] shortArray = new Short[array.length];
                            for (int i = 0; i < array.length; i++) {
                                shortArray[i] = Short.valueOf(array[i].toString());
                            }
                            statement.setObject(statementIndex, shortArray);
                        } else {
                            statement.setObject(statementIndex, array);
                        }
                        break;
                    case MAP:
                    case ROW:
                    default:
                        throw new JdbcConnectorException(
                                CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                                "Unexpected value: " + seaTunnelDataType);
                }
            } catch (Exception e) {
                throw new JdbcConnectorException(
                        JdbcConnectorErrorCode.DATA_TYPE_CAST_FAILED,
                        "error field:" + rowType.getFieldNames()[fieldIndex],
                        e);
            }
        }
        return statement;
    }

    @Nullable private String resolveSourceType(
            SeaTunnelRowType rowType,
            int fieldIndex,
            @Nullable TableSchema databaseTableSchema,
            String[] sourceTypes) {
        if (databaseTableSchema != null) {
            String fieldName = rowType.getFieldName(fieldIndex);
            if (databaseTableSchema.contains(fieldName)) {
                return databaseTableSchema.getColumn(fieldName).getSourceType();
            }
        }
        if (fieldIndex < sourceTypes.length) {
            return sourceTypes[fieldIndex];
        }
        return null;
    }

    public String microsecondsToIntervalFormatVal(String intervalVal) {
        Duration duration = Duration.ofNanos(Long.parseLong(intervalVal) * 1000);
        int days = (int) duration.toDays();
        duration = duration.minusDays(days);
        int hours = (int) duration.toHours();
        duration = duration.minusHours(hours);
        int minutes = (int) duration.toMinutes();
        duration = duration.minusMinutes(minutes);
        int seconds = (int) duration.getSeconds();
        StringBuilder sb = new StringBuilder();
        if (days > 0) sb.append(days).append(" days ");
        if (hours > 0) sb.append(hours).append(" hours ");
        if (minutes > 0) sb.append(minutes).append(" minutes ");
        if (seconds > 0) sb.append(seconds).append(" seconds");
        return sb.toString().trim();
    }

    private OffsetDateTime getPostgresOffsetDateTime(ResultSet rs, int columnIndex)
            throws SQLException {
        // Read the value once to avoid drivers returning null on subsequent reads
        final Object obj = rs.getObject(columnIndex);

        if (obj == null) {
            return null;
        }

        // Direct types
        if (obj instanceof OffsetDateTime) {
            return (OffsetDateTime) obj;
        }
        if (obj instanceof java.time.ZonedDateTime) {
            return ((java.time.ZonedDateTime) obj).toOffsetDateTime();
        }
        if (obj instanceof java.util.Date) {
            return ((java.util.Date) obj).toInstant().atOffset(ZoneOffset.UTC);
        }

        // Handle java.sql.Timestamp: avoid using toInstant() directly because the Timestamp
        // was constructed with JVM-default-timezone semantics, which would shift the value.
        // Instead, re-read as string and parse the timezone info explicitly.
        if (obj instanceof Timestamp) {
            String strVal = rs.getString(columnIndex);
            if (strVal == null) {
                return null;
            }
            try {
                return JdbcFieldTypeUtils.parseOffsetDateTimeFromString(strVal);
            } catch (Exception e) {
                // Last resort: fall back to instant-based conversion
                return ((Timestamp) obj).toInstant().atOffset(ZoneOffset.UTC);
            }
        }

        // Remaining PostgreSQL-specific or driver types: fall back to string representation
        return parseTimestampFromObjectString(obj);
    }

    private OffsetDateTime parsePostgresTimestampTz(String str) throws SQLException {
        String normalized = normalizeIsoTimestamp(str);
        if (normalized == null) {
            return null;
        }

        try {
            return OffsetDateTime.parse(normalized);
        } catch (Exception primary) {
            log.debug("Failed to parse PostgreSQL timestamptz as ISO-8601: {}", str, primary);
            try {
                String withoutOffset =
                        normalized.replaceFirst("([+-]\\d{2}:?\\d{2}|\\s+UTC|[zZ])$", "");
                String fallback = withoutOffset.replace('T', ' ').trim();
                Timestamp ts = Timestamp.valueOf(fallback);
                return ts.toInstant().atOffset(ZoneOffset.UTC);
            } catch (Exception secondary) {
                log.debug(
                        "Failed to parse PostgreSQL timestamptz as UTC timestamp: {}",
                        str,
                        secondary);
                throw new SQLException(
                        "Failed to parse PostgreSQL timestamptz string: " + str, secondary);
            }
        }
    }

    @Nullable private OffsetDateTime parseTimestampFromObjectString(Object obj) throws SQLException {
        final String str;
        try {
            str = String.valueOf(obj);
        } catch (Throwable e) {
            log.debug(
                    "Failed to get PostgreSQL timestamp object string representation from class: {}",
                    obj.getClass().getName(),
                    e);
            return null;
        }
        return parsePostgresTimestampTz(str);
    }

    private String normalizeIsoTimestamp(String value) {
        // PostgreSQL timestamptz format examples:
        // "2023-12-25 10:30:45.123456+08:00"
        // "2023-12-25 10:30:45+08"
        // "2023-12-25 10:30:45.123456 UTC"
        String normalized = StringUtils.trimToNull(value);
        if (normalized == null) {
            return null;
        }
        // Handle UTC timezone
        if (normalized.endsWith(" UTC")) {
            normalized = normalized.substring(0, normalized.length() - 4) + "Z";
        }
        // Normalize to ISO-8601 format examples:
        // "2024-01-01T10:15:30+08:00"
        // "2024-01-01T10:15:30Z"
        normalized = normalized.replace(' ', 'T');
        if (!normalized.isEmpty()) {
            char lastChar = normalized.charAt(normalized.length() - 1);
            if (lastChar == 'z' || lastChar == 'Z') {
                normalized = normalized.substring(0, normalized.length() - 1) + "Z";
            }
        }
        // Add colon to offsets like +HH -> +HH:00
        if (normalized.matches(".*[+-]\\d{2}$")) {
            return normalized + ":00";
        }
        if (normalized.matches(".*[+-]\\d{4}$")) {
            // Add colon to offsets like +HHMM -> +HH:MM
            return normalized.substring(0, normalized.length() - 2)
                    + ":"
                    + normalized.substring(normalized.length() - 2);
        }
        return normalized;
    }

    /**
     * Binds a scalar user-defined type. Names that pgjdbc can resolve stay on {@code PGobject}.
     * pgjdbc strips only the outer quotes of a type name, so a decoded identifier that still
     * contains {@code "} is looked up in {@code pg_type} and bound as {@code Types.OTHER}. That
     * bind uses {@code Oid.UNSPECIFIED}, and PostgreSQL coerces the value from the target column.
     */
    private void bindPostgresUserType(
            PreparedStatement statement, int statementIndex, String enumType, String value)
            throws SQLException {
        if (requiresCatalogIdentity(enumType)) {
            resolveCatalogUserType(statement.getConnection(), enumType);
            statement.setObject(statementIndex, value, Types.OTHER);
            return;
        }
        PGobject enumObject = new PGobject();
        enumObject.setType(enumType);
        enumObject.setValue(value);
        statement.setObject(statementIndex, enumObject);
    }

    /**
     * Binds an enum array. {@code setArray} asks pgjdbc to resolve {@code getBaseTypeName()} again,
     * so an escaped-quote element type is sent as an unspecified array literal after the catalog
     * lookup.
     */
    private void bindPostgresUserTypeArray(
            PreparedStatement statement, int statementIndex, String enumElementType, Object[] array)
            throws SQLException {
        if (requiresCatalogIdentity(enumElementType)) {
            resolveCatalogUserType(statement.getConnection(), enumElementType);
            statement.setObject(statementIndex, postgresArrayLiteral(array), Types.OTHER);
            return;
        }
        statement.setArray(
                statementIndex, statement.getConnection().createArrayOf(enumElementType, array));
    }

    /**
     * True when the decoded schema or type name contains a quote. Mixed-case names such as {@code
     * "ChapterElementType"} stay on the driver lookup, which keeps case after stripping the outer
     * quotes.
     */
    private static boolean requiresCatalogIdentity(String userTypeName) {
        String[] parts = splitPgTypeName(userTypeName);
        if (parts == null) {
            return false;
        }
        return containsQuote(parts[0]) || containsQuote(parts[1]);
    }

    private static boolean containsQuote(@Nullable String identifier) {
        return identifier != null && identifier.indexOf('"') >= 0;
    }

    /**
     * Confirms that {@code userTypeName} exists under its decoded catalog spelling. The lookup uses
     * bound parameters, so a quote inside the identifier is part of {@code typname} rather than SQL
     * text.
     */
    private void resolveCatalogUserType(Connection connection, String userTypeName)
            throws SQLException {
        String[] parts = splitPgTypeName(userTypeName);
        if (parts == null) {
            throw new SQLException("Cannot parse PostgreSQL type name: " + userTypeName);
        }
        String cacheKey = (parts[0] == null ? "" : parts[0]) + '\0' + parts[1];
        if (resolvedCatalogUserTypes.containsKey(cacheKey)) {
            return;
        }
        try (PreparedStatement lookup = connection.prepareStatement(LOOKUP_USER_TYPE_SQL)) {
            lookup.setString(1, parts[1]);
            lookup.setString(2, parts[0]);
            lookup.setBoolean(3, parts[0] == null);
            try (ResultSet resultSet = lookup.executeQuery()) {
                if (!resultSet.next()) {
                    throw new SQLException("Unknown PostgreSQL type " + userTypeName);
                }
            }
        }
        resolvedCatalogUserTypes.put(cacheKey, Boolean.TRUE);
    }

    /**
     * PostgreSQL array literal for an unspecified bind. Each non-null element is quoted so commas,
     * braces, and spaces in an enum label stay inside that element.
     */
    private static String postgresArrayLiteral(Object[] array) {
        StringBuilder literal = new StringBuilder("{");
        for (int i = 0; i < array.length; i++) {
            if (i > 0) {
                literal.append(',');
            }
            if (array[i] == null) {
                literal.append("NULL");
            } else {
                literal.append('"');
                String value = array[i].toString();
                for (int index = 0; index < value.length(); index++) {
                    char current = value.charAt(index);
                    if (current == '\\' || current == '"') {
                        literal.append('\\');
                    }
                    literal.append(current);
                }
                literal.append('"');
            }
        }
        literal.append('}');
        return literal.toString();
    }

    /**
     * Type name for {@code PGobject.setType}, or null when the value stays on {@code setString}.
     *
     * <p>Catalog metadata is {@code format_type}: quotes, spaces, and the schema are part of the
     * identity. pgjdbc lowercases an unquoted name and keeps case only inside quotes, and it
     * resolves {@code schema."type"} on that same string. Stripping the schema makes {@code
     * tenant."text"} look like builtin {@code text}, and it binds the wrong type when two schemas
     * define the same enum name.
     */
    @Nullable private static String postgresUserTypeName(String sourceType) {
        if (sourceType == null) {
            return null;
        }
        String trimmed = sourceType.trim();
        String[] parts = splitPgTypeName(trimmed);
        if (parts == null) {
            return null;
        }
        boolean builtinSchema = parts[0] == null || "pg_catalog".equals(parts[0]);
        if (builtinSchema && BUILTIN_TYPE_NAMES.contains(parts[1])) {
            return null;
        }
        return trimmed;
    }

    /**
     * Element type for {@code Connection.createArrayOf}, or null when the array is not an enum. The
     * {@code []} suffix is removed only when it sits outside the quoted name. pgjdbc appends {@code
     * []} again while resolving the array type.
     */
    @Nullable private static String postgresEnumArrayElementType(String sourceType) {
        if (sourceType == null) {
            return null;
        }
        String trimmed = sourceType.trim();
        if (!trimmed.endsWith("[]")) {
            return null;
        }
        return postgresUserTypeName(trimmed.substring(0, trimmed.length() - 2).trim());
    }

    /**
     * Schema and type with quotes removed, or null when {@code sourceType} is not one identifier or
     * {@code schema.type}. Index 0 is null when the name has no schema. An unquoted name is folded
     * to lowercase, the way PostgreSQL folds it. A quoted name keeps its case, so {@code "TEXT"} is
     * not builtin {@code text}. A doubled quote inside a quoted identifier is one quote character.
     */
    @Nullable private static String[] splitPgTypeName(String sourceType) {
        PgIdentifier first = readPgIdentifier(sourceType, 0);
        if (first == null || first.comparable.isEmpty()) {
            return null;
        }
        if (first.next == sourceType.length()) {
            return new String[] {null, first.comparable};
        }
        if (sourceType.charAt(first.next) != '.') {
            return null;
        }
        PgIdentifier second = readPgIdentifier(sourceType, first.next + 1);
        if (second == null || second.comparable.isEmpty() || second.next != sourceType.length()) {
            return null;
        }
        return new String[] {first.comparable, second.comparable};
    }

    @Nullable private static PgIdentifier readPgIdentifier(String value, int start) {
        if (start >= value.length()) {
            return null;
        }
        if (value.charAt(start) == '"') {
            StringBuilder raw = new StringBuilder();
            int index = start + 1;
            while (index < value.length()) {
                char current = value.charAt(index);
                if (current == '"') {
                    if (index + 1 < value.length() && value.charAt(index + 1) == '"') {
                        raw.append('"');
                        index += 2;
                        continue;
                    }
                    return new PgIdentifier(raw.toString(), index + 1);
                }
                raw.append(current);
                index++;
            }
            return null;
        }
        char startChar = value.charAt(start);
        if (!isPgIdentifierStart(startChar)) {
            return null;
        }
        int index = start + 1;
        while (index < value.length() && isPgIdentifierPart(value.charAt(index))) {
            index++;
        }
        return new PgIdentifier(value.substring(start, index).toLowerCase(Locale.ROOT), index);
    }

    private static boolean isPgIdentifierStart(char current) {
        return (current >= 'A' && current <= 'Z')
                || (current >= 'a' && current <= 'z')
                || current == '_';
    }

    private static boolean isPgIdentifierPart(char current) {
        return isPgIdentifierStart(current) || (current >= '0' && current <= '9') || current == '$';
    }

    /**
     * One PostgreSQL identifier and the index immediately after it. {@code comparable} has the
     * quotes removed and an unquoted name folded to lowercase, which is the spelling compared with
     * builtin type names. {@code next} is the scan position so a following schema dot can be read.
     */
    private static final class PgIdentifier {
        private final String comparable;
        private final int next;

        private PgIdentifier(String comparable, int next) {
            this.comparable = comparable;
            this.next = next;
        }
    }
}
