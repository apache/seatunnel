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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.converter;

import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcFieldTypeUtils;

import lombok.extern.slf4j.Slf4j;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Base class for all converters that convert between JDBC object and SeaTunnel internal object. */
@Slf4j
public abstract class AbstractJdbcRowConverter implements JdbcRowConverter {

    protected static final String[] TYPE_ARRAY_STRING = new String[0];
    protected static final Boolean[] TYPE_ARRAY_BOOLEAN = new Boolean[0];
    protected static final Byte[] TYPE_ARRAY_BYTE = new Byte[0];
    protected static final Short[] TYPE_ARRAY_SHORT = new Short[0];
    protected static final Integer[] TYPE_ARRAY_INTEGER = new Integer[0];
    protected static final Long[] TYPE_ARRAY_LONG = new Long[0];
    protected static final Float[] TYPE_ARRAY_FLOAT = new Float[0];
    protected static final Double[] TYPE_ARRAY_DOUBLE = new Double[0];
    protected static final BigDecimal[] TYPE_ARRAY_BIG_DECIMAL = new BigDecimal[0];
    protected static final LocalDate[] TYPE_ARRAY_LOCAL_DATE = new LocalDate[0];
    protected static final LocalDateTime[] TYPE_ARRAY_LOCAL_DATETIME = new LocalDateTime[0];

    /**
     * Serialization identifier of the released converter class. The converter is {@link
     * java.io.Serializable} through {@link JdbcRowConverter}; the released {@code connector-jdbc}
     * 3.1.0 class declared no explicit identifier, and its compiler-derived value is {@code
     * -3491972169969348866L}. The identifier is pinned to that value so a stream written by the
     * released class, including one holding a serialized {@code JdbcInputFormat} with a converter,
     * still validates here. The metadata caches below are transient, so the added state does not
     * change the wire form either.
     */
    private static final long serialVersionUID = -3491972169969348866L;

    // Remember only the last schema in each direction. A different schema instance, including
    // one produced by schema evolution, always gets its own conversion metadata.
    private transient volatile ReadMetadata readMetadata;
    // Two entries in the write direction: an upsert-by-query statement binds the key schema and
    // the value schema alternately on the same converter, so a single entry would be rebuilt on
    // every row of that path. The cache stays bounded at two entries.
    private transient volatile WriteMetadata writeMetadata;
    private transient volatile WriteMetadata writeMetadataAlternate;

    public abstract String converterName();

    public AbstractJdbcRowConverter() {}

    @Override
    public SeaTunnelRow toInternal(ResultSet rs, TableSchema tableSchema) throws SQLException {
        ReadMetadata metadata = readMetadata;
        if (metadata == null || metadata.schema != tableSchema) {
            metadata = new ReadMetadata(tableSchema);
            readMetadata = metadata;
        }
        SeaTunnelRowType typeInfo = metadata.rowType;
        Object[] fields = new Object[typeInfo.getTotalFields()];
        for (int fieldIndex = 0; fieldIndex < typeInfo.getTotalFields(); fieldIndex++) {
            SeaTunnelDataType<?> seaTunnelDataType = typeInfo.getFieldType(fieldIndex);
            String fieldName = typeInfo.getFieldName(fieldIndex);
            int resultSetIndex = fieldIndex + 1;
            switch (seaTunnelDataType.getSqlType()) {
                case STRING:
                    fields[fieldIndex] = readString(rs, resultSetIndex);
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
                    fields[fieldIndex] = JdbcFieldTypeUtils.getBigDecimal(rs, resultSetIndex);
                    break;
                case DATE:
                    Date sqlDate = JdbcFieldTypeUtils.getDate(rs, resultSetIndex);
                    fields[fieldIndex] =
                            Optional.ofNullable(sqlDate).map(e -> e.toLocalDate()).orElse(null);
                    break;
                case TIME:
                    fields[fieldIndex] = readTime(rs, resultSetIndex);
                    break;
                case TIMESTAMP:
                    fields[fieldIndex] = readTimestamp(rs, resultSetIndex);
                    break;
                case TIMESTAMP_TZ:
                    OffsetDateTime offsetDateTime =
                            JdbcFieldTypeUtils.getOffsetDateTime(rs, resultSetIndex);
                    fields[fieldIndex] = offsetDateTime;
                    break;
                case BYTES:
                    fields[fieldIndex] = JdbcFieldTypeUtils.getBytes(rs, resultSetIndex);
                    break;
                case NULL:
                    fields[fieldIndex] = null;
                    break;
                case ARRAY:
                    fields[fieldIndex] =
                            convertToArray(rs, resultSetIndex, seaTunnelDataType, fieldName);
                    break;
                case MAP:
                case ROW:
                default:
                    throw CommonError.unsupportedDataType(
                            converterName(), seaTunnelDataType.getSqlType().toString(), fieldName);
            }
        }
        return new SeaTunnelRow(fields);
    }

    /**
     * Keeps the existing text and BLOB conversion unless a dialect specializes string reads without
     * changing the value returned by the driver.
     */
    protected String readString(ResultSet rs, int resultSetIndex) throws SQLException {
        return JdbcFieldTypeUtils.getString(rs, resultSetIndex);
    }

    protected LocalTime readTime(ResultSet rs, int resultSetIndex) throws SQLException {
        Time sqlTime = JdbcFieldTypeUtils.getTime(rs, resultSetIndex);
        return Optional.ofNullable(sqlTime).map(e -> e.toLocalTime()).orElse(null);
    }

    /**
     * Reads a timestamp without a time zone as a local date and time.
     *
     * <p>The default delegates to {@link JdbcFieldTypeUtils#getLocalDateTime(ResultSet, int)} and
     * retains its existing getter strategy and driver limitations. Dialects may override this hook
     * when their driver needs a different strategy to preserve the stored wall-clock value.
     *
     * @param rs result set positioned on the current row
     * @param resultSetIndex one-based JDBC column index
     * @return the local date and time, or {@code null} for SQL {@code NULL}
     * @throws SQLException if the driver cannot read or convert the value
     */
    protected LocalDateTime readTimestamp(ResultSet rs, int resultSetIndex) throws SQLException {
        return JdbcFieldTypeUtils.getLocalDateTime(rs, resultSetIndex);
    }

    public Object[] convertToArray(
            ResultSet rs,
            int resultSetIndex,
            SeaTunnelDataType<?> seaTunnelDataType,
            String fieldName)
            throws SQLException {
        Array array = rs.getArray(resultSetIndex);
        if (array != null) {
            Object[] elementArr = (Object[]) array.getArray();
            List<Object> origArray = Arrays.asList(elementArr);
            SeaTunnelDataType<?> elementType =
                    ((ArrayType<?, ?>) seaTunnelDataType).getElementType();
            switch (elementType.getSqlType()) {
                case STRING:
                    return origArray.toArray(TYPE_ARRAY_STRING);
                case BOOLEAN:
                    return origArray.toArray(TYPE_ARRAY_BOOLEAN);
                case TINYINT:
                    return origArray.toArray(TYPE_ARRAY_BYTE);
                case SMALLINT:
                    return origArray.toArray(TYPE_ARRAY_SHORT);
                case INT:
                    return origArray.toArray(TYPE_ARRAY_INTEGER);
                case BIGINT:
                    return origArray.toArray(TYPE_ARRAY_LONG);
                case FLOAT:
                    return origArray.toArray(TYPE_ARRAY_FLOAT);
                case DOUBLE:
                    return origArray.toArray(TYPE_ARRAY_DOUBLE);
                case DECIMAL:
                    return origArray.toArray(TYPE_ARRAY_BIG_DECIMAL);
                default:
                    String type = String.format("Array[%s]", elementType.getSqlType());
                    throw CommonError.unsupportedDataType(converterName(), type, fieldName);
            }
        } else {
            return null;
        }
    }

    @Override
    public PreparedStatement toExternal(
            TableSchema tableSchema, SeaTunnelRow row, PreparedStatement statement)
            throws SQLException {
        return toExternal(tableSchema, null, row, statement);
    }

    @Override
    public PreparedStatement toExternal(
            TableSchema tableSchema,
            @Nullable TableSchema databaseTableSchema,
            SeaTunnelRow row,
            PreparedStatement statement)
            throws SQLException {
        WriteMetadata metadata = resolveWriteMetadata(tableSchema, databaseTableSchema);
        SeaTunnelRowType rowType = metadata.rowType;
        for (int fieldIndex = 0; fieldIndex < rowType.getTotalFields(); fieldIndex++) {
            try {
                SeaTunnelDataType<?> seaTunnelDataType = rowType.getFieldType(fieldIndex);
                int statementIndex = fieldIndex + 1;
                String sourceType = metadata.sourceTypes[fieldIndex];
                Object fieldValue = row.getField(fieldIndex);
                if (fieldValue == null) {
                    setNullToStatementByDataType(
                            statement, seaTunnelDataType, statementIndex, sourceType);
                    continue;
                }
                setValueToStatementByDataType(
                        fieldValue, statement, seaTunnelDataType, statementIndex, sourceType);
            } catch (Exception e) {
                throw new JdbcConnectorException(
                        JdbcConnectorErrorCode.DATA_TYPE_CAST_FAILED,
                        "error field:" + rowType.getFieldNames()[fieldIndex],
                        e);
            }
        }
        return statement;
    }

    /**
     * Returns the write metadata of the given schema pair, reusing one of the two cached entries
     * when the schema identities match. A hit on the second entry promotes it, so an alternating
     * key/value schema binding keeps both entries warm instead of rebuilding metadata per row.
     *
     * <p>Package-private so the cache can be asserted directly; the public behaviour is the binding
     * of {@link #toExternal(TableSchema, TableSchema, SeaTunnelRow, PreparedStatement)}. The class
     * pins its serialization identifier explicitly, so this seam does not change it.
     */
    WriteMetadata resolveWriteMetadata(
            TableSchema tableSchema, @Nullable TableSchema databaseTableSchema) {
        WriteMetadata primary = writeMetadata;
        if (primary != null && primary.matches(tableSchema, databaseTableSchema)) {
            return primary;
        }
        WriteMetadata alternate = writeMetadataAlternate;
        if (alternate != null && alternate.matches(tableSchema, databaseTableSchema)) {
            writeMetadataAlternate = primary;
            writeMetadata = alternate;
            return alternate;
        }
        WriteMetadata created = new WriteMetadata(tableSchema, databaseTableSchema);
        writeMetadataAlternate = primary;
        writeMetadata = created;
        return created;
    }

    /**
     * Bind a null value to the PreparedStatement parameter.
     *
     * <p>Default implementation uses {@link PreparedStatement#setObject(int, Object)}, which works
     * for most databases. However, some databases (e.g., SQL Server) require explicit type
     * information for null values in certain column types (e.g., IMAGE, BLOB).
     *
     * <p>Subclasses can override this method to provide database-specific null handling. For
     * example, SQL Server uses {@link PreparedStatement#setNull(int, int)} with the appropriate
     * JDBC type (e.g., {@link java.sql.Types#LONGVARBINARY} for IMAGE columns).
     *
     * @param statement the PreparedStatement to bind the parameter to
     * @param seaTunnelDataType the SeaTunnel data type of the field
     * @param statementIndex the 1-based parameter index in the PreparedStatement
     * @param sourceType the source database column type (if available), used to determine the
     *     appropriate JDBC type for null values
     * @throws SQLException if a database access error occurs
     */
    protected void setNullToStatementByDataType(
            PreparedStatement statement,
            SeaTunnelDataType<?> seaTunnelDataType,
            int statementIndex,
            @Nullable String sourceType)
            throws SQLException {
        statement.setObject(statementIndex, null);
    }

    protected void setValueToStatementByDataType(
            Object value,
            PreparedStatement statement,
            SeaTunnelDataType<?> seaTunnelDataType,
            int statementIndex,
            @Nullable String sourceType)
            throws SQLException {
        switch (seaTunnelDataType.getSqlType()) {
            case STRING:
                statement.setString(statementIndex, (String) value);
                break;
            case BOOLEAN:
                statement.setBoolean(statementIndex, (Boolean) value);
                break;
            case TINYINT:
                statement.setByte(statementIndex, (Byte) value);
                break;
            case SMALLINT:
                statement.setShort(statementIndex, (Short) value);
                break;
            case INT:
                statement.setInt(statementIndex, (Integer) value);
                break;
            case BIGINT:
                statement.setLong(statementIndex, (Long) value);
                break;
            case FLOAT:
                statement.setFloat(statementIndex, (Float) value);
                break;
            case DOUBLE:
                statement.setDouble(statementIndex, (Double) value);
                break;
            case DECIMAL:
                statement.setBigDecimal(statementIndex, (BigDecimal) value);
                break;
            case DATE:
                LocalDate localDate = (LocalDate) value;
                statement.setDate(statementIndex, Date.valueOf(localDate));
                break;
            case TIME:
                writeTime(statement, statementIndex, (LocalTime) value);
                break;
            case TIMESTAMP:
                writeTimestamp(statement, statementIndex, (LocalDateTime) value);
                break;
            case TIMESTAMP_TZ:
                OffsetDateTime offsetDateTime = (OffsetDateTime) value;
                try {
                    // Try to use setObject first for better timezone support.
                    // Modern Oracle JDBC (12.2+) and most other drivers accept OffsetDateTime
                    // directly and preserve the offset accurately.
                    statement.setObject(statementIndex, offsetDateTime);
                } catch (SQLException e) {
                    // Fallback for older drivers that do not support OffsetDateTime via setObject.
                    // Pass an explicit UTC Calendar so the driver does not apply the JVM default
                    // timezone when interpreting the Timestamp, which would silently corrupt the
                    // stored instant in any non-UTC environment.
                    statement.setTimestamp(
                            statementIndex,
                            Timestamp.from(offsetDateTime.toInstant()),
                            java.util.Calendar.getInstance(java.util.TimeZone.getTimeZone("UTC")));
                }
                break;
            case BYTES:
                statement.setBytes(statementIndex, (byte[]) value);
                break;
            case NULL:
                statement.setNull(statementIndex, java.sql.Types.NULL);
                break;
            case ARRAY:
                SeaTunnelDataType elementType = ((ArrayType) seaTunnelDataType).getElementType();
                Object[] array = (Object[]) value;
                if (array == null) {
                    statement.setNull(statementIndex, java.sql.Types.ARRAY);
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
    }

    protected void writeTime(PreparedStatement statement, int index, LocalTime time)
            throws SQLException {
        statement.setTime(index, java.sql.Time.valueOf(time));
    }

    /**
     * Binds a local timestamp using the legacy JDBC representation. Dialects may override this
     * method when their driver supports binding the local date/time fields directly.
     */
    protected void writeTimestamp(PreparedStatement statement, int index, LocalDateTime value)
            throws SQLException {
        statement.setTimestamp(index, Timestamp.valueOf(value));
    }

    private static final class ReadMetadata {
        private final TableSchema schema;
        private final SeaTunnelRowType rowType;

        private ReadMetadata(TableSchema schema) {
            this.schema = schema;
            this.rowType = schema.toPhysicalRowDataType();
        }
    }

    static final class WriteMetadata {
        private final TableSchema schema;
        private final TableSchema databaseSchema;
        private final SeaTunnelRowType rowType;
        private final String[] sourceTypes;

        /** A schema instance change always invalidates the entry, as before the cache change. */
        private boolean matches(TableSchema schema, @Nullable TableSchema databaseTableSchema) {
            return this.schema == schema && this.databaseSchema == databaseTableSchema;
        }

        private WriteMetadata(TableSchema schema, @Nullable TableSchema databaseSchema) {
            this.schema = schema;
            this.databaseSchema = databaseSchema;
            this.rowType = schema.toPhysicalRowDataType();
            this.sourceTypes = new String[rowType.getTotalFields()];
            if (databaseSchema != null) {
                for (int i = 0; i < sourceTypes.length; i++) {
                    String fieldName = rowType.getFieldName(i);
                    if (databaseSchema.contains(fieldName)) {
                        sourceTypes[i] = databaseSchema.getColumn(fieldName).getSourceType();
                    }
                }
            }
        }
    }
}
