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

package org.apache.seatunnel.format.json.debezium;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.DateUtils;
import org.apache.seatunnel.format.json.exception.SeaTunnelJsonFormatException;

import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class DebeziumRowConverter implements Serializable {
    private static final String DECIMAL_SCALE_KEY = "scale";
    private static final String DECIMAL_VALUE_KEY = "value";
    private static final String DEBEZIUM_TIME_SCHEMA = "io.debezium.time.Time";
    private static final String DEBEZIUM_MICRO_TIME_SCHEMA = "io.debezium.time.MicroTime";
    private static final String DEBEZIUM_NANO_TIME_SCHEMA = "io.debezium.time.NanoTime";
    private static final long MICROS_PER_DAY = TimeUnit.DAYS.toMicros(1);

    private final Map<String, DateTimeFormatter> fieldFormatterMap = new HashMap<>();
    private final SeaTunnelRowType rowType;
    private final String[] rootFieldNames;
    private final SeaTunnelDataType<?>[] rootFieldTypes;

    public DebeziumRowConverter(SeaTunnelRowType rowType) {
        this.rowType = rowType;
        this.rootFieldNames = rowType.getFieldNames();
        this.rootFieldTypes = rowType.getFieldTypes();
    }

    public SeaTunnelRow parse(JsonNode node) throws IOException {
        return parse(node, Collections.emptyMap());
    }

    public SeaTunnelRow parse(JsonNode node, Map<String, String> fieldSchemaNames)
            throws IOException {
        if (fieldSchemaNames.isEmpty()) {
            return parseWithSchema(node, Collections.emptyMap());
        }
        Map<String, FieldSchema> fields = new HashMap<>();
        fieldSchemaNames.forEach(
                (name, logicalType) ->
                        fields.put(name, new FieldSchema(logicalType, Collections.emptyMap())));
        return parseWithSchema(node, fields);
    }

    /** Each row owns its field names so a nested TIME cannot inherit a sibling or parent unit. */
    static final class FieldSchema {
        final String logicalType;
        final Map<String, FieldSchema> children;

        FieldSchema(String logicalType, Map<String, FieldSchema> children) {
            this.logicalType = logicalType;
            this.children = children;
        }
    }

    SeaTunnelRow parseWithSchema(JsonNode node, Map<String, FieldSchema> fields)
            throws IOException {
        return (SeaTunnelRow)
                getValue(
                        null,
                        rowType,
                        node,
                        fields.isEmpty() ? null : new FieldSchema(null, fields));
    }

    private Object getValue(
            String fieldName, SeaTunnelDataType<?> dataType, JsonNode value, FieldSchema schema)
            throws IOException {
        SqlType sqlType = dataType.getSqlType();
        if (value == null || value.isNull()) {
            return null;
        }
        switch (sqlType) {
            case BOOLEAN:
                return value.asBoolean();
            case TINYINT:
                return (byte) value.asInt();
            case SMALLINT:
                return (short) value.asInt();
            case INT:
                return value.asInt();
            case BIGINT:
                return value.asLong();
            case FLOAT:
                return value.floatValue();
            case DOUBLE:
                return value.doubleValue();
            case DECIMAL:
                if (value.isNumber()) {
                    return value.decimalValue();
                }
                if (value.isBinary() || value.isTextual()) {
                    try {
                        return new BigDecimal(
                                new BigInteger(value.binaryValue()),
                                ((DecimalType) dataType).getScale());
                    } catch (Exception e) {
                        throw new RuntimeException("Invalid bytes for Decimal field", e);
                    }
                }
                if (value.has(DECIMAL_SCALE_KEY)) {
                    return new BigDecimal(
                            new BigInteger(value.get(DECIMAL_VALUE_KEY).binaryValue()),
                            value.get(DECIMAL_SCALE_KEY).intValue());
                }
                return new BigDecimal(value.asText());
            case STRING:
                return value.asText();
            case BYTES:
                try {
                    return value.binaryValue();
                } catch (IOException e) {
                    throw new RuntimeException("Invalid bytes field", e);
                }
            case DATE:
                String dateStr = value.asText();
                if (value.canConvertToLong()) {
                    return LocalDate.ofEpochDay(Long.parseLong(dateStr));
                }
                DateTimeFormatter dateFormatter = fieldFormatterMap.get(fieldName);
                if (dateFormatter == null) {
                    dateFormatter = DateUtils.matchDateFormatter(dateStr);
                    fieldFormatterMap.put(fieldName, dateFormatter);
                }
                if (dateFormatter == null) {
                    throw new SeaTunnelJsonFormatException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                            String.format(
                                    "SeaTunnel can not parse this date format [%s] of field [%s]",
                                    dateStr, fieldName));
                }
                return dateFormatter.parse(dateStr).query(TemporalQueries.localDate());
            case TIME:
                String timeStr = value.asText();
                if (value.canConvertToLong()) {
                    long time = Long.parseLong(timeStr);
                    return LocalTime.ofNanoOfDay(
                            convertDebeziumTimeToNanos(
                                    time, value, schema == null ? null : schema.logicalType));
                }

                DateTimeFormatter timeFormatter = fieldFormatterMap.get(fieldName);
                if (timeFormatter == null) {
                    timeFormatter = DateUtils.matchDateFormatter(timeStr);
                    fieldFormatterMap.put(fieldName, timeFormatter);
                }
                if (timeFormatter == null) {
                    throw new SeaTunnelJsonFormatException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                            String.format(
                                    "SeaTunnel can not parse this date format [%s] of field [%s]",
                                    timeStr, fieldName));
                }

                TemporalAccessor parsedTime = timeFormatter.parse(timeStr);
                return parsedTime.query(TemporalQueries.localTime());
            case TIMESTAMP:
                String timestampStr = value.asText();
                if (value.canConvertToLong()) {
                    long timestamp = value.asLong();
                    if (timestampStr.length() > 16) {
                        timestamp = TimeUnit.NANOSECONDS.toMillis(timestamp);
                    } else if (timestampStr.length() > 13) {
                        timestamp = TimeUnit.MICROSECONDS.toMillis(timestamp);
                    } else if (timestampStr.length() > 10) {
                        // already in milliseconds
                    } else {
                        timestamp = TimeUnit.SECONDS.toMillis(timestamp);
                    }
                    return LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneOffset.UTC);
                }

                DateTimeFormatter timestampFormatter = fieldFormatterMap.get(fieldName);
                if (timestampFormatter == null) {
                    timestampFormatter = DateUtils.matchDateFormatter(timestampStr);
                    fieldFormatterMap.put(fieldName, timestampFormatter);
                }
                if (timestampFormatter == null) {
                    throw new SeaTunnelJsonFormatException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                            String.format(
                                    "SeaTunnel can not parse this date format [%s] of field [%s]",
                                    timestampStr, fieldName));
                }

                TemporalAccessor parsedTimestamp = timestampFormatter.parse(timestampStr);
                LocalTime localTime = parsedTimestamp.query(TemporalQueries.localTime());
                LocalDate localDate = parsedTimestamp.query(TemporalQueries.localDate());
                return LocalDateTime.of(localDate, localTime);
            case ARRAY:
                {
                    List<Object> arrayValue = new ArrayList<>(value.size());
                    SeaTunnelDataType<?> elementType = ((ArrayType) dataType).getElementType();
                    for (JsonNode o : value) {
                        arrayValue.add(getValue(fieldName, elementType, o, schema));
                    }
                    return arrayValue;
                }
            case MAP:
                Map<Object, Object> mapValue = new LinkedHashMap<>();
                SeaTunnelDataType<?> mapValueType = ((MapType) dataType).getValueType();
                for (Iterator<Map.Entry<String, JsonNode>> it = value.fields(); it.hasNext(); ) {
                    Map.Entry<String, JsonNode> entry = it.next();
                    mapValue.put(
                            entry.getKey(), getValue(null, mapValueType, entry.getValue(), null));
                }
                return mapValue;
            case ROW:
                {
                    SeaTunnelRowType nestedRowType = (SeaTunnelRowType) dataType;
                    String[] fieldNames =
                            nestedRowType == rowType
                                    ? rootFieldNames
                                    : nestedRowType.getFieldNames();
                    SeaTunnelDataType<?>[] fieldTypes =
                            nestedRowType == rowType
                                    ? rootFieldTypes
                                    : nestedRowType.getFieldTypes();
                    int arity = fieldNames.length;
                    Object[] fields = new Object[arity];
                    for (int i = 0; i < arity; i++) {
                        String name = fieldNames[i];
                        fields[i] =
                                getValue(
                                        name,
                                        fieldTypes[i],
                                        value.get(name),
                                        schema == null ? null : schema.children.get(name));
                    }
                    return new SeaTunnelRow(fields);
                }
            default:
                throw new UnsupportedOperationException("Unsupported type: " + sqlType);
        }
    }

    /**
     * Resolves the unit from Debezium's logical type before applying the schema-less fallback.
     *
     * <p>Without a logical type, integer-sized values retain the millisecond contract; larger
     * non-negative values below one day in microseconds are treated as microseconds. The remaining
     * values are nanoseconds. Ambiguous schema-less values cannot be disambiguated by magnitude.
     */
    private static long convertDebeziumTimeToNanos(
            long time, JsonNode value, String debeziumSchemaName) {
        if (DEBEZIUM_TIME_SCHEMA.equals(debeziumSchemaName)) {
            return TimeUnit.MILLISECONDS.toNanos(time);
        }
        if (DEBEZIUM_MICRO_TIME_SCHEMA.equals(debeziumSchemaName)) {
            return TimeUnit.MICROSECONDS.toNanos(time);
        }
        if (DEBEZIUM_NANO_TIME_SCHEMA.equals(debeziumSchemaName)) {
            return time;
        }
        if (value.canConvertToInt()) {
            return TimeUnit.MILLISECONDS.toNanos(time);
        }
        if (time >= 0 && time < MICROS_PER_DAY) {
            return TimeUnit.MICROSECONDS.toNanos(time);
        }
        return time;
    }
}
