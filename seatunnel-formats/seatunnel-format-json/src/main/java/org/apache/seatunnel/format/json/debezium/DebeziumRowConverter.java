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
import java.time.temporal.ChronoUnit;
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
    private static final long serialVersionUID = -4519623276415567256L;

    private static final String DECIMAL_SCALE_KEY = "scale";
    private static final String DECIMAL_VALUE_KEY = "value";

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
        return (SeaTunnelRow) getValue(null, rowType, node, TimestampSchema.EMPTY);
    }

    SeaTunnelRow parse(JsonNode payload, TimestampSchema schema, String image) throws IOException {
        return (SeaTunnelRow) getValue(null, rowType, payload.get(image), schema.field(image));
    }

    /** Index only paths to known timestamp units, keeping each image and nested struct separate. */
    static final class TimestampSchema {
        static final TimestampSchema EMPTY = new TimestampSchema(null);
        private static final TimestampSchema MILLIS = new TimestampSchema(ChronoUnit.MILLIS);
        private static final TimestampSchema MICROS = new TimestampSchema(ChronoUnit.MICROS);
        private static final TimestampSchema NANOS = new TimestampSchema(ChronoUnit.NANOS);

        private final ChronoUnit unit;
        private final Map<String, TimestampSchema> fields;
        private final TimestampSchema element;

        private TimestampSchema(ChronoUnit unit) {
            this(unit, Collections.emptyMap(), null);
        }

        private TimestampSchema(
                ChronoUnit unit, Map<String, TimestampSchema> fields, TimestampSchema element) {
            this.unit = unit;
            this.fields = fields;
            this.element = element;
        }

        private TimestampSchema field(String name) {
            return fields.getOrDefault(name, EMPTY);
        }

        private TimestampSchema element() {
            return element == null ? EMPTY : element;
        }

        static TimestampSchema from(JsonNode schema) {
            if (schema == null) {
                return EMPTY;
            }
            if (schema.has("fields")) {
                Map<String, TimestampSchema> fields = new HashMap<>();
                for (JsonNode field : schema.get("fields")) {
                    TimestampSchema child = from(field);
                    if (child != EMPTY) {
                        fields.put(field.path("field").textValue(), child);
                    }
                }
                return fields.isEmpty() ? EMPTY : new TimestampSchema(null, fields, null);
            }
            if (schema.has("items") || schema.has("values")) {
                TimestampSchema element =
                        from(schema.get(schema.has("items") ? "items" : "values"));
                return element == EMPTY
                        ? EMPTY
                        : new TimestampSchema(null, Collections.emptyMap(), element);
            }
            switch (schema.path("name").asText()) {
                case "io.debezium.time.Timestamp":
                case "org.apache.kafka.connect.data.Timestamp":
                    return MILLIS;
                case "io.debezium.time.MicroTimestamp":
                    return MICROS;
                case "io.debezium.time.NanoTimestamp":
                    return NANOS;
                default:
                    return EMPTY;
            }
        }
    }

    /** Use the logical unit when known, otherwise preserve the signed-length heuristic. */
    private static ChronoUnit timestampUnit(TimestampSchema schema, JsonNode value) {
        if (schema.unit != null) {
            return schema.unit;
        }
        int length = value.asText().length();
        if (length > 16) {
            return ChronoUnit.NANOS;
        }
        if (length > 13) {
            return ChronoUnit.MICROS;
        }
        return length > 10 ? ChronoUnit.MILLIS : ChronoUnit.SECONDS;
    }

    private Object getValue(
            String fieldName, SeaTunnelDataType<?> dataType, JsonNode value, TimestampSchema schema)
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
                    if (timeStr.length() == 8) {
                        time = TimeUnit.SECONDS.toMicros(time);
                    } else if (timeStr.length() == 11) {
                        time = TimeUnit.MILLISECONDS.toMicros(time);
                    }
                    return LocalTime.ofNanoOfDay(time);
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
                if (value.canConvertToLong()) {
                    Instant instant =
                            Instant.EPOCH.plus(value.asLong(), timestampUnit(schema, value));
                    return LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
                }

                String timestampStr = value.asText();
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
                    TimestampSchema itemSchema = schema.element();
                    for (JsonNode o : value) {
                        arrayValue.add(getValue(fieldName, elementType, o, itemSchema));
                    }
                    return arrayValue;
                }
            case MAP:
                Map<Object, Object> mapValue = new LinkedHashMap<>();
                SeaTunnelDataType<?> mapValueType = ((MapType) dataType).getValueType();
                TimestampSchema valueSchema = schema.element();
                for (Iterator<Map.Entry<String, JsonNode>> it = value.fields(); it.hasNext(); ) {
                    Map.Entry<String, JsonNode> entry = it.next();
                    mapValue.put(
                            entry.getKey(),
                            getValue(null, mapValueType, entry.getValue(), valueSchema));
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
                                getValue(name, fieldTypes[i], value.get(name), schema.field(name));
                    }
                    return new SeaTunnelRow(fields);
                }
            default:
                throw new UnsupportedOperationException("Unsupported type: " + sqlType);
        }
    }
}
