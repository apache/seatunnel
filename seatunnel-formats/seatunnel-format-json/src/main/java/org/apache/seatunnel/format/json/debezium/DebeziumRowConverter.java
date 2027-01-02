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
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class DebeziumRowConverter implements Serializable {
    /** Descriptor used by the 3.1.0 converter stored in deployed jobs. */
    private static final long serialVersionUID = -4519623276415567256L;

    private static final String DECIMAL_SCALE_KEY = "scale";
    private static final String DECIMAL_VALUE_KEY = "value";

    private final Map<String, DateTimeFormatter> fieldFormatterMap = new HashMap<>();
    private final SeaTunnelRowType rowType;
    private final String[] rootFieldNames;
    private final SeaTunnelDataType<?>[] rootFieldTypes;
    /**
     * Text decimal handling for newly submitted jobs. An older serialized converter has no value
     * here and uses precise decoding.
     */
    private final DebeziumDecimalHandlingMode decimalHandlingMode;

    public DebeziumRowConverter(SeaTunnelRowType rowType) {
        this(rowType, DebeziumDecimalHandlingMode.PRECISE);
    }

    /** Creates a converter using precise decoding when no explicit mode is set. */
    public DebeziumRowConverter(
            SeaTunnelRowType rowType, DebeziumDecimalHandlingMode decimalHandlingMode) {
        this.rowType = rowType;
        this.rootFieldNames = rowType.getFieldNames();
        this.rootFieldTypes = rowType.getFieldTypes();
        this.decimalHandlingMode =
                decimalHandlingMode == null
                        ? DebeziumDecimalHandlingMode.PRECISE
                        : decimalHandlingMode;
    }

    public SeaTunnelRow parse(JsonNode node) throws IOException {
        return (SeaTunnelRow) getValue(null, rowType, node);
    }

    private Object getValue(String fieldName, SeaTunnelDataType<?> dataType, JsonNode value)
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
                return convertDecimal(fieldName, (DecimalType) dataType, value);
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
                        arrayValue.add(getValue(fieldName, elementType, o));
                    }
                    return arrayValue;
                }
            case MAP:
                Map<Object, Object> mapValue = new LinkedHashMap<>();
                SeaTunnelDataType<?> mapValueType = ((MapType) dataType).getValueType();
                for (Iterator<Map.Entry<String, JsonNode>> it = value.fields(); it.hasNext(); ) {
                    Map.Entry<String, JsonNode> entry = it.next();
                    mapValue.put(
                            entry.getKey(), getValue(fieldName, mapValueType, entry.getValue()));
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
                        fields[i] = getValue(name, fieldTypes[i], value.get(name));
                    }
                    return new SeaTunnelRow(fields);
                }
            default:
                throw new UnsupportedOperationException("Unsupported type: " + sqlType);
        }
    }

    /**
     * Debezium encodes a DECIMAL according to its {@code decimal.handling.mode}: {@code precise}
     * sends the base64 unscaled bytes (or a {@code {scale, value}} struct for variable scale),
     * {@code double} a JSON number and {@code string} a decimal literal. A digits-only literal is
     * also valid base64, so the two text forms can only be told apart by the configured mode.
     */
    private BigDecimal convertDecimal(String fieldName, DecimalType dataType, JsonNode value)
            throws IOException {
        if (value.isNumber()) {
            return value.decimalValue();
        }
        if (value.isTextual()
                && decimalHandlingMode != null
                && decimalHandlingMode != DebeziumDecimalHandlingMode.PRECISE) {
            try {
                return new BigDecimal(value.textValue());
            } catch (NumberFormatException e) {
                throw new InvalidDecimalException(
                        String.format(
                                "Expected a decimal literal for field [%s] with Debezium decimal.handling.mode=%s",
                                fieldName, decimalHandlingMode.name().toLowerCase(Locale.ROOT)));
            }
        }
        if (value.isBinary() || value.isTextual()) {
            try {
                return new BigDecimal(new BigInteger(value.binaryValue()), dataType.getScale());
            } catch (IOException | NumberFormatException e) {
                throw new InvalidDecimalException(
                        String.format(
                                "Expected base64 unscaled bytes for decimal field [%s] with Debezium decimal.handling.mode=precise;"
                                        + " set debezium_decimal_handling_mode to string or double"
                                        + " if the connector encodes decimals that way",
                                fieldName));
            }
        }
        JsonNode scale = value.get(DECIMAL_SCALE_KEY);
        JsonNode unscaled = value.get(DECIMAL_VALUE_KEY);
        if (scale != null
                && scale.isIntegralNumber()
                && scale.canConvertToInt()
                && unscaled != null
                && (unscaled.isTextual() || unscaled.isBinary())) {
            try {
                return new BigDecimal(new BigInteger(unscaled.binaryValue()), scale.intValue());
            } catch (IOException | NumberFormatException ignored) {
                // The parser may include field contents. Use the same safe error as malformed
                // structs.
            }
        }
        throw new InvalidDecimalException(
                String.format(
                        "Expected a decimal or a variable-scale struct with integer scale and base64 value for field [%s] with Debezium decimal.handling.mode=%s",
                        fieldName,
                        decimalHandlingMode == null
                                ? "precise"
                                : decimalHandlingMode.name().toLowerCase(Locale.ROOT)));
    }

    /** Identifies a sanitized decimal error whose enclosing record must also be redacted. */
    static final class InvalidDecimalException extends SeaTunnelJsonFormatException {
        private InvalidDecimalException(String message) {
            super(CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE, message);
        }
    }
}
