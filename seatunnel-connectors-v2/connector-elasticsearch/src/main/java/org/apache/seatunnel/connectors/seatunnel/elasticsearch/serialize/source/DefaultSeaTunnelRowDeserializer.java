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

package org.apache.seatunnel.connectors.seatunnel.elasticsearch.serialize.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.NullNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.TextNode;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.elasticsearch.exception.ElasticsearchConnectorException;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.seatunnel.api.table.type.BasicType.BOOLEAN_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.BYTE_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.DOUBLE_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.FLOAT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.INT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.LONG_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.SHORT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.VOID_TYPE;

public class DefaultSeaTunnelRowDeserializer implements SeaTunnelRowDeserializer {

    /**
     * Returned by {@link #convertNodeValue} when the node is not exactly the kind the string based
     * conversion expects, so the caller keeps the original conversion and its failure behaviour.
     */
    private static final Object NOT_CONVERTED = new Object();

    private final SeaTunnelRowType rowTypeInfo;

    /**
     * Dotted field names split once per deserializer instead of once per field per document.
     *
     * <p>Entry {@code i} is the path of field {@code i}; a field name without a dot yields a single
     * element path.
     */
    private final String[][] fieldPaths;

    private final ObjectMapper mapper = new ObjectMapper();

    private final String nullDefault = "null";

    private final Map<Integer, DateTimeFormatter> dateTimeFormatterMap =
            new HashMap<Integer, DateTimeFormatter>() {
                {
                    put("yyyy-MM-dd HH".length(), DateTimeFormatter.ofPattern("yyyy-MM-dd HH"));
                    put(
                            "yyyy-MM-dd HH:mm".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"));
                    put(
                            "yyyyMMdd HH:mm:ss".length(),
                            DateTimeFormatter.ofPattern("yyyyMMdd HH:mm:ss"));
                    put(
                            "yyyy-MM-dd HH:mm:ss".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.S".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.S"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.SS".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SS"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.SSS".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.SSSS".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSS"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.SSSSSS".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS"));
                    put(
                            "yyyy-MM-dd HH:mm:ss.SSSSSSSSS".length(),
                            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"));
                }
            };

    public DefaultSeaTunnelRowDeserializer(SeaTunnelRowType rowTypeInfo) {
        this.rowTypeInfo = rowTypeInfo;
        this.fieldPaths = new String[rowTypeInfo.getTotalFields()][];
        for (int i = 0; i < fieldPaths.length; i++) {
            fieldPaths[i] = rowTypeInfo.getFieldName(i).split("\\.");
        }
    }

    @Override
    public SeaTunnelRow deserialize(ElasticsearchRecord rowRecord) {
        return convert(rowRecord);
    }

    SeaTunnelRow convert(ElasticsearchRecord rowRecord) {
        Object[] seaTunnelFields = new Object[rowTypeInfo.getTotalFields()];
        String fieldName = null;
        Object value = null;
        SeaTunnelDataType seaTunnelDataType = null;
        try {
            for (int i = 0; i < rowTypeInfo.getTotalFields(); i++) {
                fieldName = rowTypeInfo.getFieldName(i);
                value = recursiveGet(rowRecord.getDoc(), fieldPaths[i]);
                if (value != null) {
                    seaTunnelDataType = rowTypeInfo.getFieldType(i);
                    if (value instanceof NullNode) {
                        seaTunnelFields[i] = null;
                    } else if (value instanceof TextNode) {
                        seaTunnelFields[i] =
                                convertValue(seaTunnelDataType, ((TextNode) value).textValue());
                    } else if (value instanceof JsonNode) {
                        Object converted = convertNodeValue(seaTunnelDataType, (JsonNode) value);
                        seaTunnelFields[i] =
                                converted == NOT_CONVERTED
                                        ? convertValue(seaTunnelDataType, value.toString())
                                        : converted;
                    } else {
                        seaTunnelFields[i] = convertValue(seaTunnelDataType, value.toString());
                    }
                }
            }
        } catch (Exception ex) {
            throw new ElasticsearchConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    String.format(
                            "error fieldName=%s,fieldValue=%s,seaTunnelDataType=%s,rowRecord=%s",
                            fieldName, value, seaTunnelDataType, JsonUtils.toJsonString(rowRecord)),
                    ex);
        }
        SeaTunnelRow seaTunnelRow = new SeaTunnelRow(seaTunnelFields);
        seaTunnelRow.setTableId(rowRecord.getTableId());
        return seaTunnelRow;
    }

    Object convertValue(SeaTunnelDataType<?> fieldType, String fieldValue)
            throws JsonProcessingException {
        if (STRING_TYPE.equals(fieldType)) {
            return fieldValue;
        } else {
            if (nullDefault.equals(fieldValue)) {
                return null;
            }
            if (BOOLEAN_TYPE.equals(fieldType)) {
                return Boolean.parseBoolean(fieldValue);
            } else if (BYTE_TYPE.equals(fieldType)) {
                return Byte.valueOf(fieldValue);
            } else if (SHORT_TYPE.equals(fieldType)) {
                return Short.parseShort(fieldValue);
            } else if (INT_TYPE.equals(fieldType)) {
                return Integer.parseInt(fieldValue);
            } else if (LONG_TYPE.equals(fieldType)) {
                return Long.parseLong(fieldValue);
            } else if (FLOAT_TYPE.equals(fieldType)) {
                return Float.parseFloat(fieldValue);
            } else if (DOUBLE_TYPE.equals(fieldType)) {
                return Double.parseDouble(fieldValue);
            } else if (LocalTimeType.LOCAL_DATE_TYPE.equals(fieldType)) {
                LocalDateTime localDateTime = parseDate(fieldValue);
                return localDateTime.toLocalDate();
            } else if (LocalTimeType.LOCAL_TIME_TYPE.equals(fieldType)) {
                LocalDateTime localDateTime = parseDate(fieldValue);
                return localDateTime.toLocalTime();
            } else if (LocalTimeType.LOCAL_DATE_TIME_TYPE.equals(fieldType)) {
                return parseDate(fieldValue);
            } else if (fieldType instanceof DecimalType) {
                return new BigDecimal(fieldValue);
            } else if (fieldType instanceof ArrayType) {
                ArrayType<?, ?> arrayType = (ArrayType<?, ?>) fieldType;
                SeaTunnelDataType<?> elementType = arrayType.getElementType();
                List<String> stringList = new ArrayList<>();
                if (elementType instanceof MapType) {
                    stringList =
                            JsonUtils.isJsonArray(fieldValue)
                                    ? JsonUtils.toList(fieldValue, Map.class).stream()
                                            .map(JsonUtils::toJsonString)
                                            .collect(Collectors.toList())
                                    : Collections.singletonList(fieldValue);
                } else {
                    stringList = JsonUtils.toList(fieldValue, String.class);
                }
                Object arr = Array.newInstance(elementType.getTypeClass(), stringList.size());
                for (int i = 0; i < stringList.size(); i++) {
                    Object convertValue = convertValue(elementType, stringList.get(i));
                    Array.set(arr, i, convertValue);
                }
                return arr;
            } else if (fieldType instanceof MapType) {
                MapType<?, ?> mapType = (MapType<?, ?>) fieldType;
                SeaTunnelDataType<?> keyType = mapType.getKeyType();

                SeaTunnelDataType<?> valueType = mapType.getValueType();
                Map<String, String> stringMap =
                        mapper.readValue(
                                fieldValue, new TypeReference<HashMap<String, String>>() {});
                Map<Object, Object> convertMap = new HashMap<Object, Object>();
                for (Map.Entry<String, String> entry : stringMap.entrySet()) {
                    Object convertKey = convertValue(keyType, entry.getKey());
                    Object convertValue = convertValue(valueType, entry.getValue());
                    convertMap.put(convertKey, convertValue);
                }
                return convertMap;
            } else if (fieldType instanceof SeaTunnelRowType) {
                SeaTunnelRowType rowType = (SeaTunnelRowType) fieldType;
                Map<String, Object> collect =
                        mapper.readValue(fieldValue, new TypeReference<Map<String, Object>>() {});
                Object[] seaTunnelFields = new Object[rowType.getTotalFields()];
                for (int i = 0; i < rowType.getTotalFields(); i++) {
                    String fieldName = rowType.getFieldName(i);
                    SeaTunnelDataType<?> fieldDataType = rowType.getFieldType(i);
                    Object value = collect.get(fieldName);
                    if (value != null) {
                        seaTunnelFields[i] =
                                convertValue(
                                        fieldDataType,
                                        (value instanceof List || value instanceof Map)
                                                ? mapper.writeValueAsString(value)
                                                : value.toString());
                    }
                }
                return new SeaTunnelRow(seaTunnelFields);
            } else if (fieldType instanceof PrimitiveByteArrayType) {
                return Base64.getDecoder().decode(fieldValue);
            } else if (VOID_TYPE.equals(fieldType) || fieldType == null) {
                return null;
            } else {
                throw new ElasticsearchConnectorException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                        "Unexpected value: " + fieldType);
            }
        }
    }

    /**
     * Converts a document node directly for the scalar target types a document mostly contains, so
     * that a numeric or boolean column does not have to be rendered to a string and parsed back.
     *
     * <p>The direct conversion is only taken when the node is exactly the kind the string based
     * {@link #convertValue} would have parsed; any other node returns {@link #NOT_CONVERTED} so the
     * caller keeps the previous behaviour, including the exception an unparsable value raises.
     *
     * @param fieldType target SeaTunnel type of the column
     * @param node non null node of that column
     * @return the converted value, or {@link #NOT_CONVERTED} to fall back to the string conversion
     */
    private Object convertNodeValue(SeaTunnelDataType<?> fieldType, JsonNode node) {
        if (BOOLEAN_TYPE.equals(fieldType)) {
            return node.isBoolean() ? node.booleanValue() : NOT_CONVERTED;
        }
        if (INT_TYPE.equals(fieldType)) {
            return node.isIntegralNumber() && node.canConvertToInt()
                    ? node.intValue()
                    : NOT_CONVERTED;
        }
        if (LONG_TYPE.equals(fieldType)) {
            return node.isIntegralNumber() && node.canConvertToLong()
                    ? node.longValue()
                    : NOT_CONVERTED;
        }
        if (DOUBLE_TYPE.equals(fieldType)) {
            return node.isDouble() || node.isIntegralNumber() ? node.doubleValue() : NOT_CONVERTED;
        }
        if (FLOAT_TYPE.equals(fieldType)) {
            return node.isFloat() || node.isIntegralNumber() ? node.floatValue() : NOT_CONVERTED;
        }
        if (SHORT_TYPE.equals(fieldType)) {
            if (node.isIntegralNumber()
                    && node.canConvertToInt()
                    && node.intValue() >= Short.MIN_VALUE
                    && node.intValue() <= Short.MAX_VALUE) {
                return (short) node.intValue();
            }
            return NOT_CONVERTED;
        }
        if (BYTE_TYPE.equals(fieldType)) {
            if (node.isIntegralNumber()
                    && node.canConvertToInt()
                    && node.intValue() >= Byte.MIN_VALUE
                    && node.intValue() <= Byte.MAX_VALUE) {
                return (byte) node.intValue();
            }
            return NOT_CONVERTED;
        }
        return NOT_CONVERTED;
    }

    private LocalDateTime parseDate(String fieldValue) {
        // handle strings of timestamp type
        if (isLongLiteral(fieldValue)) {
            try {
                long ts = Long.parseLong(fieldValue);
                return LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), ZoneId.systemDefault());
            } catch (NumberFormatException e) {
                // a numeric value too large for a long, fall through to the date formats
            }
        }
        String formatDate = fieldValue.replace("T", " ").replace("Z", "");
        if (fieldValue.length() == "yyyyMMdd".length()
                || fieldValue.length() == "yyyy-MM-dd".length()) {
            formatDate = fieldValue + " 00:00:00";
        }
        DateTimeFormatter dateTimeFormatter = dateTimeFormatterMap.get(formatDate.length());
        if (dateTimeFormatter == null) {
            throw new ElasticsearchConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION, "unsupported date format");
        }
        return LocalDateTime.parse(formatDate, dateTimeFormatter);
    }

    /**
     * Tells whether a value is the decimal form {@link Long#parseLong} accepts, so that a date
     * literal does not have to raise and swallow a {@link NumberFormatException} to be rejected.
     *
     * <p>The grammar has to stay exactly the one of {@code Long.parseLong}: an optional sign
     * followed by decimal digits of any length, where a digit is anything {@link
     * Character#digit(char, int)} maps to base ten. Leading zeros are therefore valid even when the
     * value is longer than a long can hold, and a numeric value that does not fit falls through to
     * the date formats as before. A date literal stops at its first separator, so it is still
     * rejected without raising an exception.
     *
     * @param value value of the date column
     * @return true when the value can be handed to {@link Long#parseLong}
     */
    private static boolean isLongLiteral(String value) {
        int length = value.length();
        if (length == 0) {
            return false;
        }
        int firstDigit = value.charAt(0) == '-' || value.charAt(0) == '+' ? 1 : 0;
        if (firstDigit == length) {
            return false;
        }
        for (int i = firstDigit; i < length; i++) {
            if (Character.digit(value.charAt(i), 10) < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Resolves a document field through the path segments pre-split by the constructor.
     *
     * @param collect document of one search hit
     * @param path path segments of the field
     * @return the value at the path, or {@code null} when a segment is missing. A value that is not
     *     an object cannot be traversed further, so it is returned as the intermediate value and
     *     the remaining segments are ignored, as the earlier per-lookup split also did.
     */
    Object recursiveGet(Map<String, Object> collect, String[] path) {
        if (path.length == 0) {
            // A name made only of dots keeps the pre-split array empty: the field is not present.
            return null;
        }
        Object value = collect.get(path[0]);
        for (int i = 1; i < path.length && value instanceof ObjectNode; i++) {
            value = ((ObjectNode) value).get(path[i]);
        }
        return value;
    }
}
