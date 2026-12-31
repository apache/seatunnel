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

package org.apache.seatunnel.connectors.seatunnel.typesense.serialize.source;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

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
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
     * Column kinds resolved once from the row type, so that a document does not run the whole type
     * comparison chain for every field.
     */
    private static final byte KIND_OTHER = 0;

    private static final byte KIND_STRING = 1;
    private static final byte KIND_BOOLEAN = 2;
    private static final byte KIND_BYTE = 3;
    private static final byte KIND_SHORT = 4;
    private static final byte KIND_INT = 5;
    private static final byte KIND_LONG = 6;
    private static final byte KIND_FLOAT = 7;
    private static final byte KIND_DOUBLE = 8;

    private final String[] fieldNames;

    private final SeaTunnelDataType<?>[] fieldTypes;

    private final byte[] columnKinds;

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
        this.fieldNames = rowTypeInfo.getFieldNames();
        this.fieldTypes = rowTypeInfo.getFieldTypes();
        this.columnKinds = new byte[fieldNames.length];
        for (int i = 0; i < columnKinds.length; i++) {
            columnKinds[i] = kindOf(fieldTypes[i]);
        }
    }

    private static byte kindOf(SeaTunnelDataType<?> fieldType) {
        if (STRING_TYPE.equals(fieldType)) {
            return KIND_STRING;
        } else if (BOOLEAN_TYPE.equals(fieldType)) {
            return KIND_BOOLEAN;
        } else if (BYTE_TYPE.equals(fieldType)) {
            return KIND_BYTE;
        } else if (SHORT_TYPE.equals(fieldType)) {
            return KIND_SHORT;
        } else if (INT_TYPE.equals(fieldType)) {
            return KIND_INT;
        } else if (LONG_TYPE.equals(fieldType)) {
            return KIND_LONG;
        } else if (FLOAT_TYPE.equals(fieldType)) {
            return KIND_FLOAT;
        } else if (DOUBLE_TYPE.equals(fieldType)) {
            return KIND_DOUBLE;
        }
        return KIND_OTHER;
    }

    @Override
    public SeaTunnelRow deserialize(TypesenseRecord rowRecord) {
        return convert(rowRecord);
    }

    SeaTunnelRow convert(TypesenseRecord rowRecord) {
        Object[] seaTunnelFields = new Object[columnKinds.length];
        String fieldName = null;
        Object value = null;
        SeaTunnelDataType seaTunnelDataType = null;
        Map<String, Object> doc = rowRecord.getDoc();
        try {
            for (int i = 0; i < columnKinds.length; i++) {
                fieldName = fieldNames[i];
                value = doc.get(fieldName);
                if (value != null) {
                    // seaTunnelDataType is the SeaTunnel type
                    seaTunnelDataType = fieldTypes[i];
                    seaTunnelFields[i] = convertField(i, value);
                }
            }
        } catch (Exception ex) {
            throw new TypesenseConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                    String.format(
                            "error fieldName=%s,fieldValue=%s,seaTunnelDataType=%s,rowRecord=%s",
                            fieldName, value, seaTunnelDataType, JsonUtils.toJsonString(rowRecord)),
                    ex);
        }
        return new SeaTunnelRow(seaTunnelFields);
    }

    /**
     * Converts one field, taking the direct path when the document already carries a value of the
     * target type and falling back to {@link #convertValue} for every other representation, so the
     * accepted values, the sentinel and the raised errors stay exactly the same.
     *
     * <p>A document of the Typesense client holds JSON scalars, so a numeric column is an {@link
     * Integer}, {@link Long}, {@link Double} or {@link Boolean} already instead of the string
     * {@link #convertValue} parses. The direct path avoids rendering each value to a string and
     * parsing it back. Integral widening to a long is exact and a narrowing is only taken when the
     * value fits; a long widened to a double rounds above 2^53 exactly as the original decimal
     * parse did, and a double narrowed to a float still goes through that decimal path, so the
     * accepted values and their precision are unchanged.
     *
     * @param fieldIndex index of the field in the row type
     * @param value non null value of the field
     * @return the converted value
     * @throws JsonProcessingException when the value cannot be converted
     */
    private Object convertField(int fieldIndex, Object value) throws JsonProcessingException {
        switch (columnKinds[fieldIndex]) {
            case KIND_STRING:
                return value instanceof String ? value : value.toString();
            case KIND_BOOLEAN:
                return value instanceof Boolean
                        ? value
                        : convertValue(fieldTypes[fieldIndex], value);
            case KIND_BYTE:
                if (value instanceof Byte) {
                    return value;
                } else if (value instanceof Integer) {
                    int number = (Integer) value;
                    if (number >= Byte.MIN_VALUE && number <= Byte.MAX_VALUE) {
                        return (byte) number;
                    }
                }
                return convertValue(fieldTypes[fieldIndex], value);
            case KIND_SHORT:
                if (value instanceof Short) {
                    return value;
                } else if (value instanceof Byte) {
                    return ((Byte) value).shortValue();
                } else if (value instanceof Integer) {
                    int number = (Integer) value;
                    if (number >= Short.MIN_VALUE && number <= Short.MAX_VALUE) {
                        return (short) number;
                    }
                }
                return convertValue(fieldTypes[fieldIndex], value);
            case KIND_INT:
                if (value instanceof Integer) {
                    return value;
                } else if (value instanceof Byte || value instanceof Short) {
                    return ((Number) value).intValue();
                } else if (value instanceof Long) {
                    long number = (Long) value;
                    if (number >= Integer.MIN_VALUE && number <= Integer.MAX_VALUE) {
                        return (int) number;
                    }
                }
                return convertValue(fieldTypes[fieldIndex], value);
            case KIND_LONG:
                if (value instanceof Long) {
                    return value;
                } else if (value instanceof Byte
                        || value instanceof Short
                        || value instanceof Integer) {
                    return ((Number) value).longValue();
                }
                return convertValue(fieldTypes[fieldIndex], value);
            case KIND_FLOAT:
                // Narrowing a double through its decimal form is not the same as a cast, so only a
                // value that already is a float takes the direct path.
                return value instanceof Float ? value : convertValue(fieldTypes[fieldIndex], value);
            case KIND_DOUBLE:
                if (value instanceof Double) {
                    return value;
                } else if (value instanceof Byte
                        || value instanceof Short
                        || value instanceof Integer
                        || value instanceof Long) {
                    return ((Number) value).doubleValue();
                }
                return convertValue(fieldTypes[fieldIndex], value);
            default:
                return convertValue(fieldTypes[fieldIndex], value);
        }
    }

    Object convertValue(SeaTunnelDataType<?> fieldType, Object fieldValue)
            throws JsonProcessingException {
        if (STRING_TYPE.equals(fieldType)) {
            return fieldValue.toString();
        } else {
            if (nullDefault.equals(fieldValue.toString())) {
                return null;
            }
            if (BOOLEAN_TYPE.equals(fieldType)) {
                return Boolean.parseBoolean(fieldValue.toString());
            } else if (BYTE_TYPE.equals(fieldType)) {
                return Byte.valueOf(fieldValue.toString());
            } else if (SHORT_TYPE.equals(fieldType)) {
                return Short.parseShort(fieldValue.toString());
            } else if (INT_TYPE.equals(fieldType)) {
                return Integer.parseInt(fieldValue.toString());
            } else if (LONG_TYPE.equals(fieldType)) {
                return Long.parseLong(fieldValue.toString());
            } else if (FLOAT_TYPE.equals(fieldType)) {
                return Float.parseFloat(fieldValue.toString());
            } else if (DOUBLE_TYPE.equals(fieldType)) {
                return Double.parseDouble(fieldValue.toString());
            } else if (LocalTimeType.LOCAL_DATE_TYPE.equals(fieldType)) {
                LocalDateTime localDateTime = parseDate(fieldValue.toString());
                return localDateTime.toLocalDate();
            } else if (LocalTimeType.LOCAL_TIME_TYPE.equals(fieldType)) {
                LocalDateTime localDateTime = parseDate(fieldValue.toString());
                return localDateTime.toLocalTime();
            } else if (LocalTimeType.LOCAL_DATE_TIME_TYPE.equals(fieldType)) {
                return parseDate(fieldValue.toString());
            } else if (fieldType instanceof DecimalType) {
                return new BigDecimal(fieldValue.toString());
            } else if (fieldType instanceof ArrayType) {
                ArrayType<?, ?> arrayType = (ArrayType<?, ?>) fieldType;
                SeaTunnelDataType<?> elementType = arrayType.getElementType();
                List<String> stringList = (List<String>) fieldValue;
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
                                fieldValue.toString(),
                                new TypeReference<HashMap<String, String>>() {});
                Map<Object, Object> convertMap = new HashMap<Object, Object>();
                for (Map.Entry<String, String> entry : stringMap.entrySet()) {
                    Object convertKey = convertValue(keyType, entry.getKey());
                    Object convertValue = convertValue(valueType, entry.getValue());
                    convertMap.put(convertKey, convertValue);
                }
                return convertMap;
            } else if (fieldType instanceof SeaTunnelRowType) {
                SeaTunnelRowType rowType = (SeaTunnelRowType) fieldType;
                Map<String, Object> collect = (Map<String, Object>) fieldValue;
                Object[] seaTunnelFields = new Object[rowType.getTotalFields()];
                for (int i = 0; i < rowType.getTotalFields(); i++) {
                    String fieldName = rowType.getFieldName(i);
                    SeaTunnelDataType<?> fieldDataType = rowType.getFieldType(i);
                    Object value = collect.get(fieldName);
                    if (value != null) {
                        seaTunnelFields[i] = convertValue(fieldDataType, value);
                    }
                }
                return new SeaTunnelRow(seaTunnelFields);
            } else if (fieldType instanceof PrimitiveByteArrayType) {
                return Base64.getDecoder().decode(fieldValue.toString());
            } else if (VOID_TYPE.equals(fieldType) || fieldType == null) {
                return null;
            } else {
                throw new TypesenseConnectorException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE,
                        "Unexpected value: " + fieldType);
            }
        }
    }

    private LocalDateTime parseDate(String fieldValue) {
        // handle strings of timestamp type
        if (isLongLiteral(fieldValue)) {
            try {
                long ts = Long.parseLong(fieldValue);
                return LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), ZoneId.systemDefault());
            } catch (NumberFormatException e) {
                // a decimal literal too large for a long falls through to the date formats
            }
        }
        String formatDate = fieldValue.replace("T", " ").replace("Z", "");
        if (fieldValue.length() == "yyyyMMdd".length()
                || fieldValue.length() == "yyyy-MM-dd".length()) {
            formatDate = fieldValue + " 00:00:00";
        }
        DateTimeFormatter dateTimeFormatter = dateTimeFormatterMap.get(formatDate.length());
        if (dateTimeFormatter == null) {
            throw new TypesenseConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION, "unsupported date format");
        }
        return LocalDateTime.parse(formatDate, dateTimeFormatter);
    }

    /**
     * Tells whether a value is the decimal form {@link Long#parseLong} accepts, so that a date
     * literal does not have to raise and swallow a {@link NumberFormatException} to be rejected.
     *
     * <p>The grammar matches {@code Long.parseLong}: an optional sign followed by decimal digits. A
     * date literal stops at its first separator, so it is still rejected without an exception, and
     * a numeric value that does not fit into a long still reaches the date formats below.
     *
     * @param value value of a date column
     * @return true when the value can be handed to {@link Long#parseLong}
     */
    private static boolean isLongLiteral(String value) {
        int length = value.length();
        int firstDigit = 0;
        if (length > 0 && (value.charAt(0) == '-' || value.charAt(0) == '+')) {
            firstDigit = 1;
        }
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

    Object recursiveGet(Map<String, Object> collect, String keyWithRecursive) {
        Object value = null;
        boolean isFirst = true;
        for (String key : keyWithRecursive.split("\\.")) {
            if (isFirst) {
                value = collect.get(key);
                isFirst = false;
            } else if (value instanceof ObjectNode) {
                value = ((ObjectNode) value).get(key);
            }
        }
        return value;
    }
}
