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
package org.apache.seatunnel.connectors.seatunnel.databrickslakehouse;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;

import java.io.Serializable;
import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Converts SeaTunnel catalog rows to a typed Databricks stage representation.
 *
 * <p>Schema expressions use verified identifiers and native SQL types. Typed decoding at the
 * warehouse preserves values independently of JSON type inference.
 */
final class LakehouseSchema implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final int MAX_FIELDS = 256;
    private static final int MAX_DEPTH = 12;
    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;
    private static final DateTimeFormatter WALL =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS", Locale.ROOT);
    private static final DateTimeFormatter UTC =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSSXXX", Locale.ROOT);

    private final SeaTunnelRowType input;
    final List<String> columns;
    final List<String> types;
    final List<String> keyNames;
    final List<Integer> keyPositions;
    final String ddl;
    final String scopeLayout;
    private final int operationIndex;
    private final int byteLimit;

    LakehouseSchema(LakehouseConfig config, SeaTunnelRowType input) {
        if (input == null) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse requires an input table schema");
        }
        validateNames(input);
        this.input = input;
        this.byteLimit = config.bytes;
        operationIndex =
                config.operationColumn == null ? -1 : requireField(input, config.operationColumn);
        if (operationIndex != -1
                && input.getFieldType(operationIndex).getSqlType() != SqlType.STRING) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse operation_column must be STRING");
        }

        List<String> fieldNames = new ArrayList<>();
        List<String> fieldTypes = new ArrayList<>();
        List<String> sourceTypes = new ArrayList<>();
        for (int i = 0; i < input.getTotalFields(); ++i) {
            if (i != operationIndex) {
                fieldNames.add(input.getFieldName(i));
                fieldTypes.add(sqlType(input.getFieldType(i), 0, false));
                sourceTypes.add(sqlType(input.getFieldType(i), 0, true));
            }
        }
        if (fieldNames.isEmpty()) {
            throw new IllegalArgumentException("Databricks Lakehouse requires a writable field");
        }
        columns = List.copyOf(fieldNames);
        types = List.copyOf(fieldTypes);
        keyNames = config.keys;
        List<Integer> positions = new ArrayList<>();
        for (String key : keyNames) {
            int position = requireField(input, key);
            if (position == operationIndex || !keyType(input.getFieldType(position).getSqlType())) {
                throw new IllegalArgumentException(
                        "Databricks Lakehouse primary_keys must be comparable typed columns");
            }
            positions.add(position);
        }
        keyPositions = List.copyOf(positions);
        for (String partition : config.partitions) {
            int field = requireField(input, partition);
            if (field == operationIndex || !keyType(input.getFieldType(field).getSqlType())) {
                throw new IllegalArgumentException(
                        "Databricks Lakehouse partition_by must contain scalar input columns");
            }
        }
        List<String> definition = new ArrayList<>();
        List<String> logicalTypes = new ArrayList<>();
        for (int i = 0; i < columns.size(); ++i) {
            definition.add(LakehouseConfig.quote(columns.get(i)) + " " + types.get(i));
            logicalTypes.add(LakehouseConfig.quote(columns.get(i)) + " " + sourceTypes.get(i));
        }
        ddl = String.join(", ", definition);
        scopeLayout = String.join(", ", logicalTypes);
        if (ddl.length() > 32768 || columns.size() * ddl.length() > 180000) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse input schema exceeds the SQL budget");
        }
    }

    boolean usesOperationColumn() {
        return operationIndex != -1;
    }

    /**
     * Selects the source's explicit action or its corresponding SeaTunnel row operation.
     *
     * <p>Update preimages are handled separately by the ordered writer.
     */
    Operation operation(SeaTunnelRow row) throws LakehouseException {
        checkArity(row, input);
        if (usesOperationColumn()) {
            Object action = row.getField(operationIndex);
            if (!(action instanceof String)) {
                throw new LakehouseException("invalid operation_column value");
            }
            try {
                return Operation.valueOf((String) action);
            } catch (IllegalArgumentException ex) {
                throw new LakehouseException("invalid operation_column value");
            }
        }
        RowKind kind = row.getRowKind();
        if (kind == RowKind.INSERT) {
            return Operation.INSERT;
        }
        if (kind == RowKind.UPDATE_AFTER) {
            return Operation.UPDATE;
        }
        if (kind == RowKind.DELETE) {
            return Operation.DELETE;
        }
        throw new LakehouseException("unsupported unmatched CDC row kind");
    }

    String key(SeaTunnelRow row) throws LakehouseException {
        checkArity(row, input);
        ArrayNode key = JSON.arrayNode();
        Budget budget = new Budget(byteLimit);
        for (int i : keyPositions) {
            Object value = row.getField(i);
            if (value == null) {
                throw new LakehouseException("null primary key in CDC row");
            }
            key.add(value(value, input.getFieldType(i), budget));
        }
        return LakehouseConfig.hash(key.toString());
    }

    /**
     * Frames a row as one UTF-8 JSON line with a lossless typed payload.
     *
     * <p>A delete stages its key columns and omits non-key row values from validation.
     */
    byte[] encode(SeaTunnelRow row, Operation operation) throws LakehouseException {
        checkArity(row, input);
        ObjectNode payload = JSON.objectNode();
        Budget budget = new Budget(byteLimit);
        for (int i = 0; i < input.getTotalFields(); ++i) {
            if (i != operationIndex) {
                String name = input.getFieldName(i);
                Object element =
                        operation == Operation.DELETE && !keyPositions.contains(i)
                                ? null
                                : row.getField(i);
                budget.take(name.length() + 4);
                payload.set(name, value(element, input.getFieldType(i), budget));
            }
        }
        ObjectNode frame =
                JSON.objectNode()
                        .put("row_payload", payload.toString())
                        .put("row_operation", operation.name());
        return (frame + "\n").getBytes(StandardCharsets.UTF_8);
    }

    private static JsonNode value(Object value, SeaTunnelDataType<?> type, Budget budget)
            throws LakehouseException {
        budget.take(4);
        if (value == null) {
            return JSON.nullNode();
        }
        if (type.getSqlType() == SqlType.ARRAY
                ? !value.getClass().isArray()
                : !type.getTypeClass().isInstance(value)) {
            throw new LakehouseException(
                    "row value does not match declared " + type.getSqlType() + " type");
        }
        switch (type.getSqlType()) {
            case STRING:
            case TIME:
                String text = value.toString();
                budget.take(text.length());
                checkUnicode(text);
                return JSON.textNode(text);
            case BOOLEAN:
                return JSON.booleanNode((Boolean) value);
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
                return JSON.numberNode(((Number) value).longValue());
            case FLOAT:
                float single = (Float) value;
                if (!Float.isFinite(single)) {
                    throw new LakehouseException("non-finite FLOAT");
                }
                return JSON.numberNode(single);
            case DOUBLE:
                double floating = (Double) value;
                if (!Double.isFinite(floating)) {
                    throw new LakehouseException("non-finite DOUBLE");
                }
                return JSON.numberNode(floating);
            case DECIMAL:
                return decimal((BigDecimal) value, (DecimalType) type);
            case BYTES:
                byte[] bytes = (byte[]) value;
                budget.take(bytes.length);
                return JSON.binaryNode(bytes);
            case DATE:
                LocalDate date = (LocalDate) value;
                checkYear(date.getYear());
                return JSON.textNode(date.toString());
            case TIMESTAMP:
                LocalDateTime wall = (LocalDateTime) value;
                checkTimestamp(wall.getYear(), wall.getNano());
                return JSON.textNode(WALL.format(wall));
            case TIMESTAMP_TZ:
                OffsetDateTime utc = ((OffsetDateTime) value).withOffsetSameInstant(ZoneOffset.UTC);
                checkTimestamp(utc.getYear(), utc.getNano());
                return JSON.textNode(UTC.format(utc));
            case ARRAY:
                return array(value, (ArrayType<?, ?>) type, budget);
            case MAP:
                return map((Map<?, ?>) value, (MapType<?, ?>) type, budget);
            case ROW:
                return struct((SeaTunnelRow) value, (SeaTunnelRowType) type, budget);
            default:
                throw new LakehouseException("unsupported input type " + type.getSqlType());
        }
    }

    private static JsonNode decimal(BigDecimal value, DecimalType type) throws LakehouseException {
        try {
            BigDecimal exact = value.setScale(type.getScale(), RoundingMode.UNNECESSARY);
            if (exact.precision() > type.getPrecision()) {
                throw new LakehouseException("DECIMAL precision exceeds the declared type");
            }
            return JSON.numberNode(exact);
        } catch (ArithmeticException ex) {
            throw new LakehouseException("DECIMAL scale exceeds the declared type");
        }
    }

    private static ArrayNode array(Object array, ArrayType<?, ?> type, Budget budget)
            throws LakehouseException {
        int size = Array.getLength(array);
        budget.take(size);
        ArrayNode result = JSON.arrayNode();
        for (int i = 0; i < size; ++i) {
            result.add(value(Array.get(array, i), type.getElementType(), budget));
        }
        return result;
    }

    private static ObjectNode map(Map<?, ?> map, MapType<?, ?> type, Budget budget)
            throws LakehouseException {
        budget.take(map.size());
        Map<String, Object> entries = new TreeMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String)) {
                throw new LakehouseException("MAP keys must be strings");
            }
            String key = (String) entry.getKey();
            budget.take(key.length() + 4);
            checkUnicode(key);
            entries.put(key, entry.getValue());
        }
        ObjectNode result = JSON.objectNode();
        for (Map.Entry<String, Object> entry : entries.entrySet()) {
            result.set(entry.getKey(), value(entry.getValue(), type.getValueType(), budget));
        }
        return result;
    }

    private static ObjectNode struct(SeaTunnelRow row, SeaTunnelRowType type, Budget budget)
            throws LakehouseException {
        checkArity(row, type);
        ObjectNode result = JSON.objectNode();
        for (int i = 0; i < type.getTotalFields(); ++i) {
            String name = type.getFieldName(i);
            budget.take(name.length() + 4);
            result.set(name, value(row.getField(i), type.getFieldType(i), budget));
        }
        return result;
    }

    private static void checkUnicode(String text) throws LakehouseException {
        if (text.codePoints().anyMatch(c -> c >= 0xd800 && c <= 0xdfff)) {
            throw new LakehouseException("input text contains invalid Unicode");
        }
    }

    private static void checkTimestamp(int year, int nanos) throws LakehouseException {
        checkYear(year);
        if (nanos % 1000 != 0) {
            throw new LakehouseException("timestamp exceeds Databricks microsecond precision");
        }
    }

    private static void checkYear(int year) throws LakehouseException {
        if (year < 1 || year > 9999) {
            throw new LakehouseException("date or timestamp year is outside the supported range");
        }
    }

    private static void checkArity(SeaTunnelRow row, SeaTunnelRowType schema)
            throws LakehouseException {
        if (row == null || row.getArity() != schema.getTotalFields()) {
            throw new LakehouseException("row arity does not match the input schema");
        }
    }

    private static void validateNames(SeaTunnelRowType schema) {
        Set<String> unique = new HashSet<>();
        if (schema.getTotalFields() == 0 || schema.getTotalFields() > MAX_FIELDS) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse input field count is unsupported");
        }
        for (String name : schema.getFieldNames()) {
            if (!LakehouseConfig.validColumn(name)
                    || LakehouseSql.INTERNAL_OPERATION.equalsIgnoreCase(name)
                    || !unique.add(name.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                        "Databricks Lakehouse invalid or duplicate input field name");
            }
        }
    }

    private static int requireField(SeaTunnelRowType input, String name) {
        int position = input.indexOf(name, false);
        if (position < 0) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse configured column does not exist in the input");
        }
        return position;
    }

    private static boolean keyType(SqlType type) {
        return type == SqlType.STRING
                || type == SqlType.BOOLEAN
                || type == SqlType.TINYINT
                || type == SqlType.SMALLINT
                || type == SqlType.INT
                || type == SqlType.BIGINT
                || type == SqlType.DATE
                || type == SqlType.TIME
                || type == SqlType.TIMESTAMP
                || type == SqlType.TIMESTAMP_TZ
                || type == SqlType.DECIMAL;
    }

    private static String sqlType(SeaTunnelDataType<?> type, int depth, boolean originalTime) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException(
                    "Databricks Lakehouse input schema is nested too deeply");
        }
        switch (type.getSqlType()) {
            case TIME:
                return originalTime ? "TIME" : "STRING";
            case TIMESTAMP:
                return "TIMESTAMP_NTZ";
            case TIMESTAMP_TZ:
                return "TIMESTAMP";
            case BYTES:
                return "BINARY";
            case DECIMAL:
                DecimalType decimal = (DecimalType) type;
                if (decimal.getPrecision() < 1
                        || decimal.getPrecision() > 38
                        || decimal.getScale() < 0
                        || decimal.getScale() > decimal.getPrecision()) {
                    throw new IllegalArgumentException(
                            "Databricks Lakehouse DECIMAL precision or scale is unsupported");
                }
                return "DECIMAL(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
            case ARRAY:
                return "ARRAY<"
                        + sqlType(
                                ((ArrayType<?, ?>) type).getElementType(), depth + 1, originalTime)
                        + ">";
            case MAP:
                MapType<?, ?> map = (MapType<?, ?>) type;
                if (map.getKeyType().getSqlType() != SqlType.STRING) {
                    throw new IllegalArgumentException(
                            "Databricks Lakehouse requires STRING map keys");
                }
                return "MAP<STRING," + sqlType(map.getValueType(), depth + 1, originalTime) + ">";
            case ROW:
                SeaTunnelRowType row = (SeaTunnelRowType) type;
                validateNames(row);
                List<String> fields = new ArrayList<>();
                for (int i = 0; i < row.getTotalFields(); ++i) {
                    fields.add(
                            LakehouseConfig.quote(row.getFieldName(i))
                                    + ":"
                                    + sqlType(row.getFieldType(i), depth + 1, originalTime));
                }
                return fields.stream().collect(Collectors.joining(",", "STRUCT<", ">"));
            case STRING:
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DATE:
                return type.getSqlType().name();
            default:
                throw new IllegalArgumentException(
                        "Databricks Lakehouse unsupported input type: " + type.getSqlType());
        }
    }

    /**
     * Names the distinct CDC actions supported by the generated Delta MERGE.
     *
     * <p>UPSERT can be selected by the operation column.
     */
    enum Operation {
        INSERT,
        UPDATE,
        UPSERT,
        DELETE
    }

    /**
     * Limits the amount of input a single row can allocate during JSON conversion.
     *
     * <p>The writer additionally checks the exact serialized byte length before buffering.
     */
    private static final class Budget {
        private int remaining;

        Budget(int remaining) {
            this.remaining = remaining;
        }

        void take(int needed) throws LakehouseException {
            if (needed < 0 || needed > remaining) {
                throw new LakehouseException("row exceeds batch_bytes");
            }
            remaining -= needed;
        }
    }
}
