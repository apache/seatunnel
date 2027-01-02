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

package org.apache.seatunnel.connectors.seatunnel.convex;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.BooleanNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.DoubleNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.NullNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.TextNode;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.convex.ConvexSinkOptions.Mode;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.temporal.TemporalAccessor;
import java.util.Base64;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Encodes a SeaTunnel row as a native Convex write record without numeric coercion.
 *
 * <p>Provider integer and binary wrappers preserve the declared input type on the wire.
 */
final class ConvexDocument {
    private static final int MAX_WIRE_BYTES = 1024 * 1024;

    private final ConvexSinkOptions options;
    private final SeaTunnelRowType schema;

    ConvexDocument(ConvexSinkOptions options, SeaTunnelRowType schema) {
        this.options = options;
        this.schema = schema;
    }

    /**
     * Validates input structure before creating a connection or changing provider state.
     *
     * <p>Key paths are checked against the input type before any provider request.
     */
    static void validate(SeaTunnelRowType schema, ConvexSinkOptions options) {
        validateType(schema, 0);
        if (options.mode != Mode.APPEND_DEDUP
                        && schema.indexOf(ConvexSinkOptions.EVENT_ID, false) >= 0
                || options.mode == Mode.OVERWRITE
                        && schema.indexOf(ConvexSinkOptions.GENERATION, false) >= 0) {
            throw ConvexConnection.invalid(
                    "schema", "input conflicts with a reserved writer field");
        }
        if (options.mode == Mode.APPEND_DEDUP) {
            options.keys.forEach(key -> validatePath(schema, key));
        } else if (options.appendId != null) {
            validatePath(schema, options.appendId);
        }
    }

    private static void validateType(SeaTunnelDataType<?> type, int depth) {
        if (depth > 16) {
            throw ConvexConnection.invalid("schema", "Convex nesting limit exceeded");
        }
        switch (type.getSqlType()) {
            case ROW:
                SeaTunnelRowType row = (SeaTunnelRowType) type;
                Set<String> names = new HashSet<>();
                if (row.getTotalFields() > 1024) {
                    throw ConvexConnection.invalid("schema", "too many document fields");
                }
                for (int i = 0; i < row.getTotalFields(); i++) {
                    String name = row.getFieldName(i);
                    if (!field(name) || !names.add(name)) {
                        throw ConvexConnection.invalid(
                                "schema", "invalid or duplicate document field");
                    }
                    validateType(row.getFieldType(i), depth + 1);
                }
                return;
            case MAP:
                MapType<?, ?> map = (MapType<?, ?>) type;
                if (map.getKeyType().getSqlType() != SqlType.STRING) {
                    throw ConvexConnection.invalid("schema", "Convex maps require string keys");
                }
                validateType(map.getValueType(), depth + 1);
                return;
            case ARRAY:
                validateType(((ArrayType<?, ?>) type).getElementType(), depth + 1);
                return;
            case MULTIPLE_ROW:
            case BINARY_VECTOR:
            case FLOAT_VECTOR:
            case FLOAT16_VECTOR:
            case BFLOAT16_VECTOR:
            case SPARSE_FLOAT_VECTOR:
                throw ConvexConnection.invalid("schema", "unsupported Convex input type");
            default:
        }
    }

    private static void validatePath(SeaTunnelDataType<?> type, String path) {
        SeaTunnelDataType<?> next = type;
        for (String part : parts(path)) {
            if (next instanceof SeaTunnelRowType) {
                SeaTunnelRowType row = (SeaTunnelRowType) next;
                int index = row.indexOf(part, false);
                if (index < 0) {
                    throw ConvexConnection.invalid(
                            "key", "configured key path is absent from the input schema");
                }
                next = row.getFieldType(index);
            } else if (next instanceof MapType) {
                next = ((MapType<?, ?>) next).getValueType();
            } else {
                throw ConvexConnection.invalid("key", "configured key traverses a scalar value");
            }
        }
        if (next.getSqlType() == SqlType.ROW
                || next.getSqlType() == SqlType.MAP
                || next.getSqlType() == SqlType.ARRAY
                || next.getSqlType() == SqlType.NULL) {
            throw ConvexConnection.invalid("key", "configured key must be a non-null scalar");
        }
    }

    /**
     * Serializes and sizes a single mutation before it can enter the pending batch.
     *
     * <p>Rejecting an oversized value here keeps it out of the pending batch.
     */
    String encode(SeaTunnelRow row) throws ConvexReadException {
        RowKind kind = row.getRowKind();
        boolean delete = kind == RowKind.DELETE;
        if (kind != RowKind.INSERT
                && (options.mode != Mode.APPEND_DEDUP || kind != RowKind.UPDATE_AFTER && !delete)) {
            throw error("row kind requires an INSERT or an explicitly keyed update or delete");
        }
        if (row.getArity() != schema.getTotalFields()) {
            throw error("incoming row did not match its declared schema");
        }
        Budget budget = new Budget();
        ObjectNode document = delete ? ConvexJson.object() : object(row, schema, budget, 0);
        if (options.mode == Mode.APPEND_DEDUP) {
            for (String key : options.keys) {
                if (delete) {
                    JsonNode value = keyValue(row, schema, parts(key), 0, budget);
                    addKey(document, parts(key), value);
                }
                requireKey(lookup(document, key));
            }
        } else {
            String eventId;
            if (options.appendId == null) {
                eventId = UUID.randomUUID().toString();
            } else {
                JsonNode key = lookup(document, options.appendId);
                requireKey(key);
                String identity = ConvexJson.encode(key, "write document");
                // An older generation may not share and overwrite a later generation's event key.
                eventId =
                        ConvexConnection.digest(
                                (options.epoch == null ? "" : options.epoch + "\n") + identity);
            }
            document.put(ConvexSinkOptions.EVENT_ID, eventId);
            if (options.epoch != null) {
                document.putObject(ConvexSinkOptions.GENERATION)
                        .put("synced", options.epoch.doubleValue());
            }
        }
        String record =
                ConvexJson.encode(
                        ConvexJson.object()
                                .put("table", options.table)
                                .put("operation", delete ? "HardDelete" : "Upsert")
                                .set("row", document),
                        "write document");
        if (bytes(record) > MAX_WIRE_BYTES) {
            throw error("encoded document exceeds the connector's 1 MiB request limit");
        }
        return record;
    }

    /**
     * Resolves a delete key through rows and maps with the same native scalar encoding as an
     * upsert. Deletes need only the indexed fields, even if the other fields are absent.
     */
    private static JsonNode keyValue(
            Object parent, SeaTunnelDataType<?> type, String[] path, int index, Budget budget)
            throws ConvexReadException {
        if (index == path.length) {
            return value(parent, type, budget, index);
        }
        if (parent instanceof SeaTunnelRow && type instanceof SeaTunnelRowType) {
            SeaTunnelRowType row = (SeaTunnelRowType) type;
            int field = row.indexOf(path[index], false);
            SeaTunnelRow input = (SeaTunnelRow) parent;
            if (field >= 0 && field < input.getArity()) {
                return keyValue(
                        input.getField(field), row.getFieldType(field), path, index + 1, budget);
            }
        } else if (parent instanceof Map && type instanceof MapType) {
            return keyValue(
                    ((Map<?, ?>) parent).get(path[index]),
                    ((MapType<?, ?>) type).getValueType(),
                    path,
                    index + 1,
                    budget);
        }
        throw error("primary-key field is missing");
    }

    private static void addKey(ObjectNode result, String[] path, JsonNode value) {
        ObjectNode parent = result;
        for (int i = 0; i < path.length - 1; i++) {
            JsonNode found = parent.get(path[i]);
            parent = found == null ? parent.putObject(path[i]) : (ObjectNode) found;
        }
        parent.set(path[path.length - 1], value);
    }

    private static String[] parts(String key) {
        return key.split("\\.");
    }

    private static JsonNode lookup(JsonNode document, String path) {
        JsonNode current = document;
        for (String field : parts(path)) {
            current = current.path(field);
        }
        return current;
    }

    private static void requireKey(JsonNode key) throws ConvexReadException {
        if (key.isMissingNode()
                || key.isNull()
                || key.isArray()
                || key.isObject() && !key.has("$integer") && !key.has("$bytes")) {
            throw error("primary-key or event-ID field is missing, null or not a supported scalar");
        }
    }

    private static ObjectNode object(
            SeaTunnelRow row, SeaTunnelRowType type, Budget budget, int depth)
            throws ConvexReadException {
        if (row.getArity() != type.getTotalFields()) {
            throw error("nested row differs from its declared schema");
        }
        ObjectNode result = ConvexJson.object();
        for (int i = 0; i < type.getTotalFields(); i++) {
            String field = type.getFieldName(i);
            budget.use(field.length() + 5);
            result.set(field, value(row.getField(i), type.getFieldType(i), budget, depth + 1));
        }
        return result;
    }

    private static JsonNode value(Object data, SeaTunnelDataType<?> type, Budget budget, int depth)
            throws ConvexReadException {
        budget.use(4);
        if (depth > 16) {
            throw error("document exceeds the Convex nesting limit");
        }
        if (data == null) {
            return NullNode.getInstance();
        }
        try {
            switch (type.getSqlType()) {
                case ROW:
                    return object((SeaTunnelRow) data, (SeaTunnelRowType) type, budget, depth);
                case ARRAY:
                    return array(data, ((ArrayType<?, ?>) type).getElementType(), budget, depth);
                case MAP:
                    return map(
                            (Map<?, ?>) data, ((MapType<?, ?>) type).getValueType(), budget, depth);
                case TINYINT:
                case SMALLINT:
                case INT:
                case BIGINT:
                    return bits("$integer", ((Number) data).longValue(), budget);
                case FLOAT:
                case DOUBLE:
                    double number = ((Number) data).doubleValue();
                    if (Double.isFinite(number)
                            && Double.doubleToRawLongBits(number) != Long.MIN_VALUE) {
                        return DoubleNode.valueOf(number);
                    }
                    return bits("$float", Double.doubleToRawLongBits(number), budget);
                case BYTES:
                    byte[] raw = (byte[]) data;
                    if (raw.length > MAX_WIRE_BYTES) {
                        throw error("binary value exceeds the document limit");
                    }
                    budget.use(24 + 4 * ((raw.length + 2) / 3));
                    return ConvexJson.object()
                            .put("$bytes", Base64.getEncoder().encodeToString(raw));
                case BOOLEAN:
                    return BooleanNode.valueOf((Boolean) data);
                case DECIMAL:
                    return string(((BigDecimal) data).toPlainString(), budget);
                case DATE:
                case TIME:
                case TIMESTAMP:
                case TIMESTAMP_TZ:
                    return string(((TemporalAccessor) data).toString(), budget);
                case STRING:
                    return string((String) data, budget);
                default:
                    throw error("value did not match a supported Convex type");
            }
        } catch (ClassCastException | IllegalArgumentException invalid) {
            throw error("value did not match its declared type");
        }
    }

    private static ArrayNode array(
            Object data, SeaTunnelDataType<?> elementType, Budget budget, int depth)
            throws ConvexReadException {
        int size = Array.getLength(data);
        if (size > 8192) {
            throw error("array exceeds the Convex element limit");
        }
        ArrayNode array = ConvexJson.array();
        for (int index = 0; index < size; index++) {
            array.add(value(Array.get(data, index), elementType, budget, depth + 1));
        }
        return array;
    }

    private static ObjectNode map(
            Map<?, ?> data, SeaTunnelDataType<?> type, Budget budget, int depth)
            throws ConvexReadException {
        if (data.size() > 1024) {
            throw error("map exceeds the Convex object field limit");
        }
        ObjectNode result = ConvexJson.object();
        for (Map.Entry<?, ?> entry : data.entrySet()) {
            if (!(entry.getKey() instanceof String) || !field((String) entry.getKey())) {
                throw error("map contains an invalid Convex field");
            }
            String field = (String) entry.getKey();
            budget.use(field.length() + 5);
            result.set(field, value(entry.getValue(), type, budget, depth + 1));
        }
        return result;
    }

    private static ObjectNode bits(String name, long value, Budget budget)
            throws ConvexReadException {
        budget.use(36);
        byte[] littleEndian =
                ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
        return ConvexJson.object().put(name, Base64.getEncoder().encodeToString(littleEndian));
    }

    private static TextNode string(String value, Budget budget) throws ConvexReadException {
        if (value.length() > MAX_WIRE_BYTES
                || !StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw error("string exceeds the document limit or contains invalid Unicode");
        }
        budget.use(bytes(value));
        return TextNode.valueOf(value);
    }

    private static boolean field(String field) {
        if (field == null || field.length() > 128 || field.isEmpty()) {
            return false;
        }
        char first = field.charAt(0);
        return first != '_'
                && first != '$'
                && field.chars().allMatch(character -> character >= 32 && character <= 126);
    }

    static int bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    private static ConvexReadException error(String message) {
        return new ConvexReadException("write document", message);
    }

    /**
     * Prevents conversion of a large nested input from reaching unbounded allocation.
     *
     * <p>The budget is charged while visiting input values before allocating their JSON.
     */
    private static final class Budget {
        private int remaining = MAX_WIRE_BYTES;

        void use(int size) throws ConvexReadException {
            remaining -= size;
            if (remaining < 0) {
                throw error("document exceeds the connector's 1 MiB request limit");
            }
        }
    }
}
