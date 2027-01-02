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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonParser;
import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonToken;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.serialization.DeserializationSchema;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.CompositeType;
import org.apache.seatunnel.api.table.type.MetadataUtil;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;
import org.apache.seatunnel.format.json.debezium.DebeziumRowConverter.TimestampSchema;

import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;

import static java.lang.String.format;

public class DebeziumJsonDeserializationSchema implements DeserializationSchema<SeaTunnelRow> {
    private static final long serialVersionUID = 1L;

    private static final String OP_KEY = "op";
    private static final String OP_READ = "r"; // snapshot read
    private static final String OP_CREATE = "c"; // insert
    private static final String OP_UPDATE = "u"; // update
    private static final String OP_DELETE = "d"; // delete
    public static final String DATA_PAYLOAD = "payload";
    private static final String DATA_BEFORE = "before";
    private static final String DATA_AFTER = "after";
    private static final String DATA_TS = "ts_ms";

    private static final String REPLICA_IDENTITY_EXCEPTION =
            "The \"before\" field of %s operation is null, "
                    + "if you are using Debezium Postgres Connector, "
                    + "please check the Postgres table has been set REPLICA IDENTITY to FULL level.";

    public static final String FORMAT = "Debezium";

    private final SeaTunnelRowType rowType;

    private final JsonDeserializationSchema jsonDeserializer;

    private final DebeziumRowConverter debeziumRowConverter;

    private final boolean ignoreParseErrors;

    private final boolean debeziumEnabledSchema;

    /** Projections without timestamps can skip the entire schema, including cache lookups. */
    private final boolean skipSchema;

    /** Keep the two most recent schemas so interleaved versions can reuse their timestamp units. */
    private transient CachedSchema lastSchema;

    private transient CachedSchema previousSchema;

    private final TablePath tablePath;

    /** Cached {@link TablePath#toString()} to avoid rebuilding the table id on every row. */
    private final String tableId;

    public DebeziumJsonDeserializationSchema(CatalogTable catalogTable, boolean ignoreParseErrors) {
        this(catalogTable, ignoreParseErrors, false);
    }

    public DebeziumJsonDeserializationSchema(
            CatalogTable catalogTable, boolean ignoreParseErrors, boolean debeziumEnabledSchema) {
        this.rowType = catalogTable.getSeaTunnelRowType();
        this.ignoreParseErrors = ignoreParseErrors;
        this.jsonDeserializer =
                new JsonDeserializationSchema(catalogTable, false, ignoreParseErrors);
        this.debeziumRowConverter = new DebeziumRowConverter(rowType);
        this.debeziumEnabledSchema = debeziumEnabledSchema;
        this.skipSchema = !hasTimestamp(rowType);
        this.tablePath = Optional.of(catalogTable).map(CatalogTable::getTablePath).orElse(null);
        this.tableId = tablePath != null ? tablePath.toString() : null;
    }

    /** Skip the envelope schema entirely when no timestamp column needs its logical type. */
    private static boolean hasTimestamp(SeaTunnelDataType<?> type) {
        if (type instanceof ArrayType) {
            return hasTimestamp(((ArrayType<?, ?>) type).getElementType());
        }
        if (type instanceof CompositeType) {
            return ((CompositeType<?>) type)
                    .getChildren().stream()
                            .anyMatch(DebeziumJsonDeserializationSchema::hasTimestamp);
        }
        return type.getSqlType() == SqlType.TIMESTAMP;
    }

    @Override
    public SeaTunnelRow deserialize(byte[] message) throws IOException {
        throw new UnsupportedOperationException(
                "Please invoke DeserializationSchema#deserialize(byte[], Collector<SeaTunnelRow>) instead.");
    }

    @Override
    public void deserialize(byte[] message, Collector<SeaTunnelRow> out) {
        deserializeMessage(message, out, tablePath);
    }

    public void deserializeMessage(
            byte[] message, Collector<SeaTunnelRow> out, TablePath tablePath) {
        if (message == null || message.length == 0) {
            // skip tombstone messages
            return;
        }

        try {
            readDebeziumMessage(message, out, tablePath);
        } catch (Exception e) {
            // a big try catch to protect the processing.
            if (!ignoreParseErrors) {
                throw CommonError.jsonOperationError(FORMAT, new String(message), e);
            }
        }
    }

    public void parsePayload(Collector<SeaTunnelRow> out, JsonNode payload) throws IOException {
        parsePayload(out, payload, null);
    }

    void parsePayload(Collector<SeaTunnelRow> out, JsonNode payload, JsonNode schema)
            throws IOException {
        parsePayload(
                out,
                tablePath,
                payload,
                skipSchema ? TimestampSchema.EMPTY : TimestampSchema.from(schema));
    }

    @Override
    public SeaTunnelDataType<SeaTunnelRow> getProducedType() {
        return this.rowType;
    }

    private void parsePayload(
            Collector<SeaTunnelRow> out,
            TablePath tablePath,
            JsonNode payload,
            TimestampSchema schema)
            throws IOException {
        String op = payload.get(OP_KEY).asText();
        JsonNode tsNode = payload.get(DATA_TS);
        String resolvedTableId = resolveTableId(tablePath);
        Long eventTime = tsNode != null ? tsNode.asLong() : null;

        switch (op) {
            case OP_CREATE:
            case OP_READ:
                SeaTunnelRow insert = debeziumRowConverter.parse(payload, schema, DATA_AFTER);
                insert.setRowKind(RowKind.INSERT);
                applyRowMeta(insert, resolvedTableId, eventTime);
                out.collect(insert);
                break;
            case OP_UPDATE:
                SeaTunnelRow before = debeziumRowConverter.parse(payload, schema, DATA_BEFORE);
                if (before == null) {
                    throw new IllegalStateException(
                            String.format(REPLICA_IDENTITY_EXCEPTION, "UPDATE"));
                }
                before.setRowKind(RowKind.UPDATE_BEFORE);
                applyRowMeta(before, resolvedTableId, eventTime);

                SeaTunnelRow after = debeziumRowConverter.parse(payload, schema, DATA_AFTER);
                after.setRowKind(RowKind.UPDATE_AFTER);
                applyRowMeta(after, resolvedTableId, eventTime);
                out.collect(before);
                out.collect(after);
                break;
            case OP_DELETE:
                SeaTunnelRow delete = debeziumRowConverter.parse(payload, schema, DATA_BEFORE);
                if (delete == null) {
                    throw new IllegalStateException(
                            String.format(REPLICA_IDENTITY_EXCEPTION, "DELETE"));
                }
                delete.setRowKind(RowKind.DELETE);
                applyRowMeta(delete, resolvedTableId, eventTime);
                out.collect(delete);
                break;
            default:
                throw new IllegalStateException(format("Unknown operation type '%s'.", op));
        }
    }

    /**
     * Resolves the table id string for the emitted row. Call sites normally pass {@link
     * #tablePath}; the identity check reuses the cached {@link #tableId}, while the fallback covers
     * the public {@link #deserializeMessage(byte[], Collector, TablePath)} contract if a different
     * path is supplied.
     */
    private String resolveTableId(TablePath tablePath) {
        if (tablePath == null) {
            return null;
        }
        if (tablePath == this.tablePath) {
            return tableId;
        }
        return tablePath.toString();
    }

    /** Applies table id and optional event-time metadata to a newly parsed row. */
    private static void applyRowMeta(SeaTunnelRow row, String tableId, Long eventTime) {
        if (tableId != null) {
            row.setTableId(tableId);
        }
        if (eventTime != null) {
            MetadataUtil.setEventTime(row, eventTime);
        }
    }

    /**
     * Read the schema and payload in either order, skipping unused payload fields such as {@code
     * source} and {@code transaction}.
     */
    private void readDebeziumMessage(
            byte[] message, Collector<SeaTunnelRow> out, TablePath tablePath) throws IOException {
        ObjectMapper objectMapper = jsonDeserializer.getObjectMapper();
        TimestampSchema schema = TimestampSchema.EMPTY;
        JsonNode payload = null;
        try (JsonParser parser = objectMapper.getFactory().createParser(message)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                throw new IOException("Expected START_OBJECT for Debezium JSON message");
            }
            if (debeziumEnabledSchema) {
                while (parser.nextToken() != JsonToken.END_OBJECT) {
                    String fieldName = parser.currentName();
                    parser.nextToken();
                    if (DATA_PAYLOAD.equals(fieldName)) {
                        payload = readPayloadFields(objectMapper, parser);
                    } else if (!skipSchema && "schema".equals(fieldName)) {
                        schema = readTimestampSchema(message, parser, objectMapper);
                    } else {
                        parser.skipChildren();
                    }
                }
                if (payload == null) {
                    throw new IOException("Missing payload field in schema-included Debezium JSON");
                }
            } else {
                payload = readPayloadFields(objectMapper, parser);
            }
        }
        parsePayload(out, tablePath, payload, schema);
    }

    /**
     * Compare the complete schema object before building a tree. Its closing brace makes the cached
     * byte sequence self-delimiting, regardless of the payload's order or length.
     */
    private TimestampSchema readTimestampSchema(
            byte[] message, JsonParser parser, ObjectMapper mapper) throws IOException {
        if (parser.currentToken() != JsonToken.START_OBJECT) {
            parser.skipChildren();
            return TimestampSchema.EMPTY;
        }
        int start = (int) parser.currentTokenLocation().getByteOffset();
        // Character-based parsers (e.g. UTF-16) do not expose byte offsets.
        if (start < 0 || message[start] != '{') {
            return TimestampSchema.from(mapper.readTree(parser));
        }
        CachedSchema cached = lastSchema;
        if (cached != null && cached.matches(message, start)) {
            parser.skipChildren();
            return cached.timestamps;
        }
        CachedSchema next = previousSchema;
        if (next != null && next.matches(message, start)) {
            parser.skipChildren();
        } else {
            TimestampSchema timestamps = TimestampSchema.from(mapper.readTree(parser));
            int end = (int) parser.currentLocation().getByteOffset();
            next = new CachedSchema(Arrays.copyOfRange(message, start, end), timestamps);
        }
        previousSchema = cached;
        lastSchema = next;
        return next.timestamps;
    }

    /** Keep timestamp metadata and its exact schema bytes independent of the input buffer. */
    private static final class CachedSchema {
        private final byte[] bytes;
        private final TimestampSchema timestamps;

        private CachedSchema(byte[] bytes, TimestampSchema timestamps) {
            this.bytes = bytes;
            this.timestamps = timestamps;
        }

        private boolean matches(byte[] message, int start) {
            return bytes.length <= message.length - start
                    && Arrays.equals(bytes, 0, bytes.length, message, start, start + bytes.length);
        }
    }

    /**
     * Reads the current object value from {@code parser}, keeping only CDC payload fields and
     * skipping everything else (notably {@code source} and {@code transaction}).
     */
    private static JsonNode readPayloadFields(ObjectMapper objectMapper, JsonParser parser)
            throws IOException {
        if (parser.currentToken() != JsonToken.START_OBJECT) {
            throw new IOException("Expected START_OBJECT for Debezium payload");
        }
        ObjectNode payload = objectMapper.createObjectNode();
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            String fieldName = parser.currentName();
            parser.nextToken();
            if (DATA_BEFORE.equals(fieldName)
                    || DATA_AFTER.equals(fieldName)
                    || OP_KEY.equals(fieldName)
                    || DATA_TS.equals(fieldName)) {
                payload.set(fieldName, objectMapper.readTree(parser));
            } else {
                parser.skipChildren();
            }
        }
        return payload;
    }
}
