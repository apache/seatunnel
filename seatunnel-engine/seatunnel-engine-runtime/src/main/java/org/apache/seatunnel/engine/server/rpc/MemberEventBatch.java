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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventProcessor;
import org.apache.seatunnel.api.event.EventType;
import org.apache.seatunnel.api.event.StainTraceEvent;
import org.apache.seatunnel.api.sink.event.WriterCloseEvent;
import org.apache.seatunnel.api.source.event.EnumeratorCloseEvent;
import org.apache.seatunnel.api.source.event.EnumeratorOpenEvent;
import org.apache.seatunnel.api.source.event.MessageDelayedEvent;
import org.apache.seatunnel.api.source.event.ReaderCloseEvent;
import org.apache.seatunnel.api.source.event.ReaderOpenEvent;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.MetadataColumn;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.SeaTunnelDataTypeConvertorUtil;
import org.apache.seatunnel.api.table.catalog.VectorIndex;
import org.apache.seatunnel.api.table.schema.event.AlterColumnCommentEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableColumnsEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableCommentEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableNameEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.MultipleRowType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.engine.common.job.JobStateEvent;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonSerializationContext;
import com.google.gson.JsonSerializer;

import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Binds event names to known SeaTunnel types, without taking class names from a remote member. */
final class MemberEventBatch {
    private static final Gson CODEC =
            MemberObservabilityGateway.jsonCodec()
                    .registerTypeAdapter(Column.class, new ColumnCodec())
                    .registerTypeAdapter(ConstraintKey.class, new ConstraintCodec())
                    .registerTypeAdapter(AlterTableColumnEvent.class, new NestedChangeCodec())
                    .registerTypeHierarchyAdapter(SeaTunnelDataType.class, new TypeCodec())
                    .create();
    private final List<Entry> events = new ArrayList<>();

    static MemberEventBatch encode(List<Event> batch) {
        MemberEventBatch result = new MemberEventBatch();
        for (Event event : batch) {
            EventType type = event.getEventType();
            if (type(type) != event.getClass()) {
                throw new IllegalArgumentException("Unsupported event implementation for " + type);
            }
            Entry entry = new Entry();
            entry.type = type;
            entry.data = CODEC.toJsonTree(event);
            result.events.add(entry);
        }
        return result;
    }

    static void deliver(MemberEventBatch batch, EventProcessor processor) {
        List<Event> decoded = new ArrayList<>(batch.events.size());
        for (Entry entry : batch.events) {
            Event event = CODEC.fromJson(entry.data, type(entry.type));
            if (event == null || event.getEventType() != entry.type) {
                throw new IllegalArgumentException("Event type mismatch");
            }
            decoded.add(event);
        }
        decoded.forEach(processor::process);
    }

    private static Class<? extends Event> type(EventType kind) {
        switch (kind) {
            case SCHEMA_CHANGE_ADD_COLUMN:
                return AlterTableAddColumnEvent.class;
            case SCHEMA_CHANGE_DROP_COLUMN:
                return AlterTableDropColumnEvent.class;
            case SCHEMA_CHANGE_MODIFY_COLUMN:
                return AlterTableModifyColumnEvent.class;
            case SCHEMA_CHANGE_CHANGE_COLUMN:
                return AlterTableChangeColumnEvent.class;
            case SCHEMA_CHANGE_UPDATE_COLUMNS:
                return AlterTableColumnsEvent.class;
            case SCHEMA_CHANGE_RENAME_TABLE:
                return AlterTableNameEvent.class;
            case SCHEMA_CHANGE_ALTER_TABLE_COMMENT:
                return AlterTableCommentEvent.class;
            case SCHEMA_CHANGE_ALTER_COLUMN_COMMENT:
                return AlterColumnCommentEvent.class;
            case SCHEMA_CHANGE_RESTORE:
                return RestoreTableSchemaEvent.class;
            case LIFECYCLE_ENUMERATOR_OPEN:
                return EnumeratorOpenEvent.class;
            case LIFECYCLE_ENUMERATOR_CLOSE:
                return EnumeratorCloseEvent.class;
            case LIFECYCLE_READER_OPEN:
                return ReaderOpenEvent.class;
            case LIFECYCLE_READER_CLOSE:
                return ReaderCloseEvent.class;
            case LIFECYCLE_WRITER_CLOSE:
                return WriterCloseEvent.class;
            case READER_MESSAGE_DELAYED:
                return MessageDelayedEvent.class;
            case JOB_STATUS:
                return JobStateEvent.class;
            case STAIN_TRACE:
                return StainTraceEvent.class;
            default:
                throw new IllegalArgumentException("Unsupported member event " + kind);
        }
    }

    private static final class Entry {
        EventType type;
        JsonElement data;
    }

    private static final class TypeCodec
            implements JsonSerializer<SeaTunnelDataType<?>>,
                    JsonDeserializer<SeaTunnelDataType<?>> {
        @Override
        public JsonElement serialize(
                SeaTunnelDataType<?> value, Type type, JsonSerializationContext codec) {
            JsonObject result = new JsonObject();
            result.addProperty("sqlType", value.getSqlType().name());
            switch (value.getSqlType()) {
                case ROW:
                    SeaTunnelRowType row = (SeaTunnelRowType) value;
                    result.add("names", codec.serialize(row.getFieldNames()));
                    result.add("types", codec.serialize(row.getFieldTypes()));
                    break;
                case MULTIPLE_ROW:
                    JsonObject tables = new JsonObject();
                    for (Map.Entry<String, SeaTunnelRowType> entry : (MultipleRowType) value) {
                        tables.add(entry.getKey(), codec.serialize(entry.getValue()));
                    }
                    result.add("tables", tables);
                    break;
                case ARRAY:
                    result.add(
                            "element", codec.serialize(((ArrayType<?, ?>) value).getElementType()));
                    result.addProperty("decimalArray", value instanceof DecimalArrayType);
                    result.addProperty(
                            "legacyTimeArray", value.getTypeClass() == LocalTimeType[].class);
                    break;
                case MAP:
                    MapType<?, ?> map = (MapType<?, ?>) value;
                    result.add("key", codec.serialize(map.getKeyType()));
                    result.add("value", codec.serialize(map.getValueType()));
                    break;
                case DECIMAL:
                    DecimalType decimal = (DecimalType) value;
                    result.addProperty("precision", decimal.getPrecision());
                    result.addProperty("scale", decimal.getScale());
                    break;
                default:
                    // Scalar and vector types are identified completely by their SQL type.
            }
            return result;
        }

        @Override
        public SeaTunnelDataType<?> deserialize(
                JsonElement value, Type type, JsonDeserializationContext codec) {
            JsonObject object = value.getAsJsonObject();
            SqlType sql = SqlType.valueOf(object.get("sqlType").getAsString());
            switch (sql) {
                case ROW:
                    return new SeaTunnelRowType(
                            codec.deserialize(object.get("names"), String[].class),
                            codec.deserialize(object.get("types"), SeaTunnelDataType[].class));
                case MULTIPLE_ROW:
                    Map<String, SeaTunnelRowType> tables = new LinkedHashMap<>();
                    object.getAsJsonObject("tables")
                            .entrySet()
                            .forEach(
                                    entry ->
                                            tables.put(
                                                    entry.getKey(),
                                                    codec.deserialize(
                                                            entry.getValue(),
                                                            SeaTunnelRowType.class)));
                    return new MultipleRowType(tables);
                case ARRAY:
                    SeaTunnelDataType<?> element =
                            codec.deserialize(object.get("element"), SeaTunnelDataType.class);
                    if (object.get("decimalArray").getAsBoolean()) {
                        return new DecimalArrayType((DecimalType) element);
                    }
                    if (object.get("legacyTimeArray").getAsBoolean()) {
                        switch (element.getSqlType()) {
                            case DATE:
                                return ArrayType.LOCAL_DATE_ARRAY_TYPE;
                            case TIME:
                                return ArrayType.LOCAL_TIME_ARRAY_TYPE;
                            case TIMESTAMP:
                                return ArrayType.LOCAL_DATE_TIME_ARRAY_TYPE;
                            case TIMESTAMP_TZ:
                                return ArrayType.OFFSET_DATE_TIME_ARRAY_TYPE;
                            default:
                                throw new JsonParseException(
                                        "Invalid temporal array element " + element);
                        }
                    }
                    return ArrayType.of(element);
                case MAP:
                    return new MapType<>(
                            codec.deserialize(object.get("key"), SeaTunnelDataType.class),
                            codec.deserialize(object.get("value"), SeaTunnelDataType.class));
                case DECIMAL:
                    return new DecimalType(
                            object.get("precision").getAsInt(), object.get("scale").getAsInt());
                default:
                    return SeaTunnelDataTypeConvertorUtil.deserializeSeaTunnelDataType(
                            "event column", sql.name());
            }
        }
    }

    private static final class ColumnCodec
            implements JsonSerializer<Column>, JsonDeserializer<Column> {
        @Override
        public JsonElement serialize(Column column, Type type, JsonSerializationContext codec) {
            JsonObject result = new JsonObject();
            if (column instanceof MetadataColumn) {
                result.addProperty("kind", "metadata");
            } else if (column instanceof PhysicalColumn) {
                result.addProperty("kind", "physical");
            } else {
                throw new JsonParseException(
                        "Unsupported event column " + column.getClass().getName());
            }
            Object defaultValue = column.getDefaultValue();
            for (Literal literal : Literal.values()) {
                if (literal.type.isInstance(defaultValue)) {
                    result.addProperty("defaultKind", literal.name());
                    break;
                }
            }
            result.add("column", codec.serialize(column, column.getClass()));
            return result;
        }

        @Override
        public Column deserialize(JsonElement json, Type type, JsonDeserializationContext codec) {
            JsonObject result = json.getAsJsonObject();
            JsonObject fields = result.getAsJsonObject("column");
            Column column;
            switch (result.get("kind").getAsString()) {
                case "metadata":
                    column = codec.deserialize(fields, MetadataColumn.class);
                    break;
                case "physical":
                    column = codec.deserialize(fields, PhysicalColumn.class);
                    break;
                default:
                    throw new JsonParseException("Unsupported event column kind");
            }
            if (!result.has("defaultKind")) {
                return column;
            }
            Literal format = Literal.valueOf(result.get("defaultKind").getAsString());
            return withDefault(column, codec.deserialize(fields.get("defaultValue"), format.type));
        }

        /** The public Column API declares defaults as Object, so its wire type is explicit. */
        private enum Literal {
            TINYINT(Byte.class),
            SMALLINT(Short.class),
            INT(Integer.class),
            BIGINT(Long.class),
            FLOAT(Float.class),
            DOUBLE(Double.class),
            BIG_INTEGER(BigInteger.class),
            DECIMAL(BigDecimal.class),
            BINARY(byte[].class);

            final Class<?> type;

            Literal(Class<?> type) {
                this.type = type;
            }
        }

        @SuppressWarnings("deprecation")
        private static Column withDefault(Column original, Object value) {
            Column result;
            if (original.isPhysical()) {
                result =
                        new PhysicalColumn(
                                original.getName(),
                                original.getDataType(),
                                original.getColumnLength(),
                                original.getScale(),
                                original.isNullable(),
                                value,
                                original.getComment(),
                                original.getSinkType(),
                                original.getSourceType(),
                                original.getOptions());
            } else {
                result =
                        MetadataColumn.of(
                                original.getName(),
                                original.getDataType(),
                                original.getColumnLength(),
                                original.isNullable(),
                                value,
                                original.getComment());
                result.setSinkType(original.getSinkType());
            }
            result.setBitLen(original.getBitLen());
            result.setLongColumnLength(original.getLongColumnLength());
            result.setUnsigned(original.isUnsigned());
            result.setZeroFill(original.isZeroFill());
            return result;
        }
    }

    /** Vector indexes carry index and distance parameters beyond the base key column fields. */
    private static final class ConstraintCodec
            implements JsonSerializer<ConstraintKey>, JsonDeserializer<ConstraintKey> {
        @Override
        public JsonElement serialize(ConstraintKey key, Type type, JsonSerializationContext codec) {
            JsonObject result = new JsonObject();
            result.addProperty("constraintType", key.getConstraintType().name());
            result.addProperty("constraintName", key.getConstraintName());
            JsonArray columns = new JsonArray();
            key.getColumnNames().forEach(column -> columns.add(codec.serialize(column)));
            result.add("columns", columns);
            return result;
        }

        @Override
        public ConstraintKey deserialize(
                JsonElement json, Type type, JsonDeserializationContext codec) {
            JsonObject key = json.getAsJsonObject();
            ConstraintKey.ConstraintType kind =
                    ConstraintKey.ConstraintType.valueOf(key.get("constraintType").getAsString());
            Class<? extends ConstraintKey.ConstraintKeyColumn> columnType =
                    kind == ConstraintKey.ConstraintType.VECTOR_INDEX_KEY
                            ? VectorIndex.class
                            : ConstraintKey.ConstraintKeyColumn.class;
            List<ConstraintKey.ConstraintKeyColumn> columns = new ArrayList<>();
            key.getAsJsonArray("columns")
                    .forEach(column -> columns.add(codec.deserialize(column, columnType)));
            String name = codec.deserialize(key.get("constraintName"), String.class);
            return ConstraintKey.of(kind, name, columns);
        }
    }

    private static final class NestedChangeCodec
            implements JsonSerializer<AlterTableColumnEvent>,
                    JsonDeserializer<AlterTableColumnEvent> {
        @Override
        public JsonElement serialize(
                AlterTableColumnEvent value, Type type, JsonSerializationContext codec) {
            JsonObject result = new JsonObject();
            result.addProperty("type", value.getEventType().name());
            result.add("event", codec.serialize(value, value.getClass()));
            return result;
        }

        @Override
        public AlterTableColumnEvent deserialize(
                JsonElement json, Type t, JsonDeserializationContext codec) {
            JsonObject obj = json.getAsJsonObject();
            Class<? extends AlterTableColumnEvent> type =
                    type(EventType.valueOf(obj.get("type").getAsString()))
                            .asSubclass(AlterTableColumnEvent.class);
            return codec.deserialize(obj.get("event"), type);
        }
    }
}
