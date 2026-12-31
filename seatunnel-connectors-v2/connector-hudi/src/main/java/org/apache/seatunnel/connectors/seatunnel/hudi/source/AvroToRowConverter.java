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

package org.apache.seatunnel.connectors.seatunnel.hudi.source;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiErrorCode;

import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.IndexedRecord;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Converts the Avro records read from Hudi base files into SeaTunnel rows. The row type has to be
 * derived from the same Avro schema by {@link
 * org.apache.seatunnel.connectors.seatunnel.hudi.util.SchemaUtil}.
 */
public final class AvroToRowConverter {

    private AvroToRowConverter() {}

    public static SeaTunnelRow convertRow(
            SeaTunnelRowType rowType, Schema schema, IndexedRecord record) {
        List<Schema.Field> fields = schema.getFields();
        SeaTunnelRow row = new SeaTunnelRow(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            Schema.Field field = fields.get(i);
            row.setField(i, convert(rowType.getFieldType(i), field.schema(), record.get(i)));
        }
        return row;
    }

    private static Object convert(SeaTunnelDataType<?> type, Schema fieldSchema, Object value) {
        if (value == null) {
            return null;
        }
        Schema schema = unwrapNullable(fieldSchema);
        switch (type.getSqlType()) {
            case BOOLEAN:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
                return value;
            case STRING:
                return value.toString();
            case BYTES:
                return toBytes(value);
            case DECIMAL:
                return new BigDecimal(
                        new BigInteger(toBytes(value)),
                        ((LogicalTypes.Decimal) schema.getLogicalType()).getScale());
            case DATE:
                return LocalDate.ofEpochDay((Integer) value);
            case TIME:
                return LocalTime.ofNanoOfDay(TimeUnit.MILLISECONDS.toNanos((Integer) value));
            case TIMESTAMP:
                return toLocalDateTime(schema, (Long) value);
            case ARRAY:
                return convertArray((ArrayType<?, ?>) type, schema, (Collection<?>) value);
            case MAP:
                return convertMap((MapType<?, ?>) type, schema, (Map<?, ?>) value);
            case ROW:
                return convertRow((SeaTunnelRowType) type, schema, (IndexedRecord) value);
            default:
                throw unsupported(schema);
        }
    }

    private static Object convertArray(
            ArrayType<?, ?> arrayType, Schema schema, Collection<?> values) {
        Schema elementSchema = schema.getElementType();
        if (unwrapNullable(elementSchema).getLogicalType() != null) {
            // The array types have no element type for dates and timestamps, fail instead of
            // returning the encoded numbers.
            throw unsupported(schema);
        }
        SeaTunnelDataType<?> elementType = arrayType.getElementType();
        Object result = Array.newInstance(elementType.getTypeClass(), values.size());
        int i = 0;
        for (Object value : values) {
            Array.set(result, i++, convert(elementType, elementSchema, value));
        }
        return result;
    }

    private static Map<String, Object> convertMap(
            MapType<?, ?> mapType, Schema schema, Map<?, ?> values) {
        Map<String, Object> result = new HashMap<>();
        values.forEach(
                (key, value) ->
                        result.put(
                                key.toString(),
                                convert(mapType.getValueType(), schema.getValueType(), value)));
        return result;
    }

    /** Timestamps are read as UTC, which is how the Hudi sink writes them. */
    private static LocalDateTime toLocalDateTime(Schema schema, long value) {
        LogicalType logicalType = schema.getLogicalType();
        long unitsPerSecond;
        if (logicalType instanceof LogicalTypes.TimestampMillis
                || logicalType instanceof LogicalTypes.LocalTimestampMillis) {
            unitsPerSecond = TimeUnit.SECONDS.toMillis(1);
        } else if (logicalType instanceof LogicalTypes.TimestampMicros
                || logicalType instanceof LogicalTypes.LocalTimestampMicros) {
            unitsPerSecond = TimeUnit.SECONDS.toMicros(1);
        } else {
            throw unsupported(schema);
        }
        long nanosPerUnit = TimeUnit.SECONDS.toNanos(1) / unitsPerSecond;
        return LocalDateTime.ofEpochSecond(
                Math.floorDiv(value, unitsPerSecond),
                (int) (Math.floorMod(value, unitsPerSecond) * nanosPerUnit),
                ZoneOffset.UTC);
    }

    private static byte[] toBytes(Object value) {
        if (value instanceof GenericFixed) {
            return ((GenericFixed) value).bytes();
        }
        ByteBuffer buffer = ((ByteBuffer) value).duplicate();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static Schema unwrapNullable(Schema schema) {
        if (schema.getType() != Schema.Type.UNION) {
            return schema;
        }
        return schema.getTypes().stream()
                .filter(type -> type.getType() != Schema.Type.NULL)
                .findFirst()
                .orElse(schema);
    }

    private static HudiConnectorException unsupported(Schema schema) {
        return new HudiConnectorException(
                HudiErrorCode.UNSUPPORTED_OPERATION,
                "The Hudi source does not support the Avro type " + schema);
    }
}
