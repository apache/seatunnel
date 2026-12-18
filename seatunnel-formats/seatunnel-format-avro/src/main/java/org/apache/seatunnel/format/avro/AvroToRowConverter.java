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

package org.apache.seatunnel.format.avro;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.format.avro.exception.AvroFormatErrorCode;
import org.apache.seatunnel.format.avro.exception.SeaTunnelAvroFormatException;

import org.apache.avro.Conversions;
import org.apache.avro.LogicalType;
import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;

import java.io.Serializable;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class AvroToRowConverter implements Serializable {

    private static final long serialVersionUID = 8177020083886379563L;

    private DatumReader<GenericRecord> reader = null;
    private Schema schema;

    public AvroToRowConverter(SeaTunnelRowType rowType) {
        this(rowType, false);
    }

    /**
     * Creates a converter that derives the reader schema from the row type.
     *
     * @param rowType row type to read into
     * @param rowNullable whether a ROW value was written as a nullable Avro union, see {@link
     *     AvroFormatOptions#AVRO_ROW_NULLABLE}
     */
    public AvroToRowConverter(SeaTunnelRowType rowType, boolean rowNullable) {
        schema =
                SeaTunnelRowTypeToAvroSchemaConverter.buildAvroSchemaWithRowType(
                        rowType, rowNullable);
    }

    public AvroToRowConverter(SeaTunnelRowType rowType, String writerSchema) {
        this(rowType, writerSchema, false);
    }

    /**
     * Creates a converter for a message written with the given schema.
     *
     * <p>A supplied writer schema is authoritative: it describes the actual wire layout, so {@code
     * rowNullable} only shapes the schema derived from the row type when no writer schema is
     * supplied.
     *
     * @param rowType row type to read into
     * @param writerSchema schema the message was written with, or null to derive it from the row
     *     type
     * @param rowNullable whether a ROW value is written as a nullable Avro union, see {@link
     *     AvroFormatOptions#AVRO_ROW_NULLABLE}
     */
    public AvroToRowConverter(SeaTunnelRowType rowType, String writerSchema, boolean rowNullable) {
        schema =
                writerSchema == null
                        ? SeaTunnelRowTypeToAvroSchemaConverter.buildAvroSchemaWithRowType(
                                rowType, rowNullable)
                        : new Schema.Parser().parse(writerSchema);
    }

    public DatumReader<GenericRecord> getReader() {
        if (reader == null) {
            reader = createReader();
        }
        return reader;
    }

    private DatumReader<GenericRecord> createReader() {
        GenericDatumReader<GenericRecord> datumReader = new GenericDatumReader<>(schema, schema);
        datumReader.getData().addLogicalTypeConversion(new Conversions.DecimalConversion());
        datumReader.getData().addLogicalTypeConversion(new TimeConversions.DateConversion());
        datumReader
                .getData()
                .addLogicalTypeConversion(new TimeConversions.LocalTimestampMillisConversion());
        return datumReader;
    }

    /**
     * Converts an Avro {@link GenericRecord} into a {@link SeaTunnelRow}.
     *
     * <p>{@code BYTES} field values are interpreted according to the {@link ByteBuffer#position()}
     * and {@link ByteBuffer#limit()} of the supplied buffer, so only the remaining logical bytes
     * are read, and they are returned in a newly allocated array. The supplied buffer's position
     * and limit are left untouched. Because the returned array never aliases the supplied buffer, a
     * converted row keeps its own bytes even if the reader reuses that buffer for a later record.
     *
     * @param record the Avro record to convert
     * @param rowType the target row type
     * @return the converted row
     */
    public SeaTunnelRow converter(GenericRecord record, SeaTunnelRowType rowType) {
        String[] fieldNames = rowType.getFieldNames();

        Object[] values = new Object[fieldNames.length];
        for (int i = 0; i < fieldNames.length; i++) {
            Schema.Field writerField = record.getSchema().getField(fieldNames[i]);
            if (writerField != null) {
                SeaTunnelDataType<?> fieldType = rowType.getFieldType(i);
                values[i] =
                        convertField(
                                fieldType,
                                record.get(fieldNames[i]),
                                needsWriterSchema(fieldType) ? writerField.schema() : null);
            }
        }
        return new SeaTunnelRow(values);
    }

    private Object convertField(SeaTunnelDataType<?> dataType, Object val, Schema writerSchema) {
        if (Objects.isNull(val)) {
            return null;
        }
        switch (dataType.getSqlType()) {
            case STRING:
                return val.toString();
            case BOOLEAN:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case NULL:
            case DATE:
            case DECIMAL:
            case TIMESTAMP:
                return val;
            case TIMESTAMP_TZ:
                return convertTimestampTz(val, resolveWriterSchema(writerSchema, val));
            case BYTES:
                ByteBuffer buffer = (ByteBuffer) val;
                // Always copy: a reader may reuse this buffer for the next value, which would
                // silently rewrite the bytes of an already converted row. duplicate() keeps the
                // supplied buffer's position and limit unchanged.
                byte[] bytes = new byte[buffer.remaining()];
                buffer.duplicate().get(bytes);
                return bytes;
            case SMALLINT:
                return ((Integer) val).shortValue();
            case TINYINT:
                Class<?> typeClass = dataType.getTypeClass();
                if (typeClass == Byte.class) {
                    Integer integer = (Integer) val;
                    return integer.byteValue();
                }
                return val;
            case MAP:
                MapType<?, ?> mapType = (MapType<?, ?>) dataType;
                Schema mapSchema = resolveWriterSchema(writerSchema, val);
                Schema valueSchema = mapSchema == null ? null : mapSchema.getValueType();
                Map<Object, Object> res = new HashMap<>();
                Map map = (Map) val;
                for (Object o : map.entrySet()) {
                    res.put(
                            convertField(mapType.getKeyType(), ((Map.Entry) o).getKey(), null),
                            convertField(
                                    mapType.getValueType(),
                                    ((Map.Entry) o).getValue(),
                                    valueSchema));
                }
                return res;
            case ARRAY:
                SeaTunnelDataType<?> basicType = ((ArrayType<?, ?>) dataType).getElementType();
                List<Object> list = (List<Object>) val;
                if (writerSchema == null) {
                    return convertArray(list, basicType);
                }
                Schema arraySchema = resolveWriterSchema(writerSchema, val);
                return convertArray(list, basicType, arraySchema.getElementType());
            case ROW:
                SeaTunnelRowType subRow = (SeaTunnelRowType) dataType;
                return converter((GenericRecord) val, subRow);
            default:
                String errorMsg =
                        String.format(
                                "SeaTunnel avro format is not supported for this data type [%s]",
                                dataType.getSqlType());
                throw new SeaTunnelAvroFormatException(
                        AvroFormatErrorCode.UNSUPPORTED_DATA_TYPE, errorMsg);
        }
    }

    /**
     * Indicates whether a value needs its writer schema for instant conversion. Array elements and
     * map values inherit the enclosing writer schema. Nested records supply their own field
     * schemas. Other arrays still use the protected conversion hook.
     */
    private static boolean needsWriterSchema(SeaTunnelDataType<?> dataType) {
        switch (dataType.getSqlType()) {
            case TIMESTAMP_TZ:
                return true;
            case ARRAY:
                return needsWriterSchema(((ArrayType<?, ?>) dataType).getElementType());
            case MAP:
                return needsWriterSchema(((MapType<?, ?>) dataType).getValueType());
            default:
                // Nested records provide their own field schemas.
                return false;
        }
    }

    /**
     * Selects the actual writer union branch for a non-null value. Null values are handled before
     * schema resolution.
     */
    private static Schema resolveWriterSchema(Schema writerSchema, Object val) {
        if (writerSchema == null || writerSchema.getType() != Schema.Type.UNION) {
            return writerSchema;
        }
        return writerSchema.getTypes().get(GenericData.get().resolveUnion(writerSchema, val));
    }

    /**
     * Reads an Avro instant as a UTC offset timestamp. Plain longs and local-timestamp logical
     * types do not identify an instant and are rejected.
     */
    private static OffsetDateTime convertTimestampTz(Object val, Schema writerSchema) {
        // Keep the raw long in Avro's reader so that fields declared as BIGINT still get longs.
        LogicalType logicalType = writerSchema == null ? null : writerSchema.getLogicalType();
        if (val instanceof Long && logicalType instanceof LogicalTypes.TimestampMillis) {
            return Instant.ofEpochMilli((Long) val).atOffset(ZoneOffset.UTC);
        }
        if (val instanceof Long && logicalType instanceof LogicalTypes.TimestampMicros) {
            return Instant.EPOCH.plus((Long) val, ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
        }
        throw new SeaTunnelAvroFormatException(
                AvroFormatErrorCode.UNSUPPORTED_DATA_TYPE,
                "Avro TIMESTAMP_TZ requires a timestamp-millis or timestamp-micros writer field");
    }

    protected Object convertArray(List<Object> val, SeaTunnelDataType<?> dataType) {
        return convertArray(val, dataType, null);
    }

    private static Class<?> runtimeClass(SeaTunnelDataType<?> type) {
        // Parsed arrays of maps report MapType.class, but their converted values are Map[].
        // Derive nested array classes from the leaf type even when every element is null.
        if (type instanceof ArrayType) {
            Class<?> component = runtimeClass(((ArrayType<?, ?>) type).getElementType());
            return Array.newInstance(component, 0).getClass();
        }
        return type.getTypeClass();
    }

    private Object convertArray(
            List<Object> val, SeaTunnelDataType<?> dataType, Schema elementSchema) {
        if (val == null) {
            return null;
        }
        int length = val.size();
        Object instance = Array.newInstance(runtimeClass(dataType), length);
        for (int i = 0; i < val.size(); i++) {
            Array.set(instance, i, convertField(dataType, val.get(i), elementSchema));
        }
        return instance;
    }
}
