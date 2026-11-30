/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import org.apache.avro.Schema;
import org.apache.avro.data.TimeConversions;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.avro.io.DatumWriter;

import java.io.Serializable;
import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;

public class RowToAvroConverter implements Serializable {

    private static final long serialVersionUID = -576124379280229724L;
    private static final TimeConversions.TimestampMicrosConversion TIMESTAMP_MICROS_CONVERSION =
            new TimeConversions.TimestampMicrosConversion();
    private static final Schema TIMESTAMP_MICROS_SCHEMA =
            TIMESTAMP_MICROS_CONVERSION.getRecommendedSchema();

    private final Schema schema;
    private final SeaTunnelRowType rowType;
    private final DatumWriter<GenericRecord> writer;
    private final boolean rowNullable;
    // Keys come only from the configured type tree and its field names, never from row values.
    // Identity avoids conflating distinct ROW types with the same nested field name.
    private final Map<SeaTunnelRowType, Map<String, Schema>> recordSchemas =
            new IdentityHashMap<>();

    public RowToAvroConverter(SeaTunnelRowType rowType) {
        this(rowType, false);
    }

    /**
     * Creates a converter that serializes rows with either the legacy ROW layout or the opt-in
     * nullable ROW layout.
     *
     * @param rowType row type to serialize
     * @param rowNullable whether a ROW value is written as a nullable Avro union, see {@link
     *     AvroFormatOptions#AVRO_ROW_NULLABLE}
     */
    public RowToAvroConverter(SeaTunnelRowType rowType, boolean rowNullable) {
        this.rowNullable = rowNullable;
        this.schema =
                SeaTunnelRowTypeToAvroSchemaConverter.buildAvroSchemaWithRowType(
                        rowType, rowNullable);
        this.rowType = rowType;
        this.writer = createWriter();
    }

    private DatumWriter<GenericRecord> createWriter() {
        GenericDatumWriter<GenericRecord> datumWriter = new GenericDatumWriter<>(schema);
        datumWriter.getData().addLogicalTypeConversion(new Conversions.DecimalConversion());
        datumWriter.getData().addLogicalTypeConversion(new TimeConversions.DateConversion());
        datumWriter
                .getData()
                .addLogicalTypeConversion(new TimeConversions.LocalTimestampMillisConversion());
        return datumWriter;
    }

    public Schema getSchema() {
        return schema;
    }

    public DatumWriter<GenericRecord> getWriter() {
        return writer;
    }

    public GenericRecord convertRowToGenericRecord(SeaTunnelRow element) {
        GenericRecordBuilder builder = new GenericRecordBuilder(schema);
        String[] fieldNames = rowType.getFieldNames();
        for (int i = 0; i < fieldNames.length; i++) {
            String fieldName = rowType.getFieldName(i);
            Object value = element.getField(i);
            builder.set(fieldName, resolveObject(value, rowType.getFieldType(i), fieldName, false));
        }
        return builder.build();
    }

    /**
     * Applies map-key restrictions through nested rows, arrays and maps. Offset timestamps remain
     * unsupported anywhere within a key. Local TIMESTAMP values keep their existing representation.
     */
    private Object resolveObject(
            Object data,
            SeaTunnelDataType<?> seaTunnelDataType,
            String recordName,
            boolean mapKey) {
        if (data == null) {
            return null;
        }
        switch (seaTunnelDataType.getSqlType()) {
            case STRING:
            case INT:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case BOOLEAN:
            case DECIMAL:
            case DATE:
            case TIMESTAMP:
                return data;
            case TIMESTAMP_TZ:
                if (mapKey) {
                    throw new SeaTunnelAvroFormatException(
                            AvroFormatErrorCode.UNSUPPORTED_DATA_TYPE,
                            "Avro map keys cannot contain TIMESTAMP_TZ values");
                }
                return convertTimestampMicros((OffsetDateTime) data, recordName);
            case TINYINT:
            case SMALLINT:
                Class<?> typeClass = seaTunnelDataType.getTypeClass();
                if (typeClass == Byte.class) {
                    if (data instanceof Byte) {
                        Byte aByte = (Byte) data;
                        return Byte.toUnsignedInt(aByte);
                    }
                } else if (typeClass == Short.class) {
                    if (data instanceof Short) {
                        return ((Short) data).intValue();
                    }
                }
                return data;
            case BYTES:
                return ByteBuffer.wrap((byte[]) data);
            case ARRAY:
                SeaTunnelDataType<?> basicType =
                        ((ArrayType<?, ?>) seaTunnelDataType).getElementType();
                int length = Array.getLength(data);
                ArrayList<Object> records = new ArrayList<>(length);
                for (int i = 0; i < length; i++) {
                    records.add(resolveObject(Array.get(data, i), basicType, recordName, mapKey));
                }
                return records;
            case MAP:
                MapType<?, ?> mapType = (MapType<?, ?>) seaTunnelDataType;
                SeaTunnelDataType<?> keyType = mapType.getKeyType();
                SeaTunnelDataType<?> valueType = mapType.getValueType();
                Map<Object, Object> mapData = new HashMap<>();
                for (Map.Entry<?, ?> entry : ((Map<Object, Object>) data).entrySet()) {
                    mapData.put(
                            resolveObject(entry.getKey(), keyType, recordName, true),
                            resolveObject(entry.getValue(), valueType, recordName, mapKey));
                }
                return mapData;

            case ROW:
                SeaTunnelRow seaTunnelRow = (SeaTunnelRow) data;
                SeaTunnelDataType<?>[] fieldTypes =
                        ((SeaTunnelRowType) seaTunnelDataType).getFieldTypes();
                String[] fieldNames = ((SeaTunnelRowType) seaTunnelDataType).getFieldNames();
                Schema recordSchema =
                        getRecordSchema((SeaTunnelRowType) seaTunnelDataType, recordName);
                GenericRecordBuilder recordBuilder = new GenericRecordBuilder(recordSchema);
                for (int i = 0; i < fieldNames.length; i++) {
                    recordBuilder.set(
                            fieldNames[i],
                            resolveObject(
                                    seaTunnelRow.getField(i),
                                    fieldTypes[i],
                                    fieldNames[i],
                                    mapKey));
                }
                return recordBuilder.build();
            default:
                String errorMsg =
                        String.format(
                                "SeaTunnel avro format is not supported for this data type [%s]",
                                seaTunnelDataType.getSqlType());
                throw new SeaTunnelAvroFormatException(
                        AvroFormatErrorCode.UNSUPPORTED_DATA_TYPE, errorMsg);
        }
    }

    /**
     * Converts the instant to epoch microseconds, rounding down when sub-microsecond precision is
     * present. Rejects values outside the signed long range before serializing the record.
     */
    private static long convertTimestampMicros(OffsetDateTime value, String fieldName) {
        // Convert before writing so an out-of-range value cannot leave a partial Avro record.
        // A raw long keeps the instant conversion out of Avro's shared data model.
        try {
            return TIMESTAMP_MICROS_CONVERSION.toLong(
                    value.toInstant(),
                    TIMESTAMP_MICROS_SCHEMA,
                    TIMESTAMP_MICROS_SCHEMA.getLogicalType());
        } catch (ArithmeticException e) {
            throw new SeaTunnelAvroFormatException(
                    AvroFormatErrorCode.SERIALIZATION_ERROR,
                    "TIMESTAMP_TZ field '"
                            + fieldName
                            + "' is outside the Avro timestamp-micros range");
        }
    }

    private Schema getRecordSchema(SeaTunnelRowType nestedRowType, String recordName) {
        // Preserve the historic nested record name in the default layout. Nullable unions need
        // the name assigned by the enclosing field, including ROWs in ARRAYs and MAPs.
        String schemaName = rowNullable ? recordName : "SeaTunnelRecord";
        return recordSchemas
                .computeIfAbsent(nestedRowType, ignored -> new HashMap<>())
                .computeIfAbsent(
                        schemaName,
                        name ->
                                SeaTunnelRowTypeToAvroSchemaConverter.buildRecordSchema(
                                        name, nestedRowType, rowNullable));
    }
}
