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

package org.apache.seatunnel.connectors.seatunnel.lance.utils;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.lance.exception.LanceConnectorException;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Pure in-memory Arrow tests for the schema/row conversion; no lance JNI involved. */
public class ArrowRowConverterTest {

    private BufferAllocator allocator;

    @BeforeEach
    public void setUp() {
        allocator = new RootAllocator(Long.MAX_VALUE);
    }

    @AfterEach
    public void tearDown() {
        allocator.close();
    }

    private static Field field(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), null);
    }

    @Test
    void testSchemaMappingCoversAllSupportedTypes() {
        Field listField =
                new Field(
                        "c_array",
                        FieldType.nullable(new ArrowType.List()),
                        Collections.singletonList(field("element", new ArrowType.Int(32, true))));
        Schema schema =
                new Schema(
                        Arrays.asList(
                                field("c_int", new ArrowType.Int(32, true)),
                                field("c_smallint", new ArrowType.Int(16, true)),
                                field("c_bigint", new ArrowType.Int(64, true)),
                                field(
                                        "c_float",
                                        new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
                                field(
                                        "c_double",
                                        new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
                                field("c_string", new ArrowType.Utf8()),
                                field("c_large_string", new ArrowType.LargeUtf8()),
                                field("c_boolean", new ArrowType.Bool()),
                                field("c_date", new ArrowType.Date(DateUnit.DAY)),
                                field("c_time", new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
                                field(
                                        "c_timestamp",
                                        new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")),
                                field("c_decimal", new ArrowType.Decimal(30, 8, 128)),
                                field("c_bytes", new ArrowType.Binary()),
                                field("c_null", new ArrowType.Null()),
                                listField));

        SeaTunnelRowType rowType = ArrowRowConverter.toSeaTunnelRowType(schema);

        Assertions.assertEquals(15, rowType.getTotalFields());
        Assertions.assertEquals("c_int", rowType.getFieldName(0));
        Assertions.assertEquals(BasicType.INT_TYPE, rowType.getFieldType(0));
        Assertions.assertEquals(BasicType.INT_TYPE, rowType.getFieldType(1));
        Assertions.assertEquals(BasicType.LONG_TYPE, rowType.getFieldType(2));
        Assertions.assertEquals(BasicType.FLOAT_TYPE, rowType.getFieldType(3));
        Assertions.assertEquals(BasicType.DOUBLE_TYPE, rowType.getFieldType(4));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(5));
        Assertions.assertEquals(BasicType.STRING_TYPE, rowType.getFieldType(6));
        Assertions.assertEquals(BasicType.BOOLEAN_TYPE, rowType.getFieldType(7));
        Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TYPE, rowType.getFieldType(8));
        Assertions.assertEquals(LocalTimeType.LOCAL_TIME_TYPE, rowType.getFieldType(9));
        Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TIME_TYPE, rowType.getFieldType(10));
        Assertions.assertEquals(new DecimalType(30, 8), rowType.getFieldType(11));
        Assertions.assertEquals(PrimitiveByteArrayType.INSTANCE, rowType.getFieldType(12));
        Assertions.assertEquals(BasicType.VOID_TYPE, rowType.getFieldType(13));
        Assertions.assertEquals(ArrayType.of(BasicType.INT_TYPE), rowType.getFieldType(14));
        Assertions.assertEquals("c_array", rowType.getFieldName(14));
    }

    @Test
    void testStructFieldRejected() {
        Field structField =
                new Field(
                        "c_struct",
                        FieldType.nullable(ArrowType.Struct.INSTANCE),
                        Collections.singletonList(field("inner", new ArrowType.Utf8())));
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> ArrowRowConverter.toSeaTunnelType(structField));
        Assertions.assertTrue(error.getMessage().contains("c_struct"), error.getMessage());
    }

    @Test
    void testVectorFieldRejected() {
        // Fixed-size binary is the Arrow type Lance uses for vector columns; it has no
        // faithful SeaTunnel counterpart and must be rejected naming the column.
        Field vectorField = field("c_vector", new ArrowType.FixedSizeBinary(16));
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> ArrowRowConverter.toSeaTunnelType(vectorField));
        Assertions.assertTrue(error.getMessage().contains("c_vector"), error.getMessage());
    }

    @Test
    void testListWithoutElementFieldRejected() {
        Field emptyList =
                new Field(
                        "c_array",
                        FieldType.nullable(new ArrowType.List()),
                        Collections.emptyList());
        LanceConnectorException error =
                Assertions.assertThrows(
                        LanceConnectorException.class,
                        () -> ArrowRowConverter.toSeaTunnelType(emptyList));
        Assertions.assertTrue(error.getMessage().contains("c_array"), error.getMessage());
    }

    @Test
    void testListWithUnsupportedElementRejectedAtInferenceTime() {
        // List<Date> and other non-whitelisted element types must fail while the schema is
        // being derived, not at row-read time.
        Field dateList =
                new Field(
                        "c_dates",
                        FieldType.nullable(new ArrowType.List()),
                        Collections.singletonList(
                                field("element", new ArrowType.Date(DateUnit.DAY))));
        LanceConnectorException error =
                Assertions.assertThrows(
                        LanceConnectorException.class,
                        () -> ArrowRowConverter.toSeaTunnelType(dateList));
        Assertions.assertTrue(error.getMessage().contains("c_dates"), error.getMessage());
    }

    @Test
    void testUnsignedIntSchemaWidensLosslessly() {
        Assertions.assertEquals(
                BasicType.LONG_TYPE,
                ArrowRowConverter.toSeaTunnelType("c_u8", new ArrowType.Int(8, false), null));
        Assertions.assertEquals(
                BasicType.LONG_TYPE,
                ArrowRowConverter.toSeaTunnelType("c_u16", new ArrowType.Int(16, false), null));
        Assertions.assertEquals(
                BasicType.LONG_TYPE,
                ArrowRowConverter.toSeaTunnelType("c_u32", new ArrowType.Int(32, false), null));
        Assertions.assertEquals(
                new DecimalType(20, 0),
                ArrowRowConverter.toSeaTunnelType("c_u64", new ArrowType.Int(64, false), null));
        // Signed mapping stays unchanged.
        Assertions.assertEquals(
                BasicType.INT_TYPE,
                ArrowRowConverter.toSeaTunnelType("c_i32", new ArrowType.Int(32, true), null));
        Assertions.assertEquals(
                BasicType.LONG_TYPE,
                ArrowRowConverter.toSeaTunnelType("c_i64", new ArrowType.Int(64, true), null));
    }

    @Test
    void testReadFieldUnsignedInt32NoOverflow() {
        UInt4Vector uintVector =
                new UInt4Vector(
                        "c_u32", FieldType.nullable(new ArrowType.Int(32, false)), allocator);
        uintVector.allocateNew(2);
        uintVector.setSafe(0, (int) 3000000000L);
        uintVector.setSafe(1, -1); // 4294967295 stored as all-ones bits
        uintVector.setValueCount(2);

        try {
            // Values above the signed range must come out as their true magnitude instead of
            // wrapping negative (the pre-fix behavior read -1294967296 / -1).
            Assertions.assertEquals(
                    3000000000L, ArrowRowConverter.readField(uintVector, 0, BasicType.LONG_TYPE));
            Assertions.assertEquals(
                    4294967295L, ArrowRowConverter.readField(uintVector, 1, BasicType.LONG_TYPE));
        } finally {
            uintVector.close();
        }
    }

    @Test
    void testReadFieldUnsignedInt64NoOverflow() {
        UInt8Vector uintVector =
                new UInt8Vector(
                        "c_u64", FieldType.nullable(new ArrowType.Int(64, false)), allocator);
        uintVector.allocateNew(1);
        uintVector.setSafe(0, Long.MAX_VALUE);
        uintVector.setValueCount(1);

        try {
            Object value = ArrowRowConverter.readField(uintVector, 0, new DecimalType(20, 0));
            // The no-overflow accessor returns BigInteger; DECIMAL columns carry BigDecimal.
            Assertions.assertTrue(value instanceof BigDecimal, String.valueOf(value));
            Assertions.assertEquals(BigDecimal.valueOf(Long.MAX_VALUE), value);
        } finally {
            uintVector.close();
        }
    }

    @Test
    void testReadFieldSmallUnsignedVectors() {
        UInt1Vector u1Vector =
                new UInt1Vector("c_u8", FieldType.nullable(new ArrowType.Int(8, false)), allocator);
        u1Vector.allocateNew(1);
        u1Vector.setSafe(0, (byte) 200); // 200 > signed Byte.MAX_VALUE
        u1Vector.setValueCount(1);

        UInt2Vector u2Vector =
                new UInt2Vector(
                        "c_u16", FieldType.nullable(new ArrowType.Int(16, false)), allocator);
        u2Vector.allocateNew(1);
        u2Vector.setSafe(0, 50000); // 50000 > signed Short.MAX_VALUE
        u2Vector.setValueCount(1);

        try {
            Assertions.assertEquals(
                    200L, ArrowRowConverter.readField(u1Vector, 0, BasicType.LONG_TYPE));
            Assertions.assertEquals(
                    50000L, ArrowRowConverter.readField(u2Vector, 0, BasicType.LONG_TYPE));
        } finally {
            u1Vector.close();
            u2Vector.close();
        }
    }

    @Test
    void testReadFieldArrayWithNullElements() {
        ListVector listVector = ListVector.empty("c_array", allocator);
        UnionListWriter writer = listVector.getWriter();
        writer.allocate();
        writer.setPosition(0);
        writer.startList();
        writer.writeInt(1);
        writer.writeNull();
        writer.writeInt(3);
        writer.endList();
        listVector.setValueCount(1);

        try {
            Assertions.assertArrayEquals(
                    new Integer[] {1, null, 3},
                    (Integer[])
                            ArrowRowConverter.readField(
                                    listVector, 0, ArrayType.of(BasicType.INT_TYPE)));
        } finally {
            listVector.close();
        }
    }

    @Test
    void testReadFieldUnsignedArrayElementsDoNotWrap() {
        // ListVector.getObject materializes elements through the child vector's default
        // getObject: unsigned elements used to wrap negative (UInt1/UInt4) or arrive as
        // Character (UInt2), failing the Number cast inside toArray.
        ListVector u32List = ListVector.empty("c_u32_list", allocator);
        UnionListWriter u32Writer = u32List.getWriter();
        u32Writer.allocate();
        u32Writer.setPosition(0);
        u32Writer.startList();
        u32Writer.writeUInt4((int) 3000000000L);
        u32Writer.writeUInt4(-1); // 4294967295 stored as all-ones bits
        u32Writer.endList();
        u32List.setValueCount(1);

        ListVector u16List = ListVector.empty("c_u16_list", allocator);
        UnionListWriter u16Writer = u16List.getWriter();
        u16Writer.allocate();
        u16Writer.setPosition(0);
        u16Writer.startList();
        u16Writer.writeUInt2((char) 60000);
        u16Writer.writeUInt2((char) 65535);
        u16Writer.endList();
        u16List.setValueCount(1);

        ListVector u8List = ListVector.empty("c_u8_list", allocator);
        UnionListWriter u8Writer = u8List.getWriter();
        u8Writer.allocate();
        u8Writer.setPosition(0);
        u8Writer.startList();
        u8Writer.writeUInt1((byte) 200);
        u8Writer.writeUInt1((byte) 255);
        u8Writer.writeNull();
        u8Writer.endList();
        u8List.setValueCount(2); // row 1 is never written: a null list cell

        try {
            // Unsigned array elements widen to bigint arrays: values above the signed range
            // must keep their true magnitude and null elements must stay null.
            Assertions.assertArrayEquals(
                    new Long[] {3000000000L, 4294967295L},
                    (Long[])
                            ArrowRowConverter.readField(
                                    u32List, 0, ArrayType.of(BasicType.LONG_TYPE)));
            Assertions.assertArrayEquals(
                    new Long[] {60000L, 65535L},
                    (Long[])
                            ArrowRowConverter.readField(
                                    u16List, 0, ArrayType.of(BasicType.LONG_TYPE)));
            Assertions.assertArrayEquals(
                    new Long[] {200L, 255L, null},
                    (Long[])
                            ArrowRowConverter.readField(
                                    u8List, 0, ArrayType.of(BasicType.LONG_TYPE)));
            // A list cell that was never written is null, not an empty array.
            Assertions.assertNull(
                    ArrowRowConverter.readField(u8List, 1, ArrayType.of(BasicType.LONG_TYPE)));
        } finally {
            u32List.close();
            u16List.close();
            u8List.close();
        }
    }

    @Test
    void testListWithUnsigned64ElementRejectedAtInferenceTime() {
        // UInt64 elements widen to decimal(20,0), which is outside the array element
        // whitelist; the schema read must reject the column instead of reading bad rows.
        Field u64List =
                new Field(
                        "c_u64_list",
                        FieldType.nullable(new ArrowType.List()),
                        Collections.singletonList(field("element", new ArrowType.Int(64, false))));
        LanceConnectorException error =
                Assertions.assertThrows(
                        LanceConnectorException.class,
                        () -> ArrowRowConverter.toSeaTunnelType(u64List));
        Assertions.assertTrue(error.getMessage().contains("c_u64_list"), error.getMessage());
    }

    @Test
    void testReadFieldScalarNormalization() {
        IntVector intVector =
                new IntVector("c_int", FieldType.nullable(new ArrowType.Int(32, true)), allocator);
        intVector.allocateNew(1);
        intVector.setSafe(0, 42);
        intVector.setValueCount(1);

        VarCharVector varcharVector =
                new VarCharVector("c_string", FieldType.nullable(new ArrowType.Utf8()), allocator);
        varcharVector.allocateNew(1);
        varcharVector.setSafe(0, "hello".getBytes(StandardCharsets.UTF_8));
        varcharVector.setValueCount(1);

        BitVector bitVector =
                new BitVector("c_boolean", FieldType.nullable(new ArrowType.Bool()), allocator);
        bitVector.allocateNew(1);
        bitVector.setSafe(0, 1);
        bitVector.setValueCount(1);

        try {
            Assertions.assertEquals(
                    42, ArrowRowConverter.readField(intVector, 0, BasicType.INT_TYPE));
            Assertions.assertEquals(
                    "hello", ArrowRowConverter.readField(varcharVector, 0, BasicType.STRING_TYPE));
            Assertions.assertEquals(
                    Boolean.TRUE,
                    ArrowRowConverter.readField(bitVector, 0, BasicType.BOOLEAN_TYPE));
        } finally {
            intVector.close();
            varcharVector.close();
            bitVector.close();
        }
    }

    @Test
    void testReadFieldDateFromEpochDays() {
        DateDayVector dateVector =
                new DateDayVector(
                        "c_date", FieldType.nullable(new ArrowType.Date(DateUnit.DAY)), allocator);
        dateVector.allocateNew(1);
        dateVector.setSafe(0, 19000);
        dateVector.setValueCount(1);

        try {
            Assertions.assertEquals(
                    LocalDate.ofEpochDay(19000),
                    ArrowRowConverter.readField(dateVector, 0, LocalTimeType.LOCAL_DATE_TYPE));
        } finally {
            dateVector.close();
        }
    }

    @Test
    void testReadFieldTimeFromMillis() {
        TimeMilliVector timeVector =
                new TimeMilliVector(
                        "c_time",
                        FieldType.nullable(new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
                        allocator);
        timeVector.allocateNew(1);
        timeVector.setSafe(
                0, (int) LocalTime.of(1, 2, 3).get(java.time.temporal.ChronoField.MILLI_OF_DAY));
        timeVector.setValueCount(1);

        try {
            Assertions.assertEquals(
                    LocalTime.of(1, 2, 3),
                    ArrowRowConverter.readField(timeVector, 0, LocalTimeType.LOCAL_TIME_TYPE));
        } finally {
            timeVector.close();
        }
    }

    @Test
    void testReadFieldTimestampPassthrough() {
        TimeStampMicroVector timestampVector =
                new TimeStampMicroVector(
                        "c_timestamp",
                        FieldType.nullable(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)),
                        allocator);
        timestampVector.allocateNew(1);
        LocalDateTime expected = LocalDateTime.of(2026, 11, 13, 10, 30, 15);
        timestampVector.setSafe(0, expected.toEpochSecond(ZoneOffset.UTC) * 1_000_000L);
        timestampVector.setValueCount(1);

        try {
            Object value =
                    ArrowRowConverter.readField(
                            timestampVector, 0, LocalTimeType.LOCAL_DATE_TIME_TYPE);
            Assertions.assertTrue(value instanceof LocalDateTime, String.valueOf(value));
            Assertions.assertEquals(expected.toLocalTime(), ((LocalDateTime) value).toLocalTime());
        } finally {
            timestampVector.close();
        }
    }

    @Test
    void testReadFieldTimezoneAwareTimestampFromEpoch() {
        // Timezone-aware timestamp vectors surface the raw epoch value from getObject.
        TimeStampMicroTZVector timestampVector =
                new TimeStampMicroTZVector(
                        "c_timestamp",
                        FieldType.nullable(
                                new ArrowType.Timestamp(TimeUnit.MICROSECOND, "Asia/Shanghai")),
                        allocator);
        timestampVector.allocateNew(1);
        long epochMicro = 1_782_139_041_000_000L;
        timestampVector.setSafe(0, epochMicro);
        timestampVector.setValueCount(1);

        try {
            Object value =
                    ArrowRowConverter.readField(
                            timestampVector, 0, LocalTimeType.LOCAL_DATE_TIME_TYPE);
            Assertions.assertTrue(value instanceof LocalDateTime, String.valueOf(value));
            Assertions.assertEquals(
                    LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(1_782_139_041_000L), ZoneId.of("Asia/Shanghai")),
                    value);
        } finally {
            timestampVector.close();
        }
    }

    @Test
    void testReadFieldTimeFromEpochMicro() {
        // TimeMicroVector.getObject returns the raw micros-of-day value.
        TimeMicroVector timeVector =
                new TimeMicroVector(
                        "c_time",
                        FieldType.nullable(new ArrowType.Time(TimeUnit.MICROSECOND, 64)),
                        allocator);
        timeVector.allocateNew(1);
        timeVector.setSafe(0, LocalTime.of(1, 2, 3).getLong(ChronoField.MICRO_OF_DAY));
        timeVector.setValueCount(1);

        try {
            Assertions.assertEquals(
                    LocalTime.of(1, 2, 3),
                    ArrowRowConverter.readField(timeVector, 0, LocalTimeType.LOCAL_TIME_TYPE));
        } finally {
            timeVector.close();
        }
    }

    @Test
    void testReadFieldArrayNormalization() {
        ListVector listVector = ListVector.empty("c_array", allocator);
        UnionListWriter writer = listVector.getWriter();
        writer.allocate();
        writer.setPosition(0);
        writer.startList();
        writer.writeInt(1);
        writer.writeInt(2);
        writer.endList();
        listVector.setValueCount(1);

        try {
            Assertions.assertArrayEquals(
                    new Integer[] {1, 2},
                    (Integer[])
                            ArrowRowConverter.readField(
                                    listVector, 0, ArrayType.of(BasicType.INT_TYPE)));
        } finally {
            listVector.close();
        }
    }

    @Test
    void testConvertBatchSetsOffsetsAndValues() {
        IntVector intVector =
                new IntVector("c_int", FieldType.nullable(new ArrowType.Int(32, true)), allocator);
        intVector.allocateNew(2);
        intVector.setSafe(0, 1);
        intVector.setSafe(1, 2);
        intVector.setValueCount(2);

        VarCharVector varcharVector =
                new VarCharVector("c_string", FieldType.nullable(new ArrowType.Utf8()), allocator);
        varcharVector.allocateNew(2);
        varcharVector.setSafe(0, "a".getBytes(StandardCharsets.UTF_8));
        varcharVector.setSafe(1, "b".getBytes(StandardCharsets.UTF_8));
        varcharVector.setValueCount(2);

        VectorSchemaRoot root = VectorSchemaRoot.of(intVector, varcharVector);
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_string"},
                        new SeaTunnelDataType<?>[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});

        try {
            List<SeaTunnelRow> rows = ArrowRowConverter.convertAll(root, rowType);

            Assertions.assertEquals(2, rows.size());
            Assertions.assertEquals(1, rows.get(0).getField(0));
            Assertions.assertEquals("a", rows.get(0).getField(1));
            Assertions.assertEquals(2, rows.get(1).getField(0));
            Assertions.assertEquals("b", rows.get(1).getField(1));

            // The offset parameter is informational only; both calls convert the same rows.
            List<SeaTunnelRow> offsetRows = new ArrayList<>();
            ArrowRowConverter.convertBatch(root, rowType, 100, offsetRows);
            Assertions.assertEquals(2, offsetRows.size());
            Assertions.assertEquals(1, offsetRows.get(0).getField(0));
            Assertions.assertEquals(2, offsetRows.get(1).getField(0));
        } finally {
            root.close();
        }
    }
}
