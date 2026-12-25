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

package org.apache.seatunnel.connectors.seatunnel.common.source.arrow;

import org.apache.seatunnel.shade.arrow.io.netty.util.CharsetUtil;
import org.apache.seatunnel.shade.com.google.common.base.Stopwatch;
import org.apache.seatunnel.shade.org.apache.arrow.memory.ArrowBuf;
import org.apache.seatunnel.shade.org.apache.arrow.memory.BufferAllocator;
import org.apache.seatunnel.shade.org.apache.arrow.memory.RootAllocator;
import org.apache.seatunnel.shade.org.apache.arrow.vector.BigIntVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.BitVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.DateDayVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.DateMilliVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.DecimalVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.FieldVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.Float4Vector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.Float8Vector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.IntVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.LargeVarCharVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.SmallIntVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeMicroVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampSecTZVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TimeStampSecVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.TinyIntVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.VarBinaryVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.VarCharVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.ListVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.MapVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.StructVector;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.impl.NullableStructWriter;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.seatunnel.shade.org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.seatunnel.shade.org.apache.arrow.vector.holders.TimeMilliHolder;
import org.apache.seatunnel.shade.org.apache.arrow.vector.holders.VarCharHolder;
import org.apache.seatunnel.shade.org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.seatunnel.shade.org.apache.arrow.vector.types.TimeUnit;
import org.apache.seatunnel.shade.org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.seatunnel.shade.org.apache.arrow.vector.types.pojo.Field;
import org.apache.seatunnel.shade.org.apache.arrow.vector.types.pojo.Schema;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.common.source.arrow.reader.ArrowToSeatunnelRowReader;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
public class ArrowToSeatunnelRowReaderTest {

    private static VectorSchemaRoot root;
    private static RootAllocator rootAllocator;
    private static final List<SeaTunnelDataTypeHolder> seaTunnelDataTypeHolder = new ArrayList<>();

    private static final LocalDateTime localDateTime =
            LocalDateTime.parse(
                    "2025-02-15 02:21:23", DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    private static final LocalDateTime localDateTimeMicro =
            LocalDateTime.parse(
                    "2025-02-15 02:21:23.123456",
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS"));
    private static final LocalDateTime localDateTimeNano =
            LocalDateTime.parse(
                    "2025-02-15 02:21:23.123456789",
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSSSSS"));

    private static final ZoneId timestampTzZoneId =
            ZoneId.systemDefault().equals(ZoneId.of("Asia/Shanghai"))
                    ? ZoneId.of("America/New_York")
                    : ZoneId.of("Asia/Shanghai");

    private static final List<String> stringData = new ArrayList<>();
    private static final List<Byte> byteData = new ArrayList<>();
    private static final List<Short> shortData = new ArrayList<>();
    private static final List<Integer> intData = new ArrayList<>();
    private static final List<Long> longData = new ArrayList<>();
    private static final float floatData = 1.23f;
    private static final double doubleData = 1.23456789d;
    private static final BigDecimal decimalData = new BigDecimal("1234567.89");
    private static final List<List<Integer>> arrayData1 = new ArrayList<>();
    private static final List<List<LocalDateTime>> arrayData2 = new ArrayList<>();
    private static final List<Map<String, LocalDateTime>> mapData = new ArrayList<>();

    @BeforeAll
    public static void beforeAll() throws Exception {
        rootAllocator = new RootAllocator(Long.MAX_VALUE);
        root = buildVectorSchemaRoot(rootAllocator, 10, true);
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("boolean", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("byte", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("short", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("int", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("long", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("float", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("double", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("string1", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("decimal", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestamp1", 1));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("string2", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("string3", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestamp2", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("time", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("date1", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("date2", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("array1", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("array2", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestampSec", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestampSecTz", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("map", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestampMicroTz", 0));
        seaTunnelDataTypeHolder.add(new SeaTunnelDataTypeHolder("timestampNanoTz", 0));
    }

    private static VectorSchemaRoot buildVectorSchemaRoot(
            RootAllocator rootAllocator, int count, boolean allType) {
        List<FieldVector> vectors = new ArrayList<>();
        ZoneId zoneId = ZoneId.systemDefault();
        vectors.add(new BitVector("boolean", rootAllocator));
        vectors.add(new TinyIntVector("byte", rootAllocator));
        vectors.add(new SmallIntVector("short", rootAllocator));
        vectors.add(new IntVector("int", rootAllocator));
        vectors.add(new BigIntVector("long", rootAllocator));
        vectors.add(new Float4Vector("float", rootAllocator));
        vectors.add(new Float8Vector("double", rootAllocator));
        // varchar
        vectors.add(new VarCharVector("string1", rootAllocator));
        vectors.add(
                new DecimalVector(
                        Field.nullable("decimal", new ArrowType.Decimal(10, 2, 128)),
                        rootAllocator));
        // timestamp without timezone
        vectors.add(new TimeStampMicroVector("timestamp1", rootAllocator));
        if (allType) {
            // byte[]
            vectors.add(new VarBinaryVector("string2", rootAllocator));
            // text
            vectors.add(new LargeVarCharVector("string3", rootAllocator));
            // timestamp with timezone
            vectors.add(
                    new TimeStampMilliTZVector(
                            Field.nullable(
                                    "timestamp2",
                                    new ArrowType.Timestamp(
                                            TimeUnit.MILLISECOND, ZoneId.systemDefault().getId())),
                            rootAllocator));
            // Microsecond timestamp with timezone
            vectors.add(
                    new TimeStampMicroTZVector(
                            Field.nullable(
                                    "timestampMicroTz",
                                    new ArrowType.Timestamp(
                                            TimeUnit.MICROSECOND, timestampTzZoneId.getId())),
                            rootAllocator));
            // Nanosecond timestamp with timezone
            vectors.add(
                    new TimeStampNanoTZVector(
                            Field.nullable(
                                    "timestampNanoTz",
                                    new ArrowType.Timestamp(
                                            TimeUnit.NANOSECOND, timestampTzZoneId.getId())),
                            rootAllocator));
            vectors.add(new TimeMicroVector("time", rootAllocator));
            vectors.add(new DateMilliVector("date1", rootAllocator));
            vectors.add(new DateDayVector("date2", rootAllocator));
            // array int
            vectors.add(ListVector.empty("array1", rootAllocator));
            // array int
            vectors.add(ListVector.empty("array2", rootAllocator));
            // map

            // SECOND timestamp without timezone
            vectors.add(new TimeStampSecVector("timestampSec", rootAllocator));
            // SECOND timestamp with timezone
            vectors.add(
                    new TimeStampSecTZVector(
                            Field.nullable(
                                    "timestampSecTz",
                                    new ArrowType.Timestamp(
                                            TimeUnit.SECOND, ZoneId.systemDefault().getId())),
                            rootAllocator));
        }
        // allocate storage
        vectors.forEach(FieldVector::allocateNew);
        long epochMilli = localDateTime.atZone(zoneId).toInstant().toEpochMilli();
        long epochSecond = localDateTime.atZone(zoneId).toInstant().getEpochSecond();

        Instant microInstant = localDateTimeMicro.atZone(timestampTzZoneId).toInstant();
        long epochMicro =
                microInstant.getEpochSecond() * 1_000_000L + microInstant.getNano() / 1_000;
        Instant nanoInstant = localDateTimeNano.atZone(timestampTzZoneId).toInstant();
        long epochNano = nanoInstant.getEpochSecond() * 1_000_000_000L + nanoInstant.getNano();

        byte byteStart = 'a';

        // setVectorValue
        vectors.forEach(
                vector -> {
                    for (int i = 0; i < count; i++) {
                        String stringValue = "test" + i;
                        if (vector instanceof BitVector) {
                            ((BitVector) vector).setSafe(i, i % 2 == 0 ? 0 : 1);
                        } else if (vector instanceof TinyIntVector) {
                            int i1 = byteStart + i;
                            byteData.add((byte) i1);
                            ((TinyIntVector) vector).setSafe(i, i1);
                        } else if (vector instanceof SmallIntVector) {
                            shortData.add((short) i);
                            ((SmallIntVector) vector).setSafe(i, i);
                        } else if (vector instanceof IntVector) {
                            intData.add(i);
                            ((IntVector) vector).setSafe(i, i);
                        } else if (vector instanceof BigIntVector) {
                            longData.add((long) i);
                            ((BigIntVector) vector).setSafe(i, i);
                        } else if (vector instanceof Float4Vector) {
                            ((Float4Vector) vector).setSafe(i, floatData);
                        } else if (vector instanceof Float8Vector) {
                            ((Float8Vector) vector).setSafe(i, doubleData);
                        } else if (vector instanceof DecimalVector) {
                            ((DecimalVector) vector).setSafe(i, decimalData);
                        } else if (vector instanceof VarCharVector) {
                            stringData.add(stringValue);
                            ((VarCharVector) vector)
                                    .setSafe(i, (stringValue).getBytes(StandardCharsets.UTF_8));
                        } else if (vector instanceof TimeStampMicroVector) {
                            ((TimeStampMicroVector) vector).setSafe(i, epochMilli * 1000);
                        } else if (vector instanceof VarBinaryVector) {
                            ((VarBinaryVector) vector)
                                    .setSafe(i, (stringValue).getBytes(StandardCharsets.UTF_8));
                        } else if (vector instanceof LargeVarCharVector) {
                            ((LargeVarCharVector) vector)
                                    .setSafe(i, (stringValue).getBytes(StandardCharsets.UTF_8));
                        } else if (vector instanceof TimeStampMilliTZVector) {
                            ((TimeStampMilliTZVector) vector).setSafe(i, epochMilli);
                        } else if (vector instanceof TimeMicroVector) {
                            ((TimeMicroVector) vector).setSafe(i, epochMilli);
                        } else if (vector instanceof DateMilliVector) {
                            ((DateMilliVector) vector).setSafe(i, epochMilli);
                        } else if (vector instanceof DateDayVector) {
                            ((DateDayVector) vector)
                                    .setSafe(i, (int) localDateTime.toLocalDate().toEpochDay());
                        } else if (vector instanceof TimeStampSecVector) {
                            ((TimeStampSecVector) vector).setSafe(i, epochSecond);
                        } else if (vector instanceof TimeStampSecTZVector) {
                            ((TimeStampSecTZVector) vector).setSafe(i, epochSecond);
                        } else if (vector instanceof TimeStampMicroTZVector) {
                            TimeStampMicroTZVector timestampVector =
                                    (TimeStampMicroTZVector) vector;
                            if (i == 0) {
                                timestampVector.setNull(i);
                            } else {
                                timestampVector.setSafe(i, epochMicro);
                            }
                        } else if (vector instanceof TimeStampNanoTZVector) {
                            TimeStampNanoTZVector timestampVector = (TimeStampNanoTZVector) vector;
                            if (i == 0) {
                                timestampVector.setNull(i);
                            } else {
                                timestampVector.setSafe(i, epochNano);
                            }
                        }
                    }
                });

        // setListVectorValue
        vectors.stream()
                .filter(vector -> vector instanceof ListVector)
                .forEach(
                        vector -> {
                            ListVector listVector = (ListVector) vector;
                            String name = listVector.getField().getName();
                            UnionListWriter writer = listVector.getWriter();
                            for (int i = 0; i < count; i++) {
                                writer.startList();
                                writer.setPosition(i);
                                if ("array1".equals(name)) {
                                    List<Integer> intList = new ArrayList<>();
                                    for (int j = 0; j < 5; j++) {
                                        int i1 = j + i;
                                        writer.writeInt(i1);
                                        intList.add(i1);
                                    }
                                    writer.setValueCount(5);
                                    writer.endList();
                                    arrayData1.add(intList);
                                }
                                if ("array2".equals(name)) {
                                    List<LocalDateTime> dateTimeList = new ArrayList<>();
                                    for (int j = 0; j < 5; j++) {
                                        writer.writeTimeStampMilliTZ(epochMilli);
                                        dateTimeList.add(localDateTime);
                                    }
                                    writer.setValueCount(5);
                                    writer.endList();
                                    arrayData2.add(dateTimeList);
                                }
                            }
                        });
        // setMapVectorValue

        // setValueCount
        vectors.forEach(vector -> vector.setValueCount(count));
        List<Field> fields =
                vectors.stream().map(FieldVector::getField).collect(Collectors.toList());
        Schema schema = new Schema(fields);
        return new VectorSchemaRoot(schema, vectors, count);
    }

    private static void writeKeyAndValue(
            UnionMapWriter writer, Object value, int rowIndex, BufferAllocator allocator) {
        writer.setPosition(rowIndex);
        if (value instanceof String) {
            byte[] bytes = ((String) value).getBytes(CharsetUtil.UTF_8);
            ArrowBuf buffer = allocator.buffer(bytes.length);
            buffer.writeBytes(bytes);
            VarCharHolder holder = new VarCharHolder();
            holder.start = 0;
            holder.buffer = buffer;
            holder.end = bytes.length;
            writer.write(holder);
        } else if (value instanceof LocalDateTime) {
            LocalDateTime dateTime = (LocalDateTime) value;
            TimeMilliHolder holder = new TimeMilliHolder();
            holder.value = (int) dateTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
            writer.write(holder);
        }
    }

    @Test
    public void testSeatunnelRow() throws Exception {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream();
                ArrowStreamWriter writer =
                        new ArrowStreamWriter(
                                root, /*DictionaryProvider=*/ null, Channels.newChannel(out))) {
            writer.writeBatch();
            out.flush();
            List<SeaTunnelRow> rows = new ArrayList<>();
            try (ArrowToSeatunnelRowReader reader =
                    new ArrowToSeatunnelRowReader(out.toByteArray(), getSeatunnelRowType(true))
                            .readArrow()) {
                while (reader.hasNext()) {
                    rows.add(reader.next());
                }
                Assertions.assertEquals(10, rows.size());
            }
            // check boolean
            List<Object> actualBooleanData =
                    rows.stream().map(s -> s.getField(0)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Arrays.asList(Boolean.FALSE, Boolean.TRUE), actualBooleanData);
            // check byte
            List<Object> actualByteData =
                    rows.stream().map(s -> s.getField(1)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(byteData, actualByteData);
            // check short
            List<Object> actualShortData =
                    rows.stream().map(s -> s.getField(2)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(shortData, actualShortData);
            // check int
            List<Object> actualIntData =
                    rows.stream().map(s -> s.getField(3)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(intData, actualIntData);
            // check long
            List<Object> actualLongData =
                    rows.stream().map(s -> s.getField(4)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(longData, actualLongData);
            // check float
            List<Object> actualFloatData =
                    rows.stream().map(s -> s.getField(5)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Collections.singletonList(floatData), actualFloatData);
            // check double
            List<Object> actualDoubleData =
                    rows.stream().map(s -> s.getField(6)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Collections.singletonList(doubleData), actualDoubleData);
            // check string1
            List<Object> actualStringData =
                    rows.stream().map(s -> s.getField(7)).collect(Collectors.toList());
            Assertions.assertEquals(stringData, actualStringData);
            // check decimal
            List<Object> actualDecimalData =
                    rows.stream().map(s -> s.getField(8)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Collections.singletonList(decimalData), actualDecimalData);
            // check timestamp without tz
            List<Object> actualTimestamp1Data =
                    rows.stream().map(s -> s.getField(9)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Collections.singletonList(localDateTime), actualTimestamp1Data);
            // check string2
            List<Object> actualString2Data =
                    rows.stream().map(s -> s.getField(10)).collect(Collectors.toList());
            Assertions.assertEquals(stringData, actualString2Data);
            // check string3
            List<Object> actualString3Data =
                    rows.stream().map(s -> s.getField(11)).collect(Collectors.toList());
            Assertions.assertEquals(stringData, actualString3Data);
            // check timestamp with tz
            List<Object> actualTimestamp2Data =
                    rows.stream().map(s -> s.getField(12)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(Collections.singletonList(localDateTime), actualTimestamp2Data);
            // check time
            List<Object> actualTimeDate =
                    rows.stream().map(s -> s.getField(13)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(
                    Collections.singletonList(localDateTime.toLocalTime()), actualTimeDate);
            // check date1
            List<Object> actualDate1Data =
                    rows.stream().map(s -> s.getField(14)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(
                    Collections.singletonList(localDateTime.toLocalDate()), actualDate1Data);
            // check date2
            List<Object> actualDate2Data =
                    rows.stream().map(s -> s.getField(15)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(
                    Collections.singletonList(localDateTime.toLocalDate()), actualDate2Data);
            // check array int
            List<Object> actualArrayIntData =
                    rows.stream()
                            .map(s -> Arrays.asList((Integer[]) s.getField(16)))
                            .collect(Collectors.toList());
            Assertions.assertIterableEquals(arrayData1, actualArrayIntData);
            // check array timestamp
            List<Object> actualArrayTimestampData =
                    rows.stream()
                            .map(s -> Arrays.asList((LocalDateTime[]) s.getField(17)))
                            .collect(Collectors.toList());
            Assertions.assertIterableEquals(arrayData2, actualArrayTimestampData);
            // check SECOND timestamp without timezone
            List<Object> actualTimestampSecData =
                    rows.stream().map(s -> s.getField(18)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(
                    Collections.singletonList(localDateTime), actualTimestampSecData);

            // check SECOND timestamp with timezone
            List<Object> actualTimestampSecTzData =
                    rows.stream().map(s -> s.getField(19)).distinct().collect(Collectors.toList());
            Assertions.assertEquals(
                    Collections.singletonList(localDateTime), actualTimestampSecTzData);
            // todo check map
            // The java api has problems building MapVectors,and there are no examples on the
            // official website
            // @see https://github.com/apache/arrow/issues/44664

            // Check null microsecond timestamp with timezone
            Assertions.assertNull(rows.get(0).getField(21));

            // Check non-null microsecond timestamps with timezone
            for (int i = 1; i < rows.size(); i++) {
                Assertions.assertEquals(localDateTimeMicro, rows.get(i).getField(21));
            }

            // Check null nanosecond timestamp with timezone
            Assertions.assertNull(rows.get(0).getField(22));

            // Check non-null nanosecond timestamps with timezone
            for (int i = 1; i < rows.size(); i++) {
                Assertions.assertEquals(localDateTimeNano, rows.get(i).getField(22));
            }
        }
    }

    /**
     * Verifies that Arrow text values use the JSON runtime contract of Java strings while nullable
     * values remain null.
     */
    @Test
    public void testJsonValueConversion() throws Exception {
        String json = "{\"id\":1,\"nested\":[true,2]}";
        try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                VarCharVector jsonVector = new VarCharVector("json", allocator)) {
            jsonVector.allocateNew();
            jsonVector.setSafe(0, json.getBytes(StandardCharsets.UTF_8));
            jsonVector.setNull(1);
            jsonVector.setValueCount(2);
            try (VectorSchemaRoot jsonRoot =
                            new VectorSchemaRoot(
                                    Collections.singletonList(jsonVector.getField()),
                                    Collections.singletonList(jsonVector),
                                    2);
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    ArrowStreamWriter writer =
                            new ArrowStreamWriter(
                                    jsonRoot,
                                    /*DictionaryProvider=*/ null,
                                    Channels.newChannel(out))) {
                writer.writeBatch();
                out.flush();

                SeaTunnelRowType rowType =
                        new SeaTunnelRowType(
                                new String[] {"json"},
                                new SeaTunnelDataType[] {BasicType.JSON_TYPE});
                try (ArrowToSeatunnelRowReader reader =
                        new ArrowToSeatunnelRowReader(out.toByteArray(), rowType).readArrow()) {
                    Assertions.assertEquals(json, reader.next().getField(0));
                    Assertions.assertNull(reader.next().getField(0));
                }
            }
        }
    }

    @Test
    public void testBooleanValuesFollowDeclaredSchema() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"as_tinyint", "as_boolean", "numeric_tinyint"},
                        new SeaTunnelDataType<?>[] {
                            BasicType.BYTE_TYPE, BasicType.BOOLEAN_TYPE, BasicType.BYTE_TYPE
                        });
        try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE);
                VectorSchemaRoot vectorRoot =
                        new VectorSchemaRoot(
                                Arrays.asList(
                                        new BitVector("as_tinyint", allocator),
                                        new BitVector("as_boolean", allocator),
                                        new TinyIntVector("numeric_tinyint", allocator)));
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            vectorRoot.allocateNew();
            for (int column = 0; column < 2; column++) {
                BitVector vector = (BitVector) vectorRoot.getVector(column);
                vector.setSafe(0, 0);
                vector.setSafe(1, 1);
                vector.setNull(2);
                vector.setValueCount(3);
            }
            TinyIntVector numericVector = (TinyIntVector) vectorRoot.getVector(2);
            numericVector.setSafe(0, Byte.MIN_VALUE);
            numericVector.setSafe(1, Byte.MAX_VALUE);
            numericVector.setNull(2);
            numericVector.setValueCount(3);
            vectorRoot.setRowCount(3);
            try (ArrowStreamWriter writer = new ArrowStreamWriter(vectorRoot, null, out)) {
                writer.start();
                writer.writeBatch();
                writer.end();
            }
            try (ArrowToSeatunnelRowReader reader =
                    new ArrowToSeatunnelRowReader(out.toByteArray(), rowType).readArrow()) {
                Assertions.assertArrayEquals(
                        new Object[] {(byte) 0, false, Byte.MIN_VALUE}, reader.next().getFields());
                Assertions.assertArrayEquals(
                        new Object[] {(byte) 1, true, Byte.MAX_VALUE}, reader.next().getFields());
                Assertions.assertArrayEquals(
                        new Object[] {null, null, null}, reader.next().getFields());
                Assertions.assertFalse(reader.hasNext());
            }
        }
    }

    @Test
    public void testConvertArrowSpeed() throws Exception {
        Stopwatch stopwatch = Stopwatch.createStarted();
        int count = 1000000;
        try (RootAllocator rootAllocator = new RootAllocator(Integer.MAX_VALUE);
                VectorSchemaRoot vectorSchemaRoot =
                        buildVectorSchemaRoot(rootAllocator, count, false);
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                ArrowStreamWriter writer =
                        new ArrowStreamWriter(
                                vectorSchemaRoot,
                                /*DictionaryProvider=*/ null,
                                Channels.newChannel(out))) {
            stopwatch.stop();
            System.out.printf(
                    "build %s rows vectorSchemaRoot cost %s ms \n",
                    count, stopwatch.elapsed(java.util.concurrent.TimeUnit.MILLISECONDS));
            writer.writeBatch();
            out.flush();
            List<SeaTunnelRow> rows = new ArrayList<>();
            stopwatch.reset().start();
            SeaTunnelRowType seatunnelRowType = getSeatunnelRowType(false);
            try (ArrowToSeatunnelRowReader reader =
                    new ArrowToSeatunnelRowReader(out.toByteArray(), seatunnelRowType)
                            .readArrow()) {
                while (reader.hasNext()) {
                    rows.add(reader.next());
                }
                stopwatch.stop();
                System.out.printf(
                        "read %s rows cost %s ms ",
                        rows.size(), stopwatch.elapsed(java.util.concurrent.TimeUnit.MILLISECONDS));
                Assertions.assertEquals(count, rows.size());
            }
        }
    }

    /**
     * An arrow stream may carry more than one record batch. Every batch after the first used to
     * fail, because the conversion loop was bounded by the cumulative size of the accumulated row
     * list rather than by the row count of the batch in hand, and it indexed the arrow vector by
     * the absolute row number although the vector only ever holds the current batch.
     *
     * <p>The values are asserted in order, not just the row count. Correcting only the loop bound
     * leaves the vector indexed past its end, which arrow answers with null rather than an
     * exception, so a row count on its own would still pass while later rows came back empty.
     *
     * <p>The batch sizes are 2, then 0, then 3. The empty middle batch covers the skip branch of
     * {@link ArrowToSeatunnelRowReader#readArrow()}, which must not advance the read row count. One
     * cell of the last batch is deliberately null, so a genuine null is distinguishable from an
     * out-of-range read. A list column and a timestamp column are written across the boundary
     * because list offsets are resolved against the batch in hand, and the timestamp converters
     * read the vector through the same per-batch index. The read row count is asserted too, since
     * that is the value {@code DorisValueReader} and {@code StarRocksBeReadClient} use to advance
     * their scan offset.
     *
     * <p>This builds its own vectors rather than calling {@link #buildVectorSchemaRoot}, because
     * that helper appends to the static expectation lists shared with {@link #testSeatunnelRow}.
     */
    @Test
    public void testMultipleRecordBatchesAreReadInFull() throws Exception {
        // Absolute row 3, the second row of the final batch, is deliberately null in the long
        // column only, while its string and array stay populated. Arrow answers an index past a
        // vector's populated range with null rather than an exception, so without a known-null
        // cell a genuine null and the old out-of-range read would look the same.
        List<Long> expectedLongs = Arrays.asList(10L, 11L, 20L, null, 22L);
        List<String> expectedStrings = Arrays.asList("s0", "s1", "s2", "s3", "s4");
        // Absolute row 4, the last row of the final batch, is null in the array column. A null
        // complex cell after the boundary is what separates a genuine null from the old
        // out-of-range read for the list dispatch, the same way the long column does for the
        // scalar one, and it lands on a different row so neither null masks the other.
        List<List<Integer>> expectedArrays =
                Arrays.asList(
                        Arrays.asList(0),
                        Arrays.asList(1, 1),
                        Arrays.asList(2, 2, 2),
                        Arrays.asList(3),
                        null);
        List<LocalDateTime> expectedTimestamps =
                Arrays.asList(
                        LocalDateTime.parse("2026-01-01T00:00:00"),
                        LocalDateTime.parse("2026-01-02T01:02:03"),
                        LocalDateTime.parse("2026-01-03T04:05:06"),
                        LocalDateTime.parse("2026-01-04T07:08:09"),
                        LocalDateTime.parse("2026-01-05T10:11:12"));
        // The zero-row batch in the middle exercises the continue branch of readArrow(), which
        // skips the batch without advancing readRowCount.
        int[] batchPlan = {2, 0, 3};

        byte[] payload;
        try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
            BigIntVector longVector = new BigIntVector("multi_batch_long", allocator);
            VarCharVector stringVector = new VarCharVector("multi_batch_string", allocator);
            ListVector arrayVector = ListVector.empty("multi_batch_array", allocator);
            TimeStampMicroVector timestampVector =
                    new TimeStampMicroVector("multi_batch_timestamp", allocator);
            List<FieldVector> vectors =
                    Arrays.asList(longVector, stringVector, arrayVector, timestampVector);

            // The first batch is populated before the schema is derived, because a ListVector's
            // child type is only established once a value has gone through its writer. Deriving
            // the field from an untouched ListVector produces a stream the reader rejects.
            fillBatch(
                    longVector,
                    stringVector,
                    arrayVector,
                    timestampVector,
                    0,
                    batchPlan[0],
                    expectedLongs,
                    expectedStrings,
                    expectedArrays,
                    expectedTimestamps);
            List<Field> fields =
                    vectors.stream().map(FieldVector::getField).collect(Collectors.toList());

            try (VectorSchemaRoot multiBatchRoot =
                            new VectorSchemaRoot(new Schema(fields), vectors, batchPlan[0]);
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    ArrowStreamWriter writer =
                            new ArrowStreamWriter(
                                    multiBatchRoot,
                                    /*DictionaryProvider=*/ null,
                                    Channels.newChannel(out))) {
                writer.start();
                int written = 0;
                for (int batchIndex = 0; batchIndex < batchPlan.length; batchIndex++) {
                    int batchSize = batchPlan[batchIndex];
                    if (batchIndex > 0) {
                        fillBatch(
                                longVector,
                                stringVector,
                                arrayVector,
                                timestampVector,
                                written,
                                batchSize,
                                expectedLongs,
                                expectedStrings,
                                expectedArrays,
                                expectedTimestamps);
                    }
                    // setRowCount propagates the value count to every child vector.
                    multiBatchRoot.setRowCount(batchSize);
                    writer.writeBatch();
                    written += batchSize;
                }
                writer.end();
                out.flush();
                payload = out.toByteArray();
            }
        }

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {
                            "multi_batch_long",
                            "multi_batch_string",
                            "multi_batch_array",
                            "multi_batch_timestamp"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.LONG_TYPE,
                            BasicType.STRING_TYPE,
                            ArrayType.INT_ARRAY_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });

        List<Object> actualLongs = new ArrayList<>();
        List<Object> actualStrings = new ArrayList<>();
        List<Object> actualArrays = new ArrayList<>();
        List<Object> actualTimestamps = new ArrayList<>();
        int readRowCount;
        try (ArrowToSeatunnelRowReader reader =
                new ArrowToSeatunnelRowReader(payload, rowType).readArrow()) {
            while (reader.hasNext()) {
                SeaTunnelRow row = reader.next();
                actualLongs.add(row.getField(0));
                actualStrings.add(row.getField(1));
                // Kept null-tolerant on purpose: an out-of-range vector read comes back as a
                // null array, and the assertions below report that far more clearly than a
                // NullPointerException raised while collecting the rows would.
                Integer[] array = (Integer[]) row.getField(2);
                actualArrays.add(array == null ? null : Arrays.asList(array));
                actualTimestamps.add(row.getField(3));
            }
            readRowCount = reader.getReadRowCount();
        }

        Assertions.assertEquals(
                expectedLongs,
                actualLongs,
                "every record batch must be read, in order, with the values of its own batch");
        Assertions.assertEquals(
                expectedStrings,
                actualStrings,
                "a second column must follow the same batch boundaries");
        Assertions.assertEquals(
                expectedArrays,
                actualArrays,
                "a list column resolves offsets against its own batch, so it must cross the "
                        + "boundary with the rest");
        Assertions.assertEquals(
                expectedTimestamps,
                actualTimestamps,
                "a timestamp column is read through the same per-batch index, so it must cross "
                        + "the boundary with the rest");
        Assertions.assertNull(
                actualLongs.get(3), "the deliberately null cell must still read as null");
        Assertions.assertNotNull(
                actualStrings.get(3), "a null in one column must not blank its neighbours");
        Assertions.assertNull(
                actualArrays.get(4),
                "the deliberately null list cell must still read as null after the empty batch");
        Assertions.assertNotNull(
                actualLongs.get(4), "a null list must not blank the scalars in its own row");
        // DorisValueReader and StarRocksBeReadClient advance the BE scan offset with this value,
        // so it has to match the number of rows actually surfaced.
        Assertions.assertEquals(
                expectedLongs.size(),
                readRowCount,
                "getReadRowCount must count every row surfaced across all batches");
    }

    /**
     * A struct and a map column must also cross a record batch boundary. Both resolve the row index
     * against their own per-batch child and offset buffers, so they exercise the convertRow and
     * convertMap dispatch rather than the scalar path the other cases cover.
     */
    @Test
    public void testStructAndMapCrossRecordBatches() throws Exception {
        List<Integer> expectedStructIds = Arrays.asList(100, 101, 200, 201, 202);
        List<String> expectedStructLabels = Arrays.asList("a0", "a1", "b0", "b1", "b2");
        // Same {2, 0, 3} shape as the scalar case, so the empty middle batch exercises the
        // continue branch of readArrow() for the complex dispatch too.
        //
        // Null cells after the boundary are covered in the scalar case, by the long column and
        // by the list column. They are left out here because a null struct and a null map are
        // mishandled by their own converters today, which is a separate defect from the batch
        // boundary this test is about.
        int[] batchPlan = {2, 0, 3};

        byte[] payload;
        try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
            StructVector structVector = StructVector.empty("multi_batch_struct", allocator);
            MapVector mapVector = MapVector.empty("multi_batch_map", allocator, false);
            List<FieldVector> vectors = Arrays.asList(structVector, mapVector);

            // Both children must be written once before the schema is derived, for the same
            // reason the list column is: an untouched complex vector has no child type yet.
            fillComplexBatch(
                    structVector,
                    mapVector,
                    allocator,
                    0,
                    batchPlan[0],
                    expectedStructIds,
                    expectedStructLabels);
            List<Field> fields =
                    vectors.stream().map(FieldVector::getField).collect(Collectors.toList());

            try (VectorSchemaRoot complexRoot =
                            new VectorSchemaRoot(new Schema(fields), vectors, batchPlan[0]);
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    ArrowStreamWriter writer =
                            new ArrowStreamWriter(
                                    complexRoot,
                                    /*DictionaryProvider=*/ null,
                                    Channels.newChannel(out))) {
                writer.start();
                int written = 0;
                for (int batchIndex = 0; batchIndex < batchPlan.length; batchIndex++) {
                    int batchSize = batchPlan[batchIndex];
                    if (batchIndex > 0) {
                        fillComplexBatch(
                                structVector,
                                mapVector,
                                allocator,
                                written,
                                batchSize,
                                expectedStructIds,
                                expectedStructLabels);
                    }
                    complexRoot.setRowCount(batchSize);
                    writer.writeBatch();
                    written += batchSize;
                }
                writer.end();
                out.flush();
                payload = out.toByteArray();
            }
        }

        SeaTunnelRowType structType =
                new SeaTunnelRowType(
                        new String[] {"id", "label"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"multi_batch_struct", "multi_batch_map"},
                        new SeaTunnelDataType[] {
                            structType, new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE)
                        });

        List<Object> actualStructs = new ArrayList<>();
        List<Object> actualMaps = new ArrayList<>();
        int readRowCount;
        try (ArrowToSeatunnelRowReader reader =
                new ArrowToSeatunnelRowReader(payload, rowType).readArrow()) {
            while (reader.hasNext()) {
                SeaTunnelRow row = reader.next();
                actualStructs.add(row.getField(0));
                actualMaps.add(row.getField(1));
            }
            readRowCount = reader.getReadRowCount();
        }

        Assertions.assertEquals(
                expectedStructIds.size(),
                actualStructs.size(),
                "every struct row of every batch must be surfaced");
        for (int i = 0; i < expectedStructIds.size(); i++) {
            // An out-of-range vector read comes back as null rather than throwing, so assert
            // presence first: that is the regression, and it should not surface as a bare NPE.
            Assertions.assertNotNull(
                    actualStructs.get(i),
                    "struct at absolute row " + i + " must be read from its own batch, not null");
            // convertRow hands the struct back as a field-name keyed map, not a SeaTunnelRow.
            Map<?, ?> struct = (Map<?, ?>) actualStructs.get(i);
            Assertions.assertEquals(
                    expectedStructIds.get(i),
                    struct.get("id"),
                    "struct id at absolute row " + i + " must come from its own batch");
            Assertions.assertEquals(
                    expectedStructLabels.get(i),
                    struct.get("label"),
                    "struct label at absolute row " + i + " must come from its own batch");
        }
        for (int i = 0; i < expectedStructIds.size(); i++) {
            Assertions.assertNotNull(
                    actualMaps.get(i),
                    "map at absolute row " + i + " must be read from its own batch, not null");
            Map<?, ?> map = (Map<?, ?>) actualMaps.get(i);
            Assertions.assertEquals(
                    Collections.singletonMap("k" + i, i),
                    map,
                    "map entry at absolute row " + i + " must come from its own batch");
        }
        Assertions.assertEquals(
                expectedStructIds.size(),
                readRowCount,
                "getReadRowCount must count every row surfaced across all batches");
    }

    /** Replaces the contents of the struct and map vectors with one batch of rows. */
    private static void fillComplexBatch(
            StructVector structVector,
            MapVector mapVector,
            BufferAllocator allocator,
            int firstRow,
            int batchSize,
            List<Integer> structIds,
            List<String> structLabels) {
        structVector.reset();
        mapVector.reset();
        NullableStructWriter structWriter = structVector.getWriter();
        UnionMapWriter mapWriter = mapVector.getWriter();
        for (int i = 0; i < batchSize; i++) {
            int row = firstRow + i;
            structWriter.setPosition(i);
            structWriter.start();
            structWriter.integer("id").writeInt(structIds.get(row));
            byte[] label = structLabels.get(row).getBytes(StandardCharsets.UTF_8);
            ArrowBuf labelBuffer = allocator.buffer(label.length);
            labelBuffer.writeBytes(label);
            structWriter.varChar("label").writeVarChar(0, label.length, labelBuffer);
            labelBuffer.close();
            structWriter.end();

            mapWriter.setPosition(i);
            mapWriter.startMap();
            mapWriter.startEntry();
            byte[] key = ("k" + row).getBytes(StandardCharsets.UTF_8);
            ArrowBuf keyBuffer = allocator.buffer(key.length);
            keyBuffer.writeBytes(key);
            mapWriter.key().varChar().writeVarChar(0, key.length, keyBuffer);
            keyBuffer.close();
            mapWriter.value().integer().writeInt(row);
            mapWriter.endEntry();
            mapWriter.endMap();
        }
    }

    /** Replaces the contents of the four vectors with one batch of {@code batchSize} rows. */
    private static void fillBatch(
            BigIntVector longVector,
            VarCharVector stringVector,
            ListVector arrayVector,
            TimeStampMicroVector timestampVector,
            int firstRow,
            int batchSize,
            List<Long> longs,
            List<String> strings,
            List<List<Integer>> arrays,
            List<LocalDateTime> timestamps) {
        longVector.reset();
        stringVector.reset();
        arrayVector.reset();
        timestampVector.reset();
        UnionListWriter arrayWriter = arrayVector.getWriter();
        for (int i = 0; i < batchSize; i++) {
            int row = firstRow + i;
            Long value = longs.get(row);
            if (value == null) {
                longVector.setNull(i);
            } else {
                longVector.setSafe(i, value);
            }
            stringVector.setSafe(i, strings.get(row).getBytes(StandardCharsets.UTF_8));
            arrayWriter.setPosition(i);
            if (arrays.get(row) == null) {
                arrayWriter.writeNull();
            } else {
                arrayWriter.startList();
                for (int element : arrays.get(row)) {
                    arrayWriter.writeInt(element);
                }
                arrayWriter.endList();
            }
            // The converter reads the stored micros as UTC and shifts them into the default zone,
            // so the value is written through the same zone to round-trip on any host.
            timestampVector.setSafe(
                    i,
                    timestamps.get(row).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()
                            * 1000);
        }
        arrayWriter.setValueCount(batchSize);
    }

    /**
     * An arrow column that has no field in the SeaTunnel row type must be ignored, and it must not
     * disturb the conversion of the columns around it.
     *
     * <p>Columns are converted through a plan resolved once per column. The unmapped column is the
     * one case where no plan exists, so it is the case that would silently shift the plan of a
     * later column if the resolution went wrong. Two record batches are used because the plan is
     * reused across batches, not only within one.
     */
    @Test
    public void testArrowColumnOutsideTheSchemaIsIgnored() throws Exception {
        int[] batchPlan = {2, 2};
        List<Integer> expectedIds = Arrays.asList(1, 2, 3, 4);
        List<List<Integer>> expectedValues =
                Arrays.asList(
                        Collections.singletonList(1),
                        Arrays.asList(2, 2),
                        Arrays.asList(3, 3, 3),
                        Arrays.asList(4));

        byte[] payload;
        try (RootAllocator allocator = new RootAllocator(Integer.MAX_VALUE)) {
            IntVector idVector = new IntVector("mapped_id", allocator);
            VarCharVector unmappedVector = new VarCharVector("unmapped_extra", allocator);
            ListVector valueVector = ListVector.empty("mapped_values", allocator);
            List<FieldVector> vectors = Arrays.asList(idVector, unmappedVector, valueVector);

            // The list child type only exists after a value went through the writer, so the first
            // batch is written before the schema is derived.
            fillUnmappedBatch(
                    idVector,
                    unmappedVector,
                    valueVector,
                    0,
                    batchPlan[0],
                    expectedIds,
                    expectedValues);
            List<Field> fields =
                    vectors.stream().map(FieldVector::getField).collect(Collectors.toList());

            try (VectorSchemaRoot unmappedRoot =
                            new VectorSchemaRoot(new Schema(fields), vectors, batchPlan[0]);
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    ArrowStreamWriter writer =
                            new ArrowStreamWriter(
                                    unmappedRoot,
                                    /*DictionaryProvider=*/ null,
                                    Channels.newChannel(out))) {
                writer.start();
                int written = 0;
                for (int batchIndex = 0; batchIndex < batchPlan.length; batchIndex++) {
                    int batchSize = batchPlan[batchIndex];
                    if (batchIndex > 0) {
                        fillUnmappedBatch(
                                idVector,
                                unmappedVector,
                                valueVector,
                                written,
                                batchSize,
                                expectedIds,
                                expectedValues);
                    }
                    unmappedRoot.setRowCount(batchSize);
                    writer.writeBatch();
                    written += batchSize;
                }
                writer.end();
                out.flush();
                payload = out.toByteArray();
            }
        }

        // mapped_values is declared although the stream also carries unmapped_extra, so the extra
        // column has no field index while the following column still has one.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"mapped_id", "mapped_values"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, ArrayType.INT_ARRAY_TYPE});

        List<Object> actualIds = new ArrayList<>();
        List<Object> actualValues = new ArrayList<>();
        int readRowCount;
        try (ArrowToSeatunnelRowReader reader =
                new ArrowToSeatunnelRowReader(payload, rowType).readArrow()) {
            while (reader.hasNext()) {
                SeaTunnelRow row = reader.next();
                actualIds.add(row.getField(0));
                Integer[] values = (Integer[]) row.getField(1);
                actualValues.add(values == null ? null : Arrays.asList(values));
            }
            readRowCount = reader.getReadRowCount();
        }

        Assertions.assertEquals(expectedIds.size(), actualIds.size());
        for (int i = 0; i < expectedIds.size(); i++) {
            Assertions.assertEquals(
                    (int) expectedIds.get(i),
                    actualIds.get(i),
                    "the mapped column at absolute row " + i + " must be read");
            Assertions.assertEquals(
                    expectedValues.get(i),
                    actualValues.get(i),
                    "the column after the unmapped one must keep its own values at row " + i);
        }
        Assertions.assertEquals(expectedIds.size(), readRowCount);
    }

    /** Replaces the contents of the three vectors with one batch of rows. */
    private static void fillUnmappedBatch(
            IntVector idVector,
            VarCharVector unmappedVector,
            ListVector valueVector,
            int firstRow,
            int batchSize,
            List<Integer> ids,
            List<List<Integer>> values) {
        idVector.reset();
        unmappedVector.reset();
        valueVector.reset();
        UnionListWriter valueWriter = valueVector.getWriter();
        for (int i = 0; i < batchSize; i++) {
            int row = firstRow + i;
            idVector.setSafe(i, ids.get(row));
            unmappedVector.setSafe(i, ("extra" + row).getBytes(StandardCharsets.UTF_8));
            valueWriter.setPosition(i);
            valueWriter.startList();
            for (int element : values.get(row)) {
                valueWriter.writeInt(element);
            }
            valueWriter.endList();
        }
        valueWriter.setValueCount(batchSize);
    }

    private SeaTunnelRowType getSeatunnelRowType(boolean allType) {
        String[] fieldNames =
                seaTunnelDataTypeHolder.stream()
                        .filter(h -> allType ? h.getFlag() >= 0 : h.getFlag() == 1)
                        .map(SeaTunnelDataTypeHolder::getFieldName)
                        .toArray(String[]::new);
        SeaTunnelDataType[] seaTunnelDataTypes =
                seaTunnelDataTypeHolder.stream()
                        .filter(h -> allType ? h.getFlag() >= 0 : h.getFlag() == 1)
                        .map(SeaTunnelDataTypeHolder::getSeatunnelDataType)
                        .toArray(SeaTunnelDataType[]::new);
        return new SeaTunnelRowType(fieldNames, seaTunnelDataTypes);
    }

    @AfterAll
    public static void afterAll() throws Exception {
        try {
            if (root != null) {
                root.close();
            }
            if (rootAllocator != null) {
                rootAllocator.close();
            }
        } catch (Exception e) {
            throw new RuntimeException("failed to close arrow stream reader.", e);
        }
    }
}
