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

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

public class DefaultSeaTunnelRowDeserializerTest {

    @Test
    public void testConvertValuesAlreadyTypedInTheDocument() {
        SeaTunnelRowType rowType =
                rowType(
                        new String[] {
                            "id", "name", "age", "big", "small", "tiny", "score", "ratio", "active"
                        },
                        new SeaTunnelDataType[] {
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.DOUBLE_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.BOOLEAN_TYPE
                        });
        Map<String, Object> doc = new HashMap<>();
        doc.put("id", "1");
        doc.put("name", "jack");
        doc.put("age", 42);
        doc.put("big", 9000000000L);
        doc.put("small", 12);
        doc.put("tiny", -7);
        doc.put("score", 3.5d);
        doc.put("ratio", 1.25f);
        doc.put("active", Boolean.TRUE);

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals("1", row.getField(0));
        Assertions.assertEquals("jack", row.getField(1));
        Assertions.assertEquals(42, row.getField(2));
        Assertions.assertEquals(9000000000L, row.getField(3));
        Assertions.assertEquals((short) 12, row.getField(4));
        Assertions.assertEquals((byte) -7, row.getField(5));
        Assertions.assertEquals(3.5d, row.getField(6));
        Assertions.assertEquals(1.25f, row.getField(7));
        Assertions.assertEquals(Boolean.TRUE, row.getField(8));
    }

    @Test
    public void testLongWidenedToDoubleKeepsTheOriginalRounding() {
        SeaTunnelRowType rowType =
                rowType(new String[] {"score"}, new SeaTunnelDataType[] {BasicType.DOUBLE_TYPE});
        // 2^53 + 1 cannot be represented as a double: the direct widening must round it exactly
        // like the decimal parse it replaces, instead of promising an exact conversion.
        long beyondExactDouble = 9007199254740993L;
        Map<String, Object> doc = new HashMap<>();
        doc.put("score", beyondExactDouble);

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals(
                Double.parseDouble(String.valueOf(beyondExactDouble)), row.getField(0));
    }

    @Test
    public void testConvertStringRepresentationsKeepsParsing() {
        SeaTunnelRowType rowType =
                rowType(
                        new String[] {"age", "big", "small", "tiny", "active"},
                        new SeaTunnelDataType[] {
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.BOOLEAN_TYPE
                        });
        Map<String, Object> doc = new HashMap<>();
        doc.put("age", "42");
        doc.put("big", "9000000000");
        doc.put("small", "300");
        doc.put("tiny", "20");
        doc.put("active", "TRUE");

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals(42, row.getField(0));
        Assertions.assertEquals(9000000000L, row.getField(1));
        Assertions.assertEquals((short) 300, row.getField(2));
        Assertions.assertEquals((byte) 20, row.getField(3));
        Assertions.assertEquals(Boolean.TRUE, row.getField(4));
    }

    @Test
    public void testNullSentinelReachesOnlyNonStringColumns() {
        SeaTunnelRowType rowType =
                rowType(
                        new String[] {"name", "age"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("name", "null");
        doc.put("age", "null");

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals("null", row.getField(0));
        Assertions.assertNull(row.getField(1));
    }

    @Test
    public void testNumericValueThatDoesNotFitStillFails() {
        SeaTunnelRowType rowType =
                rowType(new String[] {"tiny"}, new SeaTunnelDataType[] {BasicType.BYTE_TYPE});
        Map<String, Object> doc = new HashMap<>();
        doc.put("tiny", 300);

        Assertions.assertThrows(
                TypesenseConnectorException.class,
                () -> new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc)));

        SeaTunnelRowType intRowType =
                rowType(new String[] {"age"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        Map<String, Object> bigDoc = new HashMap<>();
        bigDoc.put("age", 5000000000L);

        Assertions.assertThrows(
                TypesenseConnectorException.class,
                () -> new DefaultSeaTunnelRowDeserializer(intRowType).deserialize(record(bigDoc)));
    }

    @Test
    public void testDateColumnsStillAcceptEpochAndFormattedValues() {
        SeaTunnelRowType rowType =
                rowType(
                        new String[] {"day", "moment", "created"},
                        new SeaTunnelDataType[] {
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });
        Map<String, Object> doc = new HashMap<>();
        doc.put("day", "2024-01-02");
        doc.put("moment", "2024-01-02 03:04:05");
        doc.put("created", 1700000000000L);
        LocalDateTime expectedMoment = LocalDateTime.of(2024, 1, 2, 3, 4, 5);
        LocalDateTime expectedCreated =
                LocalDateTime.ofInstant(
                        Instant.ofEpochMilli(1700000000000L), ZoneId.systemDefault());

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals(LocalDate.of(2024, 1, 2), row.getField(0));
        Assertions.assertEquals(expectedMoment, row.getField(1));
        Assertions.assertEquals(expectedCreated, row.getField(2));
    }

    @Test
    public void testDecimalArrayMapAndNestedRow() {
        SeaTunnelRowType nestedType =
                rowType(
                        new String[] {"x", "y"},
                        new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
        SeaTunnelRowType rowType =
                rowType(
                        new String[] {"price", "numbers", "attributes", "nested"},
                        new SeaTunnelDataType[] {
                            new DecimalType(10, 2),
                            ArrayType.INT_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE),
                            nestedType
                        });
        Map<String, Object> doc = new HashMap<>();
        doc.put("price", "12.34");
        doc.put("numbers", Arrays.asList(1, 2, 3));
        doc.put("attributes", "{\"a\":\"1\",\"b\":\"2\"}");
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("x", "value");
        nested.put("y", 7);
        doc.put("nested", nested);

        SeaTunnelRow row = new DefaultSeaTunnelRowDeserializer(rowType).deserialize(record(doc));

        Assertions.assertEquals(new BigDecimal("12.34"), row.getField(0));
        Assertions.assertArrayEquals(new Integer[] {1, 2, 3}, (Integer[]) row.getField(1));
        Map<?, ?> attributes = (Map<?, ?>) row.getField(2);
        Assertions.assertEquals(1, attributes.get("a"));
        Assertions.assertEquals(2, attributes.get("b"));
        SeaTunnelRow nestedRow = (SeaTunnelRow) row.getField(3);
        Assertions.assertEquals("value", nestedRow.getField(0));
        Assertions.assertEquals(7, nestedRow.getField(1));
    }

    private static SeaTunnelRowType rowType(String[] names, SeaTunnelDataType[] types) {
        return new SeaTunnelRowType(names, types);
    }

    private static TypesenseRecord record(Map<String, Object> doc) {
        return new TypesenseRecord(doc);
    }
}
