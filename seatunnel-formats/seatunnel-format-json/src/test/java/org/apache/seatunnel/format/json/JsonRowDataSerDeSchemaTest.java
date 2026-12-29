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

package org.apache.seatunnel.format.json;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.common.utils.VectorUtils;
import org.apache.seatunnel.format.json.exception.SeaTunnelJsonFormatException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalQueries;
import java.util.HashMap;
import java.util.Map;
import java.util.TimeZone;

import static org.apache.seatunnel.api.table.type.ArrayType.DOUBLE_ARRAY_TYPE;
import static org.apache.seatunnel.api.table.type.ArrayType.INT_ARRAY_TYPE;
import static org.apache.seatunnel.api.table.type.ArrayType.STRING_ARRAY_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.BOOLEAN_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.BYTE_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.DOUBLE_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.FLOAT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.INT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.JSON_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.LONG_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.SHORT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import static org.apache.seatunnel.api.table.type.VectorType.VECTOR_FLOAT_TYPE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class JsonRowDataSerDeSchemaTest {

    /**
     * A literal with 20 fraction digits, i.e. more digits than a {@code double} can represent. It
     * only survives the JSON parse intact when the mapper parses floats as {@link BigDecimal}.
     */
    private static final String HIGH_PRECISION_DECIMAL_LITERAL = "3.14159265358979323846";

    private static final SeaTunnelRowType CONTAINER_ARRAY_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "arr"},
                    new SeaTunnelDataType<?>[] {INT_TYPE, INT_ARRAY_TYPE});

    private static final SeaTunnelRowType CONTAINER_MAP_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "m"},
                    new SeaTunnelDataType<?>[] {INT_TYPE, new MapType<>(STRING_TYPE, INT_TYPE)});

    private static final ArrayType<Map<String, Integer>[], Map<String, Integer>> MAP_ARRAY_TYPE =
            ArrayType.of(new MapType<>(STRING_TYPE, INT_TYPE));

    private static final MapType<String, Integer[]> ARRAY_MAP_TYPE =
            new MapType<>(STRING_TYPE, INT_ARRAY_TYPE);

    private static final SeaTunnelRowType NESTED_CONTAINER_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id", "outer", "nested"},
                    new SeaTunnelDataType<?>[] {INT_TYPE, MAP_ARRAY_TYPE, ARRAY_MAP_TYPE});

    @Test
    void testNullableMapArrayAccountingAfterDeserialization() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"items"},
                        new SeaTunnelDataType<?>[] {
                            new ArrayType<>(Map[].class, new MapType<>(STRING_TYPE, INT_TYPE))
                        });
        JsonDeserializationSchema deserializer =
                new JsonDeserializationSchema(
                        CatalogTableUtil.getCatalogTable("", "", "", "test", schema), false, false);
        byte[] json = "{\"items\":[null,{\"a\":1}]}".getBytes(StandardCharsets.UTF_8);

        SeaTunnelRow row = deserializer.deserialize(json);
        Map<?, ?>[] items = (Map<?, ?>[]) row.getField(0);
        assertNull(items[0]);
        assertEquals(1, items[1].get("a"));
        assertEquals(5, row.getBytesSize(schema));
        assertEquals(5, row.getBytesSize());
        assertEquals(5, deserializer.deserialize(json).getBytesSize());
    }

    @Test
    void testRowArrayAccountingAfterDeserialization() throws Exception {
        SeaTunnelRowType elementType =
                new SeaTunnelRowType(
                        new String[] {"value"}, new SeaTunnelDataType<?>[] {STRING_TYPE});
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"id", "items"},
                        new SeaTunnelDataType<?>[] {
                            INT_TYPE, new ArrayType<>(SeaTunnelRow[].class, elementType)
                        });
        JsonDeserializationSchema deserializer =
                new JsonDeserializationSchema(
                        CatalogTableUtil.getCatalogTable("", "", "", "test", schema), false, false);
        byte[] json =
                "{\"id\":7,\"items\":[null,{\"value\":\"abcd\"}]}".getBytes(StandardCharsets.UTF_8);

        SeaTunnelRow row = deserializer.deserialize(json);
        SeaTunnelRow[] items = (SeaTunnelRow[]) row.getField(1);
        assertNull(items[0]);
        assertEquals("abcd", items[1].getField(0));
        assertEquals(8, row.getBytesSize(schema));
        assertEquals(8, row.getBytesSize());
        assertEquals(8, deserializer.deserialize(json).getBytesSize());
    }

    @Test
    public void testTimestampTzSerializedAsSessionWallClock() {
        // Issue #10795: with serializeTimestampTzAsLocal=true (used by the Doris
        // JSON sink), the instant must be converted to the session (JVM) timezone
        // instead of stripping the value's own offset.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});

        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            JsonSerializationSchema serializationSchema =
                    new JsonSerializationSchema(rowType, true);
            // 2024-01-01T10:00:00Z == 2024-01-01T18:00:00 in Asia/Shanghai.
            SeaTunnelRow utcRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC)
                            });
            String json = new String(serializationSchema.serialize(utcRow), StandardCharsets.UTF_8);
            Assertions.assertTrue(json.contains("2024-01-01T18:00:00"), json);

            // A value already carrying the session offset keeps its wall-clock.
            SeaTunnelRow localRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 18, 0, 0, 0, ZoneOffset.ofHours(8))
                            });
            json = new String(serializationSchema.serialize(localRow), StandardCharsets.UTF_8);
            Assertions.assertTrue(json.contains("2024-01-01T18:00:00"), json);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testTimestampTzSerializedWithExplicitZoneId() {
        // When an explicit target zone is supplied, the JVM default must not affect the output
        // (issue #10795 follow-up). Run the assertion under a JVM default that does NOT match the
        // target zone to prove the explicit zone is the only thing that matters.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        JsonSerializationSchema serializationSchema =
                new JsonSerializationSchema(rowType, true, java.time.ZoneId.of("Asia/Shanghai"));

        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            // 2024-01-01T10:00:00Z == 2024-01-01T18:00:00 in Asia/Shanghai, regardless of JVM
            // default being UTC.
            SeaTunnelRow utcRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC)
                            });
            String json = new String(serializationSchema.serialize(utcRow), StandardCharsets.UTF_8);
            Assertions.assertTrue(json.contains("2024-01-01T18:00:00"), json);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    /**
     * Verifies JSON logical values retain their JSON structure and null semantics.
     *
     * <p>Explicit JSON null and an omitted SQL NULL field must remain distinguishable.
     */
    @Test
    public void testJsonLogicalTypeSerDe() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {
                            "object", "array", "string", "number", "boolean", "jsonNull", "sqlNull"
                        },
                        new SeaTunnelDataType[] {
                            JSON_TYPE, JSON_TYPE, JSON_TYPE, JSON_TYPE, JSON_TYPE, JSON_TYPE,
                            JSON_TYPE
                        });
        CatalogTable catalogTable = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);
        JsonDeserializationSchema deserializer =
                new JsonDeserializationSchema(catalogTable, false, false);
        JsonSerializationSchema serializer = new JsonSerializationSchema(schema);

        String input =
                "{\"object\":{\"id\":1},\"array\":[true,2],\"string\":\"value\",\"number\":42.5,\"boolean\":true,\"jsonNull\":null}";
        SeaTunnelRow row = deserializer.deserialize(input.getBytes(StandardCharsets.UTF_8));

        assertEquals("{\"id\":1}", row.getField(0));
        assertEquals("[true,2]", row.getField(1));
        assertEquals("\"value\"", row.getField(2));
        assertEquals("42.5", row.getField(3));
        assertEquals("true", row.getField(4));
        assertEquals("null", row.getField(5));
        assertNull(row.getField(6));

        SeaTunnelRow previousRow =
                new SeaTunnelRow(
                        new Object[] {
                            "{\"id\":1}",
                            "[true,2]",
                            "\"value\"",
                            "42.5",
                            "true",
                            "null",
                            "{\"previous\":true}"
                        });
        assertTrue(
                new String(serializer.serialize(previousRow), StandardCharsets.UTF_8)
                        .contains("\"sqlNull\":{\"previous\":true}"));

        byte[] serialized = serializer.serialize(row);
        assertEquals(
                "{\"object\":{\"id\":1},\"array\":[true,2],\"string\":\"value\",\"number\":42.5,\"boolean\":true,\"jsonNull\":null}",
                new String(serialized, StandardCharsets.UTF_8));

        SeaTunnelRow roundTrip = deserializer.deserialize(serialized);
        assertEquals("null", roundTrip.getField(5));
        assertNull(roundTrip.getField(6));
    }

    /** Both deserializer entry points and serialization must preserve nested JSON fractions. */
    @Test
    public void testJsonLogicalTypePreservesFractionalPrecision() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"amount", "payload"},
                        new SeaTunnelDataType[] {JSON_TYPE, JSON_TYPE});
        String number = "1234567890.1234567890123456789";
        String nested = "{\"values\":[" + number + "]}";
        String input = "{\"amount\":" + number + ",\"payload\":" + nested + "}";
        JsonSerializationSchema serializer = new JsonSerializationSchema(schema);
        for (JsonDeserializationSchema reader :
                new JsonDeserializationSchema[] {
                    new JsonDeserializationSchema(false, false, schema),
                    new JsonDeserializationSchema(
                            CatalogTableUtil.getCatalogTable("", "", "", "test", schema),
                            false,
                            false)
                }) {
            SeaTunnelRow row = reader.deserialize(input.getBytes(StandardCharsets.UTF_8));
            assertEquals(number, row.getField(0));
            assertEquals(nested, row.getField(1));
            assertEquals(input, new String(serializer.serialize(row), StandardCharsets.UTF_8));
        }
    }

    /**
     * Verifies invalid JSON logical values fail serialization.
     *
     * <p>Trailing tokens and incomplete documents must never reach downstream systems.
     */
    @Test
    public void testJsonLogicalTypeRejectsInvalidJson() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"payload"}, new SeaTunnelDataType[] {JSON_TYPE});
        JsonSerializationSchema serializer = new JsonSerializationSchema(schema);
        for (String invalidJson :
                new String[] {"not-json", "", "   ", "true false", "{\"incomplete\":"}) {
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {invalidJson});
            SeaTunnelRuntimeException failure =
                    assertThrows(
                            SeaTunnelRuntimeException.class,
                            () -> serializer.serialize(row),
                            "Expected invalid JSON to be rejected: " + invalidJson);
            assertTrue(failure.getMessage().contains("Invalid JSON field payload"));
            SeaTunnelRuntimeException conversion =
                    assertThrows(SeaTunnelRuntimeException.class, () -> serializer.convert(row));
            assertEquals(failure.getMessage(), conversion.getMessage());
            assertNull(failure.getCause());
            assertNull(conversion.getCause());
        }
    }

    @Test
    public void testSerDe() throws Exception {
        int intValue = 45536;
        float floatValue = 33.333F;
        long longValue = 1238123899121L;
        String name = "asdlkjasjkdla998y1122";
        LocalDate date = LocalDate.parse("1990-10-14");
        LocalTime time = LocalTime.parse("12:12:43");
        OffsetDateTime offsetDateTime = OffsetDateTime.parse("2025-09-12T23:46:25+08:00");
        Timestamp timestamp3 = Timestamp.valueOf("1990-10-14 12:12:43.123");
        Timestamp timestamp9 = Timestamp.valueOf("1990-10-14 12:12:43.123456789");
        Map<String, Long> map = new HashMap<>();
        map.put("element", 123L);

        Map<String, Integer> multiSet = new HashMap<>();
        multiSet.put("element", 2);

        Map<String, Map<String, Integer>> nestedMap = new HashMap<>();
        Map<String, Integer> innerMap = new HashMap<>();
        innerMap.put("key", 234);
        nestedMap.put("inner_map", innerMap);

        ObjectMapper objectMapper = new ObjectMapper();

        // Root
        ObjectNode root = objectMapper.createObjectNode();
        root.put("bool", true);
        root.put("int", intValue);
        root.put("longValue", longValue);
        root.put("float", floatValue);
        root.put("name", name);
        root.put("date", "1990-10-14");
        root.put("time", "12:12:43");
        root.put("timestamp_tz", "2025-09-12T23:46:25+08:00");
        root.put("timestamp3", "1990-10-14T12:12:43.123");
        root.put("timestamp9", "1990-10-14T12:12:43.123456789");
        root.putObject("map").put("element", 123);
        root.putObject("multiSet").put("element", 2);
        root.putObject("map2map").putObject("inner_map").put("key", 234);
        ObjectNode rowFieldNodes = root.deepCopy();
        rowFieldNodes.put("date", "1990-10-14T12:12:43.123");
        root.putIfAbsent("row", rowFieldNodes);

        byte[] serializedJson = objectMapper.writeValueAsBytes(root);

        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {
                            "bool",
                            "int",
                            "longValue",
                            "float",
                            "name",
                            "date",
                            "time",
                            "timestamp_tz",
                            "timestamp3",
                            "timestamp9",
                            "map",
                            "multiSet",
                            "map2map",
                            "row"
                        },
                        new SeaTunnelDataType[] {
                            BOOLEAN_TYPE,
                            INT_TYPE,
                            LONG_TYPE,
                            FLOAT_TYPE,
                            STRING_TYPE,
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.OFFSET_DATE_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            new MapType(STRING_TYPE, LONG_TYPE),
                            new MapType(STRING_TYPE, INT_TYPE),
                            new MapType(STRING_TYPE, new MapType(STRING_TYPE, INT_TYPE)),
                            new SeaTunnelRowType(
                                    new String[] {
                                        "bool",
                                        "int",
                                        "longValue",
                                        "float",
                                        "name",
                                        "date",
                                        "time",
                                        "timestamp_tz",
                                        "timestamp3",
                                        "timestamp9",
                                        "map",
                                        "multiSet",
                                        "map2map"
                                    },
                                    new SeaTunnelDataType[] {
                                        BOOLEAN_TYPE,
                                        INT_TYPE,
                                        LONG_TYPE,
                                        FLOAT_TYPE,
                                        STRING_TYPE,
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        LocalTimeType.LOCAL_TIME_TYPE,
                                        LocalTimeType.OFFSET_DATE_TIME_TYPE,
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        LocalTimeType.LOCAL_DATE_TIME_TYPE,
                                        new MapType(STRING_TYPE, LONG_TYPE),
                                        new MapType(STRING_TYPE, INT_TYPE),
                                        new MapType(STRING_TYPE, new MapType(STRING_TYPE, INT_TYPE))
                                    })
                        });
        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(catalogTables, false, false);

        SeaTunnelRow expected = new SeaTunnelRow(14);
        expected.setField(0, true);
        expected.setField(1, intValue);
        expected.setField(2, longValue);
        expected.setField(3, floatValue);
        expected.setField(4, name);
        expected.setField(5, date);
        expected.setField(6, time);
        expected.setField(7, offsetDateTime);
        expected.setField(8, timestamp3.toLocalDateTime());
        expected.setField(9, timestamp9.toLocalDateTime());
        expected.setField(10, map);
        expected.setField(11, multiSet);
        expected.setField(12, nestedMap);

        SeaTunnelRow rowFieldRow = new SeaTunnelRow(13);
        rowFieldRow.setField(0, true);
        rowFieldRow.setField(1, intValue);
        rowFieldRow.setField(2, longValue);
        rowFieldRow.setField(3, floatValue);
        rowFieldRow.setField(4, name);
        rowFieldRow.setField(5, timestamp3.toLocalDateTime());
        rowFieldRow.setField(6, time);
        rowFieldRow.setField(7, offsetDateTime);
        rowFieldRow.setField(8, timestamp3.toLocalDateTime());
        rowFieldRow.setField(9, timestamp9.toLocalDateTime());
        rowFieldRow.setField(10, map);
        rowFieldRow.setField(11, multiSet);
        rowFieldRow.setField(12, nestedMap);

        expected.setField(13, rowFieldRow);

        SeaTunnelRow seaTunnelRow = deserializationSchema.deserialize(serializedJson);
        assertEquals(expected, seaTunnelRow);

        // test serialization
        JsonSerializationSchema serializationSchema = new JsonSerializationSchema(schema);

        byte[] actualBytes = serializationSchema.serialize(seaTunnelRow);
        assertEquals(new String(serializedJson), new String(actualBytes));
    }

    @Test
    public void testSerDeMultiRows() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"f1", "f2", "f3", "f4", "f5", "f6"},
                        new SeaTunnelDataType[] {
                            INT_TYPE,
                            BOOLEAN_TYPE,
                            STRING_TYPE,
                            new MapType(STRING_TYPE, STRING_TYPE),
                            STRING_ARRAY_TYPE,
                            new SeaTunnelRowType(
                                    new String[] {"f1", "f2"},
                                    new SeaTunnelDataType[] {STRING_TYPE, INT_TYPE})
                        });

        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(catalogTables, false, false);
        JsonSerializationSchema serializationSchema = new JsonSerializationSchema(schema);

        ObjectMapper objectMapper = new ObjectMapper();

        // the first row
        {
            ObjectNode root = objectMapper.createObjectNode();
            root.put("f1", 1);
            root.put("f2", true);
            root.put("f3", "str");
            ObjectNode map = root.putObject("f4");
            map.put("hello1", "flink");
            ArrayNode array = root.putArray("f5");
            array.add("element1");
            array.add("element2");
            ObjectNode row = root.putObject("f6");
            row.put("f1", "this is row1");
            row.put("f2", 12);
            byte[] serializedJson = objectMapper.writeValueAsBytes(root);
            SeaTunnelRow rowData = deserializationSchema.deserialize(serializedJson);
            byte[] actual = serializationSchema.serialize(rowData);
            assertEquals(new String(serializedJson), new String(actual));
        }

        // the second row
        {
            ObjectNode root = objectMapper.createObjectNode();
            root.put("f1", 10);
            root.put("f2", false);
            root.put("f3", "newStr");
            ObjectNode map = root.putObject("f4");
            map.put("hello2", "json");
            ArrayNode array = root.putArray("f5");
            array.add("element3");
            array.add("element4");
            ObjectNode row = root.putObject("f6");
            row.put("f1", "this is row2");
            row.putNull("f2");
            byte[] serializedJson = objectMapper.writeValueAsBytes(root);
            SeaTunnelRow rowData = deserializationSchema.deserialize(serializedJson);
            byte[] actual = serializationSchema.serialize(rowData);
            assertEquals(new String(serializedJson), new String(actual));
        }
    }

    @Test
    public void testSerializeHeterogeneousNumericFields() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"value", "amount"},
                        new SeaTunnelDataType[] {INT_TYPE, LONG_TYPE});
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"text value", new BigDecimal("123.45")});

        assertEquals(
                "{\"value\":\"text value\",\"amount\":123.45}",
                new String(
                        new JsonSerializationSchema(schema).serialize(row),
                        StandardCharsets.UTF_8));
    }

    @Test
    public void testSerializeCrossNumericRuntimeTypes() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"c_int", "c_bigint", "c_float", "c_decimal", "c_str"},
                        new SeaTunnelDataType[] {
                            INT_TYPE, LONG_TYPE, FLOAT_TYPE, new DecimalType(10, 2), INT_TYPE
                        });
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {10L, Integer.valueOf(20), Double.valueOf(1.5D), 2.5D, "123"});

        assertEquals(
                "{\"c_int\":10,\"c_bigint\":20,\"c_float\":1.5,\"c_decimal\":2.5,\"c_str\":123}",
                new String(
                        new JsonSerializationSchema(schema).serialize(row),
                        StandardCharsets.UTF_8));
    }

    @Test
    public void testSerializeNonNumericObjectUnderNumericFieldFails() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"c_int"}, new SeaTunnelDataType[] {INT_TYPE});
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {new byte[] {1, 2}});

        SeaTunnelRuntimeException exception =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> new JsonSerializationSchema(schema).serialize(row));
        Assertions.assertTrue(exception.getCause() instanceof SeaTunnelJsonFormatException);
        Assertions.assertTrue(exception.getCause().getMessage().contains("[B"));
        SeaTunnelRuntimeException conversion =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> new JsonSerializationSchema(schema).convert(row));
        Assertions.assertTrue(conversion.getCause() instanceof SeaTunnelJsonFormatException);
        Assertions.assertTrue(conversion.getCause().getMessage().contains("[B"));
    }

    @Test
    public void testSerDeMultiRowsWithNullValues() throws Exception {
        String[] jsons =
                new String[] {
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"metrics\":{\"k1\":10.01,\"k2\":\"invalid\"}}",
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"ops\":{\"id\":\"281708d0-4092-4c21-9233-931950b6eccf\"},"
                            + "\"ids\":[1,2,3]}",
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"metrics\":{}}",
                };

        String[] expected =
                new String[] {
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"ops\":null,\"ids\":null,\"metrics\":{\"k1\":10.01,\"k2\":null}}",
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"ops\":{\"id\":\"281708d0-4092-4c21-9233-931950b6eccf\"},"
                            + "\"ids\":[1,2,3],\"metrics\":null}",
                    "{\"svt\":\"2020-02-24T12:58:09.209+0800\",\"ops\":null,\"ids\":null,\"metrics\":{}}",
                };

        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"svt", "ops", "ids", "metrics"},
                        new SeaTunnelDataType[] {
                            STRING_TYPE,
                            new SeaTunnelRowType(
                                    new String[] {"id"}, new SeaTunnelDataType[] {STRING_TYPE}),
                            INT_ARRAY_TYPE,
                            new MapType(STRING_TYPE, DOUBLE_TYPE)
                        });

        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", rowType);

        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(catalogTables, false, true);

        JsonSerializationSchema serializationSchema = new JsonSerializationSchema(rowType);

        for (int i = 0; i < jsons.length; i++) {
            String json = jsons[i];
            SeaTunnelRow row = deserializationSchema.deserialize(json.getBytes());
            String result = new String(serializationSchema.serialize(row));
            assertEquals(expected[i], result);
        }
    }

    @Test
    public void testDeserializationNullRow() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});
        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(catalogTables, true, false);
        String s = null;
        assertNull(deserializationSchema.deserialize(s));
    }

    @Test
    public void testDeserializationMissingNode() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});
        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(catalogTables, true, false);
        SeaTunnelRow rowData = deserializationSchema.deserialize("".getBytes());
        assertEquals(null, rowData);
    }

    @Test
    public void testDeserializationPassMissingField() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();

        // Root
        ObjectNode root = objectMapper.createObjectNode();
        root.put("id", 123123123);
        byte[] serializedJson = objectMapper.writeValueAsBytes(root);

        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});

        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        // pass on missing field
        final JsonDeserializationSchema deser =
                new JsonDeserializationSchema(catalogTables, false, false);

        SeaTunnelRow expected = new SeaTunnelRow(1);
        SeaTunnelRow actual = deser.deserialize(serializedJson);
        assertEquals(expected, actual);
    }

    @Test
    public void testDeserializationMissingField() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();

        // Root
        ObjectNode root = objectMapper.createObjectNode();
        root.put("id", 123123123);
        byte[] serializedJson = objectMapper.writeValueAsBytes(root);

        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});

        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        // fail on missing field
        final JsonDeserializationSchema deser =
                new JsonDeserializationSchema(catalogTables, true, false);

        SeaTunnelRuntimeException expected =
                CommonError.jsonOperationError("Common", root.toString());
        SeaTunnelRuntimeException actual =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> {
                            deser.deserialize(serializedJson);
                        },
                        "expecting exception message: " + expected.getMessage());
        assertEquals(actual.getMessage(), expected.getMessage());

        SeaTunnelRuntimeException expectedCause =
                CommonError.jsonOperationError("Common", "Field $.name in " + root.toString());
        Throwable cause = actual.getCause();
        assertEquals(cause.getClass(), expectedCause.getClass());
        assertEquals(cause.getMessage(), expectedCause.getMessage());
    }

    @Test
    public void testDeserializationIgnoreParseError() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();

        // Root
        ObjectNode root = objectMapper.createObjectNode();
        root.put("id", 123123123);
        byte[] serializedJson = objectMapper.writeValueAsBytes(root);

        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});
        SeaTunnelRow expected = new SeaTunnelRow(1);
        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        // ignore on parse error
        final JsonDeserializationSchema deser =
                new JsonDeserializationSchema(catalogTables, false, true);
        assertEquals(expected, deser.deserialize(serializedJson));
    }

    @Test
    public void testDeserializationFailOnMissingFieldIgnoreParseError() throws Exception {
        String errorMessage =
                "ErrorCode:[COMMON-06], ErrorDescription:[Illegal argument] - JSON format doesn't support failOnMissingField and ignoreParseErrors are both enabled.";

        SeaTunnelJsonFormatException actual =
                assertThrows(
                        SeaTunnelJsonFormatException.class,
                        () -> {
                            new JsonDeserializationSchema(null, true, true);
                        },
                        "expecting exception message: " + errorMessage);
        assertEquals(actual.getMessage(), errorMessage);
    }

    @Test
    public void testDeserializationNoJson() throws Exception {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(new String[] {"name"}, new SeaTunnelDataType[] {STRING_TYPE});

        CatalogTable catalogTables = CatalogTableUtil.getCatalogTable("", "", "", "test", schema);

        String noJson = "{]";
        final JsonDeserializationSchema deser =
                new JsonDeserializationSchema(catalogTables, false, false);
        SeaTunnelRuntimeException expected = CommonError.jsonOperationError("Common", noJson);

        SeaTunnelRuntimeException actual =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> {
                            deser.deserialize(noJson);
                        },
                        "expecting exception message: " + expected.getMessage());

        assertEquals(actual.getMessage(), expected.getMessage());

        actual =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> {
                            deser.deserialize(noJson.getBytes());
                        },
                        "expecting exception message: " + expected.getMessage());

        assertEquals(actual.getMessage(), expected.getMessage());
    }

    @Test
    public void testMapConverterKeyType() throws JsonProcessingException {
        MapType<String, String> stringKeyMapType = new MapType<>(STRING_TYPE, STRING_TYPE);
        MapType<Boolean, String> booleanKeyMapType = new MapType<>(BOOLEAN_TYPE, STRING_TYPE);
        MapType<Byte, String> tinyintKeyMapType = new MapType<>(BYTE_TYPE, STRING_TYPE);
        MapType<Short, String> smallintKeyMapType = new MapType<>(SHORT_TYPE, STRING_TYPE);
        MapType<Integer, String> intKeyMapType = new MapType<>(INT_TYPE, STRING_TYPE);
        MapType<Long, String> bigintKeyMapType = new MapType<>(LONG_TYPE, STRING_TYPE);
        MapType<Float, String> floatKeyMapType = new MapType<>(FLOAT_TYPE, STRING_TYPE);
        MapType<Double, String> doubleKeyMapType = new MapType<>(DOUBLE_TYPE, STRING_TYPE);
        MapType<LocalDate, String> dateKeyMapType =
                new MapType<>(LocalTimeType.LOCAL_DATE_TYPE, STRING_TYPE);
        MapType<LocalTime, String> timeKeyMapType =
                new MapType<>(LocalTimeType.LOCAL_TIME_TYPE, STRING_TYPE);
        MapType<LocalDateTime, String> timestampKeyMapType =
                new MapType<>(LocalTimeType.LOCAL_DATE_TIME_TYPE, STRING_TYPE);
        MapType<BigDecimal, String> decimalKeyMapType =
                new MapType<>(new DecimalType(10, 2), STRING_TYPE);

        JsonToRowConverters converters = new JsonToRowConverters(true, false);

        JsonToRowConverters.JsonToObjectConverter stringConverter =
                converters.createConverter(stringKeyMapType);
        JsonToRowConverters.JsonToObjectConverter booleanConverter =
                converters.createConverter(booleanKeyMapType);
        JsonToRowConverters.JsonToObjectConverter tinyintConverter =
                converters.createConverter(tinyintKeyMapType);
        JsonToRowConverters.JsonToObjectConverter smallintConverter =
                converters.createConverter(smallintKeyMapType);
        JsonToRowConverters.JsonToObjectConverter intConverter =
                converters.createConverter(intKeyMapType);
        JsonToRowConverters.JsonToObjectConverter bigintConverter =
                converters.createConverter(bigintKeyMapType);
        JsonToRowConverters.JsonToObjectConverter floatConverter =
                converters.createConverter(floatKeyMapType);
        JsonToRowConverters.JsonToObjectConverter doubleConverter =
                converters.createConverter(doubleKeyMapType);
        JsonToRowConverters.JsonToObjectConverter dateConverter =
                converters.createConverter(dateKeyMapType);
        JsonToRowConverters.JsonToObjectConverter timeConverter =
                converters.createConverter(timeKeyMapType);
        JsonToRowConverters.JsonToObjectConverter timestampConverter =
                converters.createConverter(timestampKeyMapType);
        JsonToRowConverters.JsonToObjectConverter decimalConverter =
                converters.createConverter(decimalKeyMapType);

        assertMapKeyType("{\"abc\": \"xxx\"}", stringConverter, "abc", "stringConverter");
        assertMapKeyType("{\"false\": \"xxx\"}", booleanConverter, false, "booleanConverter");
        assertMapKeyType("{\"1\": \"xxx\"}", tinyintConverter, (byte) 1, "tinyintConverter");
        assertMapKeyType("{\"12\": \"xxx\"}", smallintConverter, (short) 12, "smallintConverter");
        assertMapKeyType("{\"123\": \"xxx\"}", intConverter, 123, "intConverter");
        assertMapKeyType("{\"12345\": \"xxx\"}", bigintConverter, 12345L, "bigintConverter");
        assertMapKeyType("{\"1.0001\": \"xxx\"}", floatConverter, 1.0001f, "floatConverter");
        assertMapKeyType("{\"999.9999\": \"xxx\"}", doubleConverter, 999.9999, "doubleConverter");
        assertMapKeyType(
                "{\"9999.23\": \"xxx\"}",
                decimalConverter,
                BigDecimal.valueOf(9999.23),
                "decimalConverter");

        LocalDate date =
                DateTimeFormatter.ISO_LOCAL_DATE
                        .parse("2024-01-26")
                        .query(TemporalQueries.localDate());
        assertMapKeyType(
                "{\"2024-01-26\": \"xxx\"}", dateConverter, date, "iso_local_date_string_map");

        LocalTime time =
                JsonToRowConverters.TIME_FORMAT
                        .parse("12:00:12.001")
                        .query(TemporalQueries.localTime());
        assertMapKeyType(
                "{\"12:00:12.001\": \"xxx\"}", timeConverter, time, "time_format_string_map");

        LocalDateTime timestamp = LocalDateTime.of(date, time);
        assertMapKeyType(
                "{\"2024-01-26T12:00:12.001\": \"xxx\"}",
                timestampConverter,
                timestamp,
                "timestamp_string_map");
    }

    private void assertMapKeyType(
            String payload,
            JsonToRowConverters.JsonToObjectConverter converter,
            Object expect,
            String fieldName)
            throws JsonProcessingException {
        JsonNode keyMapNode = JsonUtils.stringToJsonNode(payload);
        Map<?, ?> keyMap = (Map<?, ?>) converter.convert(keyMapNode, fieldName);
        assertEquals(expect, keyMap.keySet().iterator().next());
    }

    @Test
    public void testFloatVectorConverter() throws JsonProcessingException {
        JsonToRowConverters converters = new JsonToRowConverters(true, false);
        JsonToRowConverters.JsonToObjectConverter converter =
                converters.createConverter(VECTOR_FLOAT_TYPE);

        ByteBuffer result =
                (ByteBuffer)
                        converter.convert(
                                JsonUtils.stringToJsonNode("[0.1, 0.2, 0.3, 0.4]"), "vector");

        assertArrayEquals(new Float[] {0.1f, 0.2f, 0.3f, 0.4f}, VectorUtils.toFloatArray(result));
    }

    @Test
    public void testFloatVectorConverterRejectsInvalidElement() throws JsonProcessingException {
        JsonToRowConverters converters = new JsonToRowConverters(true, false);
        JsonToRowConverters.JsonToObjectConverter converter =
                converters.createConverter(VECTOR_FLOAT_TYPE);

        SeaTunnelJsonFormatException exception =
                assertThrows(
                        SeaTunnelJsonFormatException.class,
                        () ->
                                converter.convert(
                                        JsonUtils.stringToJsonNode("[0.1, null]"), "vector"));

        assertTrue(exception.getMessage().contains("element at index 1"));
    }

    @Test
    public void testParseUnsupportedDateTimeFormat() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"date_field"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.LOCAL_DATE_TYPE});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);
        String content = "{\"date_field\":\"2022-092-24\"}";
        SeaTunnelRuntimeException exception =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> deserializationSchema.deserialize(content.getBytes()));
        Assertions.assertEquals(
                "ErrorCode:[COMMON-32], ErrorDescription:[The date format '2022-092-24' of field 'date_field' is not supported. Please check the date format.]",
                exception.getCause().getCause().getMessage());

        SeaTunnelRowType rowType2 =
                new SeaTunnelRowType(
                        new String[] {"timestamp_field"},
                        new SeaTunnelDataType<?>[] {
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema2 =
                new JsonDeserializationSchema(false, false, rowType2);
        String content2 = "{\"timestamp_field\": \"2022-09-24-22:45:00\"}";
        SeaTunnelRuntimeException exception2 =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> deserializationSchema2.deserialize(content2.getBytes()));
        Assertions.assertEquals(
                "ErrorCode:[COMMON-33], ErrorDescription:[The datetime format '2022-09-24-22:45:00' of field 'timestamp_field' is not supported. Please check the datetime format.]",
                exception2.getCause().getCause().getMessage());
    }

    @Test
    public void testSerializationWithNullValue() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {
                            "bool", "int", "longValue", "float", "name", "date", "time", "timestamp"
                        },
                        new SeaTunnelDataType[] {
                            BOOLEAN_TYPE,
                            INT_TYPE,
                            LONG_TYPE,
                            FLOAT_TYPE,
                            STRING_TYPE,
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE
                        });

        Object[] fields = new Object[] {null, null, null, null, null, null, null, null};
        SeaTunnelRow expected = new SeaTunnelRow(fields);
        assertEquals(
                "{\"bool\":\"\\\\N\",\"int\":\"\\\\N\",\"longValue\":\"\\\\N\",\"float\":\"\\\\N\",\"name\":\"\\\\N\",\"date\":\"\\\\N\",\"time\":\"\\\\N\",\"timestamp\":\"\\\\N\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(expected)));
    }

    @Test
    public void testSerializationWithMapHasNonStringKey() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"mapii", "mapbb"},
                        new SeaTunnelDataType[] {
                            new MapType(INT_TYPE, INT_TYPE), new MapType(BOOLEAN_TYPE, INT_TYPE)
                        });
        Map<Integer, Integer> mapII = new HashMap<>();
        mapII.put(1, 2);

        Map<Boolean, Integer> mapBI = new HashMap<>();
        mapBI.put(true, 3);

        Object[] fields = new Object[] {mapII, mapBI};
        SeaTunnelRow expected = new SeaTunnelRow(fields);
        assertEquals(
                "{\"mapii\":{\"1\":2},\"mapbb\":{\"true\":3}}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(expected)));
    }

    @Test
    public void testSerializationWithTimestamp() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"timestamp"},
                        new SeaTunnelDataType[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});
        LocalDateTime timestamp = LocalDateTime.of(2022, 9, 24, 22, 45, 0, 123456000);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {timestamp});
        assertEquals(
                "{\"timestamp\":\"2022-09-24T22:45:00.123456\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(row)));

        timestamp = LocalDateTime.of(2022, 9, 24, 22, 45, 0, 0);
        row = new SeaTunnelRow(new Object[] {timestamp});
        assertEquals(
                "{\"timestamp\":\"2022-09-24T22:45:00\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(row)));

        timestamp = LocalDateTime.of(2022, 9, 24, 22, 45, 0, 1000);
        row = new SeaTunnelRow(new Object[] {timestamp});
        assertEquals(
                "{\"timestamp\":\"2022-09-24T22:45:00.000001\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(row)));

        timestamp = LocalDateTime.of(2022, 9, 24, 22, 45, 0, 123456);
        row = new SeaTunnelRow(new Object[] {timestamp});
        assertEquals(
                "{\"timestamp\":\"2022-09-24T22:45:00.000123456\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(row)));

        schema =
                new SeaTunnelRowType(
                        new String[] {"timestamp_tz"},
                        new SeaTunnelDataType[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        OffsetDateTime offsetDateTime = OffsetDateTime.parse("2025-09-12T23:46:25+08:00");
        row = new SeaTunnelRow(new Object[] {offsetDateTime});
        assertEquals(
                "{\"timestamp_tz\":\"2025-09-12T23:46:25+08:00\"}",
                new String(new JsonSerializationSchema(schema, "\\N").serialize(row)));
    }

    @Test
    public void testSerializationWithNumber() throws JsonProcessingException {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"id", "code", "fe_result"},
                        new SeaTunnelDataType[] {INT_TYPE, STRING_TYPE, new DecimalType(10, 2)});
        JsonSerializationSchema jsonSerializationSchema =
                new JsonSerializationSchema(schema, StandardCharsets.UTF_8.name());
        Object[] fields = new Object[] {1, "1001015", BigDecimal.valueOf(80.00)};
        SeaTunnelRow row = new SeaTunnelRow(fields);
        byte[] serialize = jsonSerializationSchema.serialize(row);
        JsonNode jsonNode = new ObjectMapper().readTree(new String(serialize));
        assertEquals(1, jsonNode.get("id").asInt());
        assertEquals("1001015", jsonNode.get("code").asText());
        assertEquals(0, BigDecimal.valueOf(80).compareTo(jsonNode.get("fe_result").decimalValue()));
    }

    @Test
    public void testMultipleDateColumnsWithDifferentFormats() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"date_dash", "date_dot"},
                        new SeaTunnelDataType<?>[] {
                            LocalTimeType.LOCAL_DATE_TYPE, LocalTimeType.LOCAL_DATE_TYPE
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        String json = "{\"date_dash\":\"2024-01-15\",\"date_dot\":\"2024.06.20\"}";
        SeaTunnelRow row = deserializationSchema.deserialize(json.getBytes());

        assertEquals(LocalDate.of(2024, 1, 15), row.getField(0));
        assertEquals(LocalDate.of(2024, 6, 20), row.getField(1));
    }

    @Test
    public void testTimestampFieldSupportsMixedPrecisionAcrossRows() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"timestamp_field"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.LOCAL_DATE_TIME_TYPE});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow secondPrecisionRow =
                deserializationSchema.deserialize(
                        "{\"timestamp_field\":\"2022-09-24T22:45:00\"}".getBytes());
        SeaTunnelRow fractionalPrecisionRow =
                deserializationSchema.deserialize(
                        "{\"timestamp_field\":\"2022-09-24T22:45:00.123\"}".getBytes());

        assertEquals(LocalDateTime.of(2022, 9, 24, 22, 45, 0), secondPrecisionRow.getField(0));
        assertEquals(
                LocalDateTime.of(2022, 9, 24, 22, 45, 0, 123_000_000),
                fractionalPrecisionRow.getField(0));
    }

    @Test
    public void testDeserializeHighPrecisionScalarDecimalKeepsExactValue() throws IOException {
        // Scalar and nested DECIMAL values must preserve the same fractional digits.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amount"},
                        new SeaTunnelDataType<?>[] {new DecimalType(38, 20)});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amount\":" + HIGH_PRECISION_DECIMAL_LITERAL + "}")
                                .getBytes(StandardCharsets.UTF_8));

        assertEquals(
                0,
                new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL)
                        .compareTo((BigDecimal) row.getField(0)),
                "scalar DECIMAL must keep the exact input precision");
    }

    @Test
    public void testDeserializeHighPrecisionDecimalArrayKeepsExactValue() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amounts"},
                        new SeaTunnelDataType<?>[] {
                            ArrayType.of(new DecimalType(38, 20)),
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amounts\":[" + HIGH_PRECISION_DECIMAL_LITERAL + "]}")
                                .getBytes(StandardCharsets.UTF_8));

        BigDecimal[] amounts = (BigDecimal[]) row.getField(0);
        assertEquals(
                0,
                new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL).compareTo(amounts[0]),
                "DECIMAL element of ARRAY<DECIMAL> must keep the exact input precision");
    }

    @Test
    public void testDeserializeHighPrecisionDecimalNestedArrayKeepsExactValue() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"matrix"},
                        new SeaTunnelDataType<?>[] {
                            ArrayType.of(ArrayType.of(new DecimalType(38, 20))),
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        "{\"matrix\":[[1.23456789012345678901]]}".getBytes(StandardCharsets.UTF_8));

        BigDecimal[][] matrix = (BigDecimal[][]) row.getField(0);
        assertEquals(
                0,
                new BigDecimal("1.23456789012345678901").compareTo(matrix[0][0]),
                "DECIMAL element of ARRAY<ARRAY<DECIMAL>> must keep the exact input precision");
    }

    @Test
    public void testDeserializeHighPrecisionDecimalRowInArrayKeepsExactValue() throws IOException {
        SeaTunnelRowType elementRowType =
                new SeaTunnelRowType(
                        new String[] {"amount"},
                        new SeaTunnelDataType<?>[] {new DecimalType(38, 20)});
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"entries"},
                        new SeaTunnelDataType<?>[] {ArrayType.of(elementRowType)});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        "{\"entries\":[{\"amount\":9.87654321098765432109}]}"
                                .getBytes(StandardCharsets.UTF_8));

        SeaTunnelRow[] entries = (SeaTunnelRow[]) row.getField(0);
        assertEquals(
                0,
                new BigDecimal("9.87654321098765432109")
                        .compareTo((BigDecimal) entries[0].getField(0)),
                "DECIMAL field of ROW inside ARRAY<ROW<DECIMAL>> must keep the exact precision");
    }

    @Test
    public void testDeserializeHighPrecisionDecimalArrayWithScalarDecimalSibling()
            throws IOException {
        // Adding a scalar DECIMAL sibling must not change the precision of array elements.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amount", "amounts"},
                        new SeaTunnelDataType<?>[] {
                            new DecimalType(38, 20), ArrayType.of(new DecimalType(38, 20)),
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amount\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + ",\"amounts\":["
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "]}")
                                .getBytes(StandardCharsets.UTF_8));

        BigDecimal expected = new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL);
        assertEquals(0, expected.compareTo((BigDecimal) row.getField(0)));
        assertEquals(0, expected.compareTo(((BigDecimal[]) row.getField(1))[0]));
    }

    @Test
    public void testDeserializeNonDecimalArraysControl() throws IOException {
        // Control: without any DECIMAL column the mapper keeps its default configuration and the
        // non decimal array values must be unchanged.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ints", "doubles", "labels"},
                        new SeaTunnelDataType<?>[] {
                            INT_ARRAY_TYPE, DOUBLE_ARRAY_TYPE, STRING_ARRAY_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        "{\"ints\":[1,2,3],\"doubles\":[1.5,2.25],\"labels\":[\"a\",\"b\"]}"
                                .getBytes(StandardCharsets.UTF_8));

        assertArrayEquals(new Integer[] {1, 2, 3}, (Integer[]) row.getField(0));
        assertArrayEquals(new Double[] {1.5, 2.25}, (Double[]) row.getField(1));
        assertArrayEquals(new String[] {"a", "b"}, (String[]) row.getField(2));
    }

    @Test
    public void testStringFieldAlongsideScalarDecimalUsesExactNumericText() throws IOException {
        // Documents the global nature of USE_BIG_DECIMAL_FOR_FLOATS: once any DECIMAL enables it, a
        // STRING field that carries a bare numeric token is rendered from the BigDecimal node.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amount", "label"},
                        new SeaTunnelDataType<?>[] {new DecimalType(38, 20), STRING_TYPE});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amount\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + ",\"label\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "}")
                                .getBytes(StandardCharsets.UTF_8));

        assertEquals(HIGH_PRECISION_DECIMAL_LITERAL, row.getField(1));
    }

    @Test
    public void testStringFieldAlongsideDecimalArrayKeepsExactNumericText() throws IOException {
        // The document-wide decimal parser also formats numeric STRING fields;
        // quoted strings retain their original text.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amounts", "label"},
                        new SeaTunnelDataType<?>[] {
                            ArrayType.of(new DecimalType(38, 20)), STRING_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow bareNumberRow =
                deserializationSchema.deserialize(
                        ("{\"amounts\":[1.5],\"label\":" + HIGH_PRECISION_DECIMAL_LITERAL + "}")
                                .getBytes(StandardCharsets.UTF_8));

        assertEquals(
                0,
                new BigDecimal("1.5").compareTo(((BigDecimal[]) bareNumberRow.getField(0))[0]),
                "the DECIMAL element keeps its exact value");
        assertEquals(
                HIGH_PRECISION_DECIMAL_LITERAL,
                bareNumberRow.getField(1),
                "a bare number in a STRING sibling keeps the exact numeric text");

        // A quoted string is never re-rendered from a numeric node, so it stays untouched.
        SeaTunnelRow quotedRow =
                deserializationSchema.deserialize(
                        ("{\"amounts\":[1.5],\"label\":\"" + HIGH_PRECISION_DECIMAL_LITERAL + "\"}")
                                .getBytes(StandardCharsets.UTF_8));
        assertEquals(HIGH_PRECISION_DECIMAL_LITERAL, quotedRow.getField(1));

        // Control: a schema without any DECIMAL keeps the default mapper configuration.
        JsonDeserializationSchema noDecimalSchema =
                new JsonDeserializationSchema(
                        false,
                        false,
                        new SeaTunnelRowType(
                                new String[] {"label"}, new SeaTunnelDataType<?>[] {STRING_TYPE}));
        assertEquals(
                "1.5",
                noDecimalSchema
                        .deserialize("{\"label\":1.5}".getBytes(StandardCharsets.UTF_8))
                        .getField(0));
    }

    @Test
    public void testStringObjectAlongsideDecimalArrayKeepsNestedDigits() throws IOException {
        // A JSON object captured as STRING is rendered from its nodes, so the document-wide decimal
        // parser also keeps every digit of the numbers nested in it, both in nested objects and in
        // nested arrays.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amounts", "raw"},
                        new SeaTunnelDataType<?>[] {
                            ArrayType.of(new DecimalType(38, 20)), STRING_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amounts\":["
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "],\"raw\":{\"pi\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + ",\"history\":["
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "],\"quoted\":\"1e-10\"}}")
                                .getBytes(StandardCharsets.UTF_8));

        assertEquals(
                0,
                new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL)
                        .compareTo(((BigDecimal[]) row.getField(0))[0]),
                "the DECIMAL element keeps its exact value");
        assertEquals(
                "{\"pi\":"
                        + HIGH_PRECISION_DECIMAL_LITERAL
                        + ",\"history\":["
                        + HIGH_PRECISION_DECIMAL_LITERAL
                        + "],\"quoted\":\"1e-10\"}",
                row.getField(1),
                "an object captured as STRING keeps every digit of its nested numbers");
    }

    @Test
    public void testStringArrayAlongsideDecimalArrayKeepsNestedDigits() throws IOException {
        // A JSON array captured as STRING is rendered from its nodes as well. Small exponents are
        // re-rendered in exponent notation: the decimal value of 1e-10 is written as 1E-10, whereas
        // the double parser would write 1.0E-10.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amounts", "raw"},
                        new SeaTunnelDataType<?>[] {
                            ArrayType.of(new DecimalType(38, 20)), STRING_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amounts\":[1e-10,"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "],\"raw\":[1e-10,{\"pi\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "},\"1e-10\"]}")
                                .getBytes(StandardCharsets.UTF_8));

        BigDecimal[] amounts = (BigDecimal[]) row.getField(0);
        assertEquals(
                0,
                new BigDecimal("1e-10").compareTo(amounts[0]),
                "the small exponent keeps its exact decimal value");
        assertEquals(
                0,
                new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL).compareTo(amounts[1]),
                "the high precision element keeps every digit");
        assertEquals(
                "[1E-10,{\"pi\":" + HIGH_PRECISION_DECIMAL_LITERAL + "},\"1e-10\"]",
                row.getField(1),
                "an array captured as STRING keeps the decimal rendering of its numbers");
    }

    @Test
    public void testStringContainersWithoutDecimalKeepDoubleRendering() throws IOException {
        // Control: without any DECIMAL column the mapper keeps parsing floats as double, so a JSON
        // object or array captured as STRING keeps the double rendering it had before this fix.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"doubles", "raw_object", "raw_array"},
                        new SeaTunnelDataType<?>[] {
                            DOUBLE_ARRAY_TYPE, STRING_TYPE, STRING_TYPE,
                        });
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"doubles\":[1.5,2.25],\"raw_object\":{\"pi\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "},\"raw_array\":[1e-10]}")
                                .getBytes(StandardCharsets.UTF_8));

        assertArrayEquals(new Double[] {1.5, 2.25}, (Double[]) row.getField(0));
        assertEquals(
                "{\"pi\":3.141592653589793}",
                row.getField(1),
                "without DECIMAL a nested number keeps the double rendering");
        assertEquals(
                "[1.0E-10]",
                row.getField(2),
                "without DECIMAL a nested small exponent keeps the double rendering");
    }

    @Test
    public void testStringObjectAlongsideScalarDecimalKeepsNestedDigits() throws IOException {
        // A scalar DECIMAL already enabled the document-wide decimal parser before this array fix,
        // so this container rendering predates it and must stay identical.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"amount", "raw"},
                        new SeaTunnelDataType<?>[] {new DecimalType(38, 20), STRING_TYPE});
        JsonDeserializationSchema deserializationSchema =
                new JsonDeserializationSchema(false, false, rowType);

        SeaTunnelRow row =
                deserializationSchema.deserialize(
                        ("{\"amount\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + ",\"raw\":{\"pi\":"
                                        + HIGH_PRECISION_DECIMAL_LITERAL
                                        + "}}")
                                .getBytes(StandardCharsets.UTF_8));

        assertEquals(
                0,
                new BigDecimal(HIGH_PRECISION_DECIMAL_LITERAL)
                        .compareTo((BigDecimal) row.getField(0)),
                "the scalar DECIMAL keeps its exact value");
        assertEquals(
                "{\"pi\":" + HIGH_PRECISION_DECIMAL_LITERAL + "}",
                row.getField(1),
                "a scalar DECIMAL renders the nested number exactly like an array DECIMAL does");
    }

    @Test
    public void testArrayFieldRejectsNonArrayNodeInStrictMode() {
        JsonDeserializationSchema schema =
                new JsonDeserializationSchema(false, false, CONTAINER_ARRAY_ROW_TYPE);
        final String[] payloads = {
            "{\"id\":7,\"arr\":\"abc\"}",
            "{\"id\":7,\"arr\":42}",
            "{\"id\":7,\"arr\":true}",
            "{\"id\":7,\"arr\":{\"k\":1}}"
        };
        Assertions.assertAll(
                "ARRAY field must reject non-array JSON nodes in strict mode",
                () ->
                        assertContainerTypeRejectedInStrictMode(
                                schema, payloads[0], "'arr'", "ARRAY"),
                () ->
                        assertContainerTypeRejectedInStrictMode(
                                schema, payloads[1], "'arr'", "ARRAY"),
                () ->
                        assertContainerTypeRejectedInStrictMode(
                                schema, payloads[2], "'arr'", "ARRAY"),
                () ->
                        assertContainerTypeRejectedInStrictMode(
                                schema, payloads[3], "'arr'", "ARRAY"));
    }

    @Test
    public void testArrayFieldRejectsNonArrayNodeInLenientMode() throws Exception {
        JsonDeserializationSchema schema =
                new JsonDeserializationSchema(false, true, CONTAINER_ARRAY_ROW_TYPE);
        final String[] payloads = {
            "{\"id\":7,\"arr\":\"abc\"}",
            "{\"id\":7,\"arr\":42}",
            "{\"id\":7,\"arr\":true}",
            "{\"id\":7,\"arr\":{\"k\":1}}"
        };
        Assertions.assertAll(
                "ARRAY field must be null for non-array JSON nodes in lenient mode",
                () -> assertContainerFieldNullInLenientMode(schema, payloads[0]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[1]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[2]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[3]));
    }

    @Test
    public void testArrayFieldAcceptsArrayNodeInBothModes() throws Exception {
        String[] payloads = {
            "{\"id\":7,\"arr\":[]}",
            "{\"id\":\"7\",\"arr\":[1,2]}",
            "{\"id\":7,\"arr\":[1,null]}",
            "{\"id\":7,\"arr\":null}"
        };
        Object[] expected = {new Integer[0], new Integer[] {1, 2}, new Integer[] {1, null}, null};
        for (boolean ignoreErrors : new boolean[] {false, true}) {
            JsonDeserializationSchema schema =
                    new JsonDeserializationSchema(false, ignoreErrors, CONTAINER_ARRAY_ROW_TYPE);
            for (int i = 0; i < payloads.length; i++) {
                String payload = payloads[i];
                String message = payload + " (ignoreErrors=" + ignoreErrors + ")";
                SeaTunnelRow rowFromBytes =
                        schema.deserialize(payload.getBytes(StandardCharsets.UTF_8));
                SeaTunnelRow rowFromString = schema.deserialize(payload);
                Assertions.assertNotNull(rowFromBytes, message);
                Assertions.assertNotNull(rowFromString, message);
                assertEquals(7, rowFromBytes.getField(0), message);
                assertEquals(rowFromBytes.getField(0), rowFromString.getField(0), message);
                if (expected[i] == null) {
                    assertNull(rowFromBytes.getField(1), message);
                    assertNull(rowFromString.getField(1), message);
                } else {
                    assertArrayEquals(
                            (Integer[]) expected[i], (Integer[]) rowFromBytes.getField(1), message);
                    assertArrayEquals(
                            (Integer[]) expected[i],
                            (Integer[]) rowFromString.getField(1),
                            message);
                }
            }
        }
    }

    @Test
    public void testMapFieldRejectsNonObjectNodeInStrictMode() {
        JsonDeserializationSchema schema =
                new JsonDeserializationSchema(false, false, CONTAINER_MAP_ROW_TYPE);
        final String[] payloads = {
            "{\"id\":7,\"m\":\"abc\"}",
            "{\"id\":7,\"m\":42}",
            "{\"id\":7,\"m\":true}",
            "{\"id\":7,\"m\":[1,2]}"
        };
        Assertions.assertAll(
                "MAP field must reject non-object JSON nodes in strict mode",
                () -> assertContainerTypeRejectedInStrictMode(schema, payloads[0], "'m'", "MAP"),
                () -> assertContainerTypeRejectedInStrictMode(schema, payloads[1], "'m'", "MAP"),
                () -> assertContainerTypeRejectedInStrictMode(schema, payloads[2], "'m'", "MAP"),
                () -> assertContainerTypeRejectedInStrictMode(schema, payloads[3], "'m'", "MAP"));
    }

    @Test
    public void testMapFieldRejectsNonObjectNodeInLenientMode() throws Exception {
        JsonDeserializationSchema schema =
                new JsonDeserializationSchema(false, true, CONTAINER_MAP_ROW_TYPE);
        final String[] payloads = {
            "{\"id\":7,\"m\":\"abc\"}",
            "{\"id\":7,\"m\":42}",
            "{\"id\":7,\"m\":true}",
            "{\"id\":7,\"m\":[1,2]}"
        };
        Assertions.assertAll(
                "MAP field must be null for non-object JSON nodes in lenient mode",
                () -> assertContainerFieldNullInLenientMode(schema, payloads[0]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[1]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[2]),
                () -> assertContainerFieldNullInLenientMode(schema, payloads[3]));
    }

    @Test
    public void testMapFieldAcceptsObjectNodeInBothModes() throws Exception {
        Map<Object, Object> oneEntry = new HashMap<>();
        oneEntry.put("a", 1);
        oneEntry.put("b", null);
        String[] payloads = {
            "{\"id\":7,\"m\":{}}", "{\"id\":7,\"m\":{\"a\":1,\"b\":null}}", "{\"id\":7,\"m\":null}"
        };
        Object[] expected = {new HashMap<Object, Object>(), oneEntry, null};
        for (boolean ignoreErrors : new boolean[] {false, true}) {
            JsonDeserializationSchema schema =
                    new JsonDeserializationSchema(false, ignoreErrors, CONTAINER_MAP_ROW_TYPE);
            for (int i = 0; i < payloads.length; i++) {
                String payload = payloads[i];
                String message = payload + " (ignoreErrors=" + ignoreErrors + ")";
                SeaTunnelRow rowFromBytes =
                        schema.deserialize(payload.getBytes(StandardCharsets.UTF_8));
                SeaTunnelRow rowFromString = schema.deserialize(payload);
                Assertions.assertNotNull(rowFromBytes, message);
                Assertions.assertNotNull(rowFromString, message);
                assertEquals(7, rowFromBytes.getField(0), message);
                assertEquals(rowFromBytes.getField(0), rowFromString.getField(0), message);
                if (expected[i] == null) {
                    assertNull(rowFromBytes.getField(1), message);
                    assertNull(rowFromString.getField(1), message);
                } else {
                    assertEquals(expected[i], rowFromBytes.getField(1), message);
                    assertEquals(rowFromBytes.getField(1), rowFromString.getField(1), message);
                }
            }
        }
    }

    @Test
    public void testNestedContainerMismatchKeepsEnclosingContainerInLenientMode() throws Exception {
        JsonDeserializationSchema lenientSchema =
                new JsonDeserializationSchema(false, true, NESTED_CONTAINER_ROW_TYPE);
        JsonDeserializationSchema strictSchema =
                new JsonDeserializationSchema(false, false, NESTED_CONTAINER_ROW_TYPE);

        Map<Object, Object> firstElement = new HashMap<>();
        firstElement.put("a", 1);
        Map<Object, Object> secondElement = new HashMap<>();
        secondElement.put("b", 2);
        String outerPayload = "{\"id\":7,\"outer\":[{\"a\":1},42,{\"b\":2}]}";
        SeaTunnelRow[] outerRows = {
            lenientSchema.deserialize(outerPayload.getBytes(StandardCharsets.UTF_8)),
            lenientSchema.deserialize(outerPayload)
        };
        for (SeaTunnelRow row : outerRows) {
            Assertions.assertNotNull(row, outerPayload);
            assertEquals(7, row.getField(0), outerPayload);
            Object[] outer = (Object[]) row.getField(1);
            Assertions.assertNotNull(outer, outerPayload);
            assertEquals(3, outer.length, outerPayload);
            assertEquals(firstElement, outer[0], outerPayload);
            assertNull(outer[1], outerPayload);
            assertEquals(secondElement, outer[2], outerPayload);
        }

        String nestedPayload = "{\"id\":7,\"nested\":{\"good\":[1,null],\"bad\":true}}";
        SeaTunnelRow[] nestedRows = {
            lenientSchema.deserialize(nestedPayload.getBytes(StandardCharsets.UTF_8)),
            lenientSchema.deserialize(nestedPayload)
        };
        for (SeaTunnelRow row : nestedRows) {
            Assertions.assertNotNull(row, nestedPayload);
            assertEquals(7, row.getField(0), nestedPayload);
            @SuppressWarnings("unchecked")
            Map<Object, Object> nested = (Map<Object, Object>) row.getField(2);
            Assertions.assertNotNull(nested, nestedPayload);
            assertEquals(2, nested.size(), nestedPayload);
            assertArrayEquals(
                    new Integer[] {1, null}, (Integer[]) nested.get("good"), nestedPayload);
            assertTrue(nested.containsKey("bad"), nestedPayload);
            assertNull(nested.get("bad"), nestedPayload);
        }

        assertContainerTypeRejectedInStrictMode(strictSchema, outerPayload, "'outer'", "MAP");
        assertContainerTypeRejectedInStrictMode(strictSchema, nestedPayload, "nested", "ARRAY");
    }

    private static void assertContainerFieldNullInLenientMode(
            JsonDeserializationSchema schema, String payload) throws Exception {
        SeaTunnelRow rowFromBytes = schema.deserialize(payload.getBytes(StandardCharsets.UTF_8));
        SeaTunnelRow rowFromString = schema.deserialize(payload);
        Assertions.assertNotNull(rowFromBytes, payload);
        Assertions.assertNotNull(rowFromString, payload);
        assertEquals(7, rowFromBytes.getField(0), payload);
        assertEquals(7, rowFromString.getField(0), payload);
        assertNull(rowFromBytes.getField(1), payload);
        assertNull(rowFromString.getField(1), payload);
    }

    private static void assertContainerTypeRejectedInStrictMode(
            JsonDeserializationSchema schema, String payload, String fieldName, String typeToken) {
        SeaTunnelRuntimeException fromBytes =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> schema.deserialize(payload.getBytes(StandardCharsets.UTF_8)),
                        payload);
        SeaTunnelRuntimeException fromString =
                assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> schema.deserialize(payload),
                        payload);
        assertCauseChainMentions(fromBytes, fieldName, typeToken, payload);
        assertCauseChainMentions(fromString, fieldName, typeToken, payload);
    }

    private static void assertCauseChainMentions(
            Throwable failure, String fieldName, String typeToken, String payload) {
        Throwable current = failure;
        while (current != null) {
            String message = current.getMessage();
            if (message != null && message.contains(fieldName) && message.contains(typeToken)) {
                return;
            }
            current = current.getCause();
        }
        throw new AssertionError(
                payload
                        + " must fail with a cause mentioning "
                        + fieldName
                        + " and "
                        + typeToken
                        + ", but was: "
                        + failure);
    }
}
