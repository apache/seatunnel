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

package org.apache.seatunnel.format.text;

import org.apache.seatunnel.api.serialization.BytesEncoding;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Map;
import java.util.TimeZone;

import static org.apache.seatunnel.api.table.type.BasicType.BOOLEAN_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.FLOAT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.INT_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.LONG_TYPE;
import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class TextFormatSchemaTest {
    public String content =
            String.join("\u0002", Arrays.asList("1", "2", "3", "4", "5", "6"))
                    + '\001'
                    + "tyrantlucifer"
                    + '\003'
                    + "18"
                    + '\002'
                    + "Kris"
                    + '\003'
                    + "21"
                    + '\002'
                    + "nullValueKey"
                    + '\003'
                    + '\002'
                    + '\003'
                    + "1231"
                    + "\001"
                    + " \001"
                    + "tyrantlucifer\001"
                    + "true\001"
                    + "1\001"
                    + "2\001"
                    + "3\001"
                    + "4\001"
                    + "6.66\001"
                    + "7.77\001"
                    + "8.8888888\001"
                    + '\001'
                    + "tyrantlucifer\001"
                    + "2022-09-24\001"
                    + "22:45:00\001"
                    + "2022-09-24 22:45:00\001"
                    + String.join("\u0003", Arrays.asList("1", "2", "3", "4", "5", "6"))
                    + '\002'
                    + "tyrantlucifer\00418\003Kris\00421";

    public SeaTunnelRowType seaTunnelRowType;

    @BeforeEach
    public void initSeaTunnelRowType() {
        seaTunnelRowType =
                new SeaTunnelRowType(
                        new String[] {
                            "array_field",
                            "map_field",
                            "null_string_field",
                            "string_field",
                            "boolean_field",
                            "tinyint_field",
                            "smallint_field",
                            "int_field",
                            "bigint_field",
                            "float_field",
                            "double_field",
                            "decimal_field",
                            "null_field",
                            "bytes_field",
                            "date_field",
                            "time_field",
                            "timestamp_field",
                            "row_field"
                        },
                        new SeaTunnelDataType<?>[] {
                            ArrayType.INT_ARRAY_TYPE,
                            new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE),
                            BasicType.STRING_TYPE,
                            BasicType.STRING_TYPE,
                            BasicType.BOOLEAN_TYPE,
                            BasicType.BYTE_TYPE,
                            BasicType.SHORT_TYPE,
                            BasicType.INT_TYPE,
                            BasicType.LONG_TYPE,
                            BasicType.FLOAT_TYPE,
                            BasicType.DOUBLE_TYPE,
                            new DecimalType(30, 8),
                            BasicType.VOID_TYPE,
                            PrimitiveByteArrayType.INSTANCE,
                            LocalTimeType.LOCAL_DATE_TYPE,
                            LocalTimeType.LOCAL_TIME_TYPE,
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            new SeaTunnelRowType(
                                    new String[] {
                                        "array_field", "map_field",
                                    },
                                    new SeaTunnelDataType<?>[] {
                                        ArrayType.INT_ARRAY_TYPE,
                                        new MapType<>(BasicType.STRING_TYPE, BasicType.INT_TYPE),
                                    })
                        });
    }

    @Test
    public void testParse() throws IOException {
        TextDeserializationSchema deserializationSchema =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(seaTunnelRowType)
                        .delimiter("\u0001")
                        .build();
        TextSerializationSchema serializationSchema =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(seaTunnelRowType)
                        .delimiter("\u0001")
                        .build();
        SeaTunnelRow seaTunnelRow = deserializationSchema.deserialize(content.getBytes());
        String data = new String(serializationSchema.serialize(seaTunnelRow));
        Assertions.assertEquals(((Map<?, ?>) (seaTunnelRow.getField(1))).get("tyrantlucifer"), 18);
        Assertions.assertEquals(((Map<?, ?>) (seaTunnelRow.getField(1))).get("Kris"), 21);
        Assertions.assertArrayEquals(
                (byte[]) seaTunnelRow.getField(13), "tyrantlucifer".getBytes());
        Assertions.assertEquals(seaTunnelRow.getField(2), " ");
        Assertions.assertEquals(seaTunnelRow.getField(3), "tyrantlucifer");
        Assertions.assertEquals(data, content);
    }

    @Test
    public void testParseUnsupportedDateTimeFormat() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"date_field"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.LOCAL_DATE_TYPE});
        TextDeserializationSchema deserializationSchema =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter("\u0001")
                        .build();
        String content = "2022-092-24";
        SeaTunnelRuntimeException exception =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> deserializationSchema.deserialize(content.getBytes()));
        Assertions.assertEquals(
                "ErrorCode:[COMMON-32], ErrorDescription:[The date format '2022-092-24' of field 'date_field' is not supported. Please check the date format.]",
                exception.getMessage());

        SeaTunnelRowType rowType2 =
                new SeaTunnelRowType(
                        new String[] {"timestamp_field"},
                        new SeaTunnelDataType<?>[] {
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                        });
        TextDeserializationSchema deserializationSchema2 =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(rowType2)
                        .delimiter("\u0001")
                        .build();
        String content2 = "2022-09-24-22:45:00";
        SeaTunnelRuntimeException exception2 =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> deserializationSchema2.deserialize(content2.getBytes()));
        Assertions.assertEquals(
                "ErrorCode:[COMMON-33], ErrorDescription:[The datetime format '2022-09-24-22:45:00' of field 'timestamp_field' is not supported. Please check the datetime format.]",
                exception2.getMessage());
    }

    @Test
    public void testSerializationWithNullValue() throws Exception {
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

        TextSerializationSchema textSerializationSchema =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(schema)
                        .delimiter("\u0001")
                        .nullValue("\\N")
                        .build();

        System.out.println(new String(textSerializationSchema.serialize(expected)));
        assertEquals(
                "\\N\u0001\\N\u0001\\N\u0001\\N\u0001\\N\u0001\\N\u0001\\N\u0001\\N",
                new String(textSerializationSchema.serialize(expected)));
    }

    @Test
    public void testSerializationWithRequireEscapeCharacters() throws Exception {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {INT_TYPE, STRING_TYPE});
        TextDeserializationSchema deserializationSchema =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter("|")
                        .build();

        String content = "1|tyrantlucifer";
        SeaTunnelRow seaTunnelRow = deserializationSchema.deserialize(content.getBytes());
        Assertions.assertEquals(1, seaTunnelRow.getField(0));
        Assertions.assertEquals("tyrantlucifer", seaTunnelRow.getField(1));
    }

    @Test
    void testTimestampTzRoundTrip() throws IOException {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});

        TextSerializationSchema ser =
                TextSerializationSchema.builder().seaTunnelRowType(rowType).delimiter(",").build();
        TextDeserializationSchema deser =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(",")
                        .build();

        OffsetDateTime[] cases = {
            OffsetDateTime.of(2024, 1, 1, 12, 0, 0, 0, ZoneOffset.ofHours(9)),
            OffsetDateTime.of(2024, 1, 1, 12, 0, 0, 0, ZoneOffset.ofHours(-8)),
            OffsetDateTime.of(2024, 6, 15, 0, 0, 0, 0, ZoneOffset.UTC),
            OffsetDateTime.of(2024, 3, 10, 8, 30, 0, 0, ZoneOffset.ofHoursMinutes(5, 30)),
        };

        for (OffsetDateTime original : cases) {
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {original});
            byte[] serialized = ser.serialize(row);
            SeaTunnelRow deserialized = deser.deserialize(serialized);
            OffsetDateTime result = (OffsetDateTime) deserialized.getField(0);
            Assertions.assertEquals(
                    original.toInstant(), result.toInstant(), "Epoch mismatch for " + original);
            Assertions.assertEquals(
                    original.getOffset(), result.getOffset(), "Offset mismatch for " + original);
        }
    }

    @Test
    void testTimestampTzWallClockUsesSessionTimezone() {
        // Issue #10795: wall-clock serialization must convert the instant to the
        // session (JVM) timezone, not strip the value's own offset.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            TextSerializationSchema ser =
                    TextSerializationSchema.builder()
                            .seaTunnelRowType(rowType)
                            .delimiter(",")
                            .wallClockTimestampTz(true)
                            .build();

            // 2024-01-01T10:00:00Z == 2024-01-01 18:00:00 in Asia/Shanghai.
            SeaTunnelRow utcRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC)
                            });
            Assertions.assertEquals("2024-01-01 18:00:00", new String(ser.serialize(utcRow)));

            // A value already carrying the session offset keeps its wall-clock.
            SeaTunnelRow localRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 18, 0, 0, 0, ZoneOffset.ofHours(8))
                            });
            Assertions.assertEquals("2024-01-01 18:00:00", new String(ser.serialize(localRow)));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void testTimestampTzBackwardCompatFallback() throws IOException {
        // Old SeaTunnel wrote TIMESTAMP_TZ as wall-clock ("2024-01-01 03:00:00").
        // The new deserialization must not throw; it falls back to LocalDateTime.atOffset(UTC).
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        TextDeserializationSchema deser =
                TextDeserializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(",")
                        .build();

        SeaTunnelRow row = deser.deserialize("2024-01-01 03:00:00".getBytes());
        OffsetDateTime result = (OffsetDateTime) row.getField(0);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(ZoneOffset.UTC, result.getOffset());
        Assertions.assertEquals(
                java.time.LocalDateTime.of(2024, 1, 1, 3, 0, 0).toInstant(ZoneOffset.UTC),
                result.toInstant());
    }

    @Test
    void testTimestampTzWallClockExplicitZoneIdIsIndependentOfJvmDefault() {
        // When an explicit target zone is supplied, the JVM default must not affect the output
        // (issue #10795 follow-up). Run the assertion under a JVM default that does NOT match the
        // target zone to prove the explicit zone is the only thing that matters.
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"ts_tz"},
                        new SeaTunnelDataType<?>[] {LocalTimeType.OFFSET_DATE_TIME_TYPE});
        TextSerializationSchema ser =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(",")
                        .wallClockTimestampTz(true)
                        .wallClockTimestampTzZoneId(java.time.ZoneId.of("Asia/Shanghai"))
                        .build();

        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            // 2024-01-01T10:00:00Z == 2024-01-01 18:00:00 in Asia/Shanghai, regardless of JVM
            // default being UTC.
            SeaTunnelRow utcRow =
                    new SeaTunnelRow(
                            new Object[] {
                                OffsetDateTime.of(2024, 1, 1, 10, 0, 0, 0, ZoneOffset.UTC)
                            });
            Assertions.assertEquals("2024-01-01 18:00:00", new String(ser.serialize(utcRow)));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void testFormatDecimal() {
        // test 0000.01000
        assertEquals("0.01000", formatDecimalWithToString(new BigDecimal("0000.01000")));
        assertEquals("0.01000", formatDecimalWithToPlainString(new BigDecimal("0000.01000")));
        assertEquals("0.01", formatDecimal(new BigDecimal("0000.01000")));
        // test 10.000
        assertEquals("10.000", formatDecimalWithToString(new BigDecimal("10.000")));
        assertEquals("10.000", formatDecimalWithToPlainString(new BigDecimal("10.000")));
        assertEquals("10", formatDecimal(new BigDecimal("10.000")));
        // test 1E-15
        assertEquals("1E-15", formatDecimalWithToString(new BigDecimal("1E-15")));
        assertEquals("0.000000000000001", formatDecimalWithToPlainString(new BigDecimal("1E-15")));
        assertEquals("0.000000000000001", formatDecimal(new BigDecimal("1E-15")));
        // test 0E-15
        assertEquals("0E-15", formatDecimalWithToString(new BigDecimal("0E-15")));
        assertEquals("0.000000000000000", formatDecimalWithToPlainString(new BigDecimal("0E-15")));
        assertEquals("0", formatDecimal(new BigDecimal("0E-15")));
    }

    @Test
    void testSerializationKeepsStringFieldsByteExact() throws IOException {
        SeaTunnelRowType stringRowType =
                new SeaTunnelRowType(
                        new String[] {"name", "city"},
                        new SeaTunnelDataType<?>[] {STRING_TYPE, STRING_TYPE});
        TextSerializationSchema serializationSchema =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(stringRowType)
                        .delimiter(",")
                        .build();
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"张三-emoji-\uD83D\uDE00", "São Paulo"});

        // A STRING field must be emitted exactly as it is held in the row: no intermediate
        // charset conversion is allowed to alter the value.
        assertEquals(
                "张三-emoji-\uD83D\uDE00,São Paulo",
                new String(serializationSchema.serialize(row), StandardCharsets.UTF_8));
    }

    @Test
    void testMalformedStringKeepsLegacyReplacementBytesWithNonDefaultCharset() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType<?>[] {STRING_TYPE});
        TextSerializationSchema serializationSchema =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(",")
                        .charset(StandardCharsets.UTF_16BE)
                        .build();

        // An isolated high surrogate is not valid Unicode text. The former per-field UTF-8 round
        // trip replaced it with '?' before the configured charset encoded the line, so UTF-16BE
        // emitted 00 3F. The fast path must keep that normalization for malformed input.
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"a\uD800b"});

        Assertions.assertArrayEquals(
                new byte[] {0x00, 0x61, 0x00, 0x3F, 0x00, 0x62},
                serializationSchema.serialize(row));
    }

    @Test
    void testWellFormedStringKeepsFastPathWithNonDefaultCharset() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"name"}, new SeaTunnelDataType<?>[] {STRING_TYPE});
        TextSerializationSchema serializationSchema =
                TextSerializationSchema.builder()
                        .seaTunnelRowType(rowType)
                        .delimiter(",")
                        .charset(StandardCharsets.UTF_16BE)
                        .build();

        // A supplementary character is a valid surrogate pair and must be encoded unchanged.
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"a\uD83D\uDE00b"});

        Assertions.assertArrayEquals(
                new byte[] {0x00, 0x61, (byte) 0xD8, 0x3D, (byte) 0xDE, 0x00, 0x00, 0x62},
                serializationSchema.serialize(row));
    }

    private String formatDecimal(BigDecimal bd) {
        return bd.stripTrailingZeros().toPlainString();
    }

    private String formatDecimalWithToString(BigDecimal bd) {
        return bd.toString();
    }

    private String formatDecimalWithToPlainString(BigDecimal bd) {
        return bd.toPlainString();
    }

    @Test
    void testBytesBase64RoundTrip() throws IOException {
        byte[] allBytes = new byte[256];
        for (int i = 0; i < allBytes.length; i++) {
            allBytes[i] = (byte) i;
        }
        byte[] looksLikeBase64 = "aGVsbG8=".getBytes(StandardCharsets.UTF_8);
        SeaTunnelRow nested = new SeaTunnelRow(new Object[] {allBytes});
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {allBytes, looksLikeBase64, new byte[0], null, nested});

        byte[] line = bytesSerializer(BytesEncoding.BASE64).serialize(row);
        SeaTunnelRow result = bytesDeserializer(BytesEncoding.BASE64).deserialize(line);

        Assertions.assertArrayEquals(allBytes, (byte[]) result.getField(0));
        Assertions.assertArrayEquals(looksLikeBase64, (byte[]) result.getField(1));
        // Null is written as an empty field, so an empty value is read as null like other types.
        Assertions.assertNull(result.getField(2));
        Assertions.assertNull(result.getField(3));
        Assertions.assertArrayEquals(
                allBytes, (byte[]) ((SeaTunnelRow) result.getField(4)).getField(0));
    }

    @Test
    void testBytesStayPlainTextByDefault() throws IOException {
        byte[] line = "aGVsbG8=,hi,,,x".getBytes(StandardCharsets.UTF_8);

        SeaTunnelRow row = bytesDeserializer(null).deserialize(line);

        Assertions.assertArrayEquals(
                "aGVsbG8=".getBytes(StandardCharsets.UTF_8), (byte[]) row.getField(0));
        Assertions.assertArrayEquals(line, bytesSerializer(null).serialize(row));
    }

    @Test
    void testInvalidBase64FailsWithFieldNameOnly() {
        SeaTunnelRuntimeException e =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () ->
                                bytesDeserializer(BytesEncoding.BASE64)
                                        .deserialize("secret!,,,,".getBytes()));
        Assertions.assertTrue(e.getMessage().contains("'first'"), e.getMessage());
        Assertions.assertFalse(e.getMessage().contains("secret"), e.getMessage());
    }

    private static final SeaTunnelRowType BYTES_ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"first", "second", "empty", "nothing", "nested"},
                    new SeaTunnelDataType<?>[] {
                        PrimitiveByteArrayType.INSTANCE,
                        PrimitiveByteArrayType.INSTANCE,
                        PrimitiveByteArrayType.INSTANCE,
                        PrimitiveByteArrayType.INSTANCE,
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType<?>[] {PrimitiveByteArrayType.INSTANCE})
                    });

    private static TextSerializationSchema bytesSerializer(BytesEncoding encoding) {
        TextSerializationSchema.Builder builder =
                TextSerializationSchema.builder().seaTunnelRowType(BYTES_ROW_TYPE).delimiter(",");
        return encoding == null ? builder.build() : builder.bytesEncoding(encoding).build();
    }

    private static TextDeserializationSchema bytesDeserializer(BytesEncoding encoding) {
        TextDeserializationSchema.Builder builder =
                TextDeserializationSchema.builder().seaTunnelRowType(BYTES_ROW_TYPE).delimiter(",");
        return encoding == null ? builder.build() : builder.bytesEncoding(encoding).build();
    }
}
