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

import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;

public class TextDateTimeParsingTest {

    private static final String FIELD = "value";

    private TextDeserializationSchema schema(SeaTunnelDataType<?> type) {
        return TextDeserializationSchema.builder()
                .seaTunnelRowType(
                        new SeaTunnelRowType(
                                new String[] {FIELD}, new SeaTunnelDataType<?>[] {type}))
                .build();
    }

    private Object parse(TextDeserializationSchema schema, String value) throws IOException {
        SeaTunnelRow row = schema.deserialize(value.getBytes(StandardCharsets.UTF_8));
        return row.getField(0);
    }

    @Test
    public void testMixedDateFormatsInOneColumn() throws IOException {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TYPE);
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024-12-31"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024/12/31"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024.12.31"));
        Assertions.assertEquals(LocalDate.of(2024, 1, 1), parse(schema, "2024/1/1"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024-12-31"));
    }

    @Test
    public void testInvalidDateReportsFieldAndValue() {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TYPE);
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class, () -> parse(schema, "2024-13-45"));
        Assertions.assertEquals(CommonErrorCode.FORMAT_DATE_ERROR, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains("2024-13-45"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(FIELD), error.getMessage());
    }

    @Test
    public void testTimeShapedValueInDateColumnReportsFieldAndValue() throws IOException {
        TextDeserializationSchema coldCache = schema(LocalTimeType.LOCAL_DATE_TYPE);
        SeaTunnelRuntimeException cold =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class, () -> parse(coldCache, "23:59:59"));
        Assertions.assertEquals(CommonErrorCode.FORMAT_DATE_ERROR, cold.getSeaTunnelErrorCode());
        Assertions.assertTrue(cold.getMessage().contains("23:59:59"), cold.getMessage());

        TextDeserializationSchema warmCache = schema(LocalTimeType.LOCAL_DATE_TYPE);
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(warmCache, "2024-12-31"));
        SeaTunnelRuntimeException warm =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class, () -> parse(warmCache, "23:59:59"));
        Assertions.assertEquals(CommonErrorCode.FORMAT_DATE_ERROR, warm.getSeaTunnelErrorCode());
        Assertions.assertTrue(warm.getMessage().contains("23:59:59"), warm.getMessage());
    }

    @Test
    public void testTimeWithAndWithoutFraction() throws IOException {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_TIME_TYPE);
        Assertions.assertEquals(LocalTime.of(23, 59, 59), parse(schema, "23:59:59"));
        Assertions.assertEquals(LocalTime.of(23, 59, 59, 123000000), parse(schema, "23:59:59.123"));
    }

    @Test
    public void testInvalidTimeStillSurfacesTheParseException() {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_TIME_TYPE);
        java.time.format.DateTimeParseException error =
                Assertions.assertThrows(
                        java.time.format.DateTimeParseException.class,
                        () -> parse(schema, "25:00:00"));
        Assertions.assertTrue(error.getMessage().contains("25:00:00"), error.getMessage());
    }

    @Test
    public void testMixedTimestampFormatsInOneColumn() throws IOException {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        Assertions.assertEquals(
                LocalDateTime.of(2024, 12, 31, 10, 11, 12), parse(schema, "2024-12-31 10:11:12"));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 2, 10, 11, 12), parse(schema, "2024/1/2 10:11:12"));
    }

    @Test
    public void testInvalidTimestampReportsFieldAndValue() {
        TextDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TIME_TYPE);
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class,
                        () -> parse(schema, "2024-13-45 10:11:12"));
        Assertions.assertEquals(
                CommonErrorCode.FORMAT_DATETIME_ERROR, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(
                error.getMessage().contains("2024-13-45 10:11:12"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(FIELD), error.getMessage());
    }
}
