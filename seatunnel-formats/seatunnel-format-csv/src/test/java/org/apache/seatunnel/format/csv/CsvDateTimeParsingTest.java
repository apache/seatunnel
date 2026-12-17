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

package org.apache.seatunnel.format.csv;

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
import java.time.LocalTime;

public class CsvDateTimeParsingTest {

    private static final String FIELD = "value";

    private CsvDeserializationSchema schema(SeaTunnelDataType<?> type) {
        return CsvDeserializationSchema.builder()
                .seaTunnelRowType(
                        new SeaTunnelRowType(
                                new String[] {FIELD}, new SeaTunnelDataType<?>[] {type}))
                .delimiter(",")
                .build();
    }

    private Object parse(CsvDeserializationSchema schema, String value) throws IOException {
        SeaTunnelRow row = schema.deserialize(value.getBytes(StandardCharsets.UTF_8));
        return row.getField(0);
    }

    @Test
    public void testMixedDateFormatsInOneColumn() throws IOException {
        CsvDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TYPE);
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024-12-31"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024/12/31"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024.12.31"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "20241231"));
        Assertions.assertEquals(LocalDate.of(2024, 1, 1), parse(schema, "2024/1/1"));
        Assertions.assertEquals(LocalDate.of(2024, 12, 31), parse(schema, "2024-12-31"));
    }

    @Test
    public void testInvalidDateReportsFieldAndValue() {
        CsvDeserializationSchema schema = schema(LocalTimeType.LOCAL_DATE_TYPE);
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class, () -> parse(schema, "2024-13-45"));
        Assertions.assertEquals(CommonErrorCode.FORMAT_DATE_ERROR, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains("2024-13-45"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(FIELD), error.getMessage());
    }

    @Test
    public void testTimeWithAndWithoutFraction() throws IOException {
        CsvDeserializationSchema schema = schema(LocalTimeType.LOCAL_TIME_TYPE);
        Assertions.assertEquals(LocalTime.of(23, 59, 59), parse(schema, "23:59:59"));
        Assertions.assertEquals(LocalTime.of(23, 59, 59, 123000000), parse(schema, "23:59:59.123"));
    }

    @Test
    public void testInvalidTimeReportsFieldAndValue() {
        CsvDeserializationSchema schema = schema(LocalTimeType.LOCAL_TIME_TYPE);
        SeaTunnelRuntimeException error =
                Assertions.assertThrows(
                        SeaTunnelRuntimeException.class, () -> parse(schema, "25:00:00"));
        Assertions.assertEquals(CommonErrorCode.FORMAT_TIME_ERROR, error.getSeaTunnelErrorCode());
        Assertions.assertTrue(error.getMessage().contains("25:00:00"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains(FIELD), error.getMessage());
    }
}
