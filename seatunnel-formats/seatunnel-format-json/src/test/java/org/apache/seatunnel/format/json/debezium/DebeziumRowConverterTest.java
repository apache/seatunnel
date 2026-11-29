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

package org.apache.seatunnel.format.json.debezium;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

public class DebeziumRowConverterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"amount"}, new SeaTunnelDataType[] {new DecimalType(10, 2)});

    @Test
    void stringModeReadsDecimalLiterals() throws Exception {
        DebeziumRowConverter converter =
                new DebeziumRowConverter(ROW_TYPE, DebeziumDecimalHandlingMode.STRING);

        Assertions.assertEquals(new BigDecimal("123.45"), amount(converter, "\"123.45\""));
        Assertions.assertEquals(new BigDecimal("-0.50"), amount(converter, "\"-0.50\""));
        Assertions.assertEquals(new BigDecimal("1E-7"), amount(converter, "\"1E-7\""));
        // digits only with a length that is a multiple of four is also valid base64
        Assertions.assertEquals(new BigDecimal("1234"), amount(converter, "\"1234\""));
        Assertions.assertEquals(new BigDecimal("12345678"), amount(converter, "\"12345678\""));
    }

    @Test
    void stringModeStillReadsNumbersAndNulls() throws Exception {
        DebeziumRowConverter converter =
                new DebeziumRowConverter(ROW_TYPE, DebeziumDecimalHandlingMode.STRING);

        Assertions.assertEquals(new BigDecimal("9999999.1"), amount(converter, "9999999.1"));
        Assertions.assertNull(amount(converter, "null"));
    }

    @Test
    void stringModeRejectsTextThatIsNotADecimal() {
        DebeziumRowConverter converter =
                new DebeziumRowConverter(ROW_TYPE, DebeziumDecimalHandlingMode.STRING);

        RuntimeException thrown =
                Assertions.assertThrows(
                        RuntimeException.class, () -> amount(converter, "\"AQ==\""));
        Assertions.assertTrue(thrown.getMessage().contains("amount"), thrown.getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("AQ=="), thrown.getMessage());
    }

    @Test
    void doubleModeReadsNumbersAndDecimalLiterals() throws Exception {
        DebeziumRowConverter converter =
                new DebeziumRowConverter(ROW_TYPE, DebeziumDecimalHandlingMode.DOUBLE);

        Assertions.assertEquals(new BigDecimal("123.45"), amount(converter, "123.45"));
        Assertions.assertEquals(new BigDecimal("1234"), amount(converter, "\"1234\""));
    }

    @Test
    void preciseModeIsTheDefaultAndDecodesBase64UnscaledBytes() throws Exception {
        DebeziumRowConverter byDefault = new DebeziumRowConverter(ROW_TYPE);
        DebeziumRowConverter explicit =
                new DebeziumRowConverter(ROW_TYPE, DebeziumDecimalHandlingMode.PRECISE);

        for (DebeziumRowConverter converter : new DebeziumRowConverter[] {byDefault, explicit}) {
            // unscaled 1 with the column scale 2
            Assertions.assertEquals(new BigDecimal("0.01"), amount(converter, "\"AQ==\""));
            // unscaled 12345 (0x3039)
            Assertions.assertEquals(new BigDecimal("123.45"), amount(converter, "\"MDk=\""));
            // digits-only base64 stays base64: 0xD76DF8 is -2658824
            Assertions.assertEquals(new BigDecimal("-26588.24"), amount(converter, "\"1234\""));
            // VariableScaleDecimal struct carries its own scale
            Assertions.assertEquals(
                    new BigDecimal("1"), amount(converter, "{\"scale\":0,\"value\":\"AQ==\"}"));
            Assertions.assertEquals(new BigDecimal("9999999.1"), amount(converter, "9999999.1"));
        }
    }

    @Test
    void preciseModeFailureNamesTheFieldAndTheHandlingMode() {
        DebeziumRowConverter converter = new DebeziumRowConverter(ROW_TYPE);

        RuntimeException thrown =
                Assertions.assertThrows(
                        RuntimeException.class, () -> amount(converter, "\"123.45\""));
        Assertions.assertTrue(thrown.getMessage().contains("amount"), thrown.getMessage());
        Assertions.assertTrue(thrown.getMessage().contains("123.45"), thrown.getMessage());
        Assertions.assertTrue(
                thrown.getMessage().contains("decimal.handling.mode"), thrown.getMessage());
    }

    private static Object amount(DebeziumRowConverter converter, String amountJson)
            throws Exception {
        SeaTunnelRow row = converter.parse(MAPPER.readTree("{\"amount\":" + amountJson + "}"));
        return row.getField(0);
    }
}
