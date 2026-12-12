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

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;
import java.math.BigDecimal;
import java.util.Base64;

/** Covers decimal decoding modes and restoration of pre-option converters. */
public class DebeziumRowConverterTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final SeaTunnelRowType ROW_TYPE =
            new SeaTunnelRowType(
                    new String[] {"amount"}, new SeaTunnelDataType[] {new DecimalType(10, 2)});

    // Serialized with seatunnel-format-json 3.1.0 using ROW_TYPE and the one-argument constructor.
    private static final String RELEASED_CONVERTER =
            "rO0ABXNyAD5vcmcuYXBhY2hlLnNlYXR1bm5lbC5mb3JtYXQuanNvbi5kZWJleml1bS5EZWJleml1bVJvd0NvbnZlcnRlcsFH"
                    + "EpN6qbpoAgAETAARZmllbGRGb3JtYXR0ZXJNYXB0AA9MamF2YS91dGlsL01hcDtbAA5yb290RmllbGROYW1lc3QAE1tMamF2"
                    + "YS9sYW5nL1N0cmluZztbAA5yb290RmllbGRUeXBlc3QAOFtMb3JnL2FwYWNoZS9zZWF0dW5uZWwvYXBpL3RhYmxlL3R5cGUv"
                    + "U2VhVHVubmVsRGF0YVR5cGU7TAAHcm93VHlwZXQANkxvcmcvYXBhY2hlL3NlYXR1bm5lbC9hcGkvdGFibGUvdHlwZS9TZWFU"
                    + "dW5uZWxSb3dUeXBlO3hwc3IAEWphdmEudXRpbC5IYXNoTWFwBQfawcMWYNEDAAJGAApsb2FkRmFjdG9ySQAJdGhyZXNob2xk"
                    + "eHA/QAAAAAAAAHcIAAAAEAAAAAB4dXIAE1tMamF2YS5sYW5nLlN0cmluZzut0lbn6R17RwIAAHhwAAAAAXQABmFtb3VudHVy"
                    + "ADhbTG9yZy5hcGFjaGUuc2VhdHVubmVsLmFwaS50YWJsZS50eXBlLlNlYVR1bm5lbERhdGFUeXBlO4e1Spgzl3MIAgAAeHAA"
                    + "AAABc3IAL29yZy5hcGFjaGUuc2VhdHVubmVsLmFwaS50YWJsZS50eXBlLkRlY2ltYWxUeXBlAAAAAAAAAAECAAJJAAlwcmVj"
                    + "aXNpb25JAAVzY2FsZXhyAC1vcmcuYXBhY2hlLnNlYXR1bm5lbC5hcGkudGFibGUudHlwZS5CYXNpY1R5cGUAAAAAAAAAAgIA"
                    + "AkwAB3NxbFR5cGV0AC1Mb3JnL2FwYWNoZS9zZWF0dW5uZWwvYXBpL3RhYmxlL3R5cGUvU3FsVHlwZTtMAAl0eXBlQ2xhc3N0"
                    + "ABFMamF2YS9sYW5nL0NsYXNzO3hwfnIAK29yZy5hcGFjaGUuc2VhdHVubmVsLmFwaS50YWJsZS50eXBlLlNxbFR5cGUAAAAA"
                    + "AAAAABIAAHhyAA5qYXZhLmxhbmcuRW51bQAAAAAAAAAAEgAAeHB0AAdERUNJTUFMdnIAFGphdmEubWF0aC5CaWdEZWNpbWFs"
                    + "VMcVV/mBKE8DAAJJAAVzY2FsZUwABmludFZhbHQAFkxqYXZhL21hdGgvQmlnSW50ZWdlcjt4cgAQamF2YS5sYW5nLk51bWJl"
                    + "coaslR0LlOCLAgAAeHAAAAAKAAAAAnNyADRvcmcuYXBhY2hlLnNlYXR1bm5lbC5hcGkudGFibGUudHlwZS5TZWFUdW5uZWxS"
                    + "b3dUeXBlAAAAAAAAAAICAAJbAApmaWVsZE5hbWVzcQB+AAJbAApmaWVsZFR5cGVzcQB+AAN4cHEAfgAJcQB+AAw=";

    @Test
    void restoredConverterUsesPreciseModeWhenTheFieldIsMissing() throws Exception {
        byte[] bytes = Base64.getDecoder().decode(RELEASED_CONVERTER);
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            DebeziumRowConverter converter = (DebeziumRowConverter) input.readObject();
            Assertions.assertEquals(new BigDecimal("0.01"), amount(converter, "\"AQ==\""));
            Assertions.assertEquals(new BigDecimal("-26588.24"), amount(converter, "\"1234\""));
        }
    }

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
        Assertions.assertTrue(thrown.getMessage().contains("decimal.handling.mode=string"));
        assertNoValueInCauseChain(thrown, "AQ==");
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
        assertNoValueInCauseChain(thrown, "123.45");
        Assertions.assertTrue(thrown.getMessage().contains("base64"));
        Assertions.assertTrue(thrown.getMessage().contains("debezium_decimal_handling_mode"));
        Assertions.assertTrue(
                thrown.getMessage().contains("decimal.handling.mode"), thrown.getMessage());
    }

    private static void assertNoValueInCauseChain(Throwable error, String value) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            Assertions.assertFalse(String.valueOf(cause.getMessage()).contains(value));
        }
    }

    private static Object amount(DebeziumRowConverter converter, String amountJson)
            throws Exception {
        SeaTunnelRow row = converter.parse(MAPPER.readTree("{\"amount\":" + amountJson + "}"));
        return row.getField(0);
    }
}
