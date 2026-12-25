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

package org.apache.seatunnel.common.utils;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigException;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigObject;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.apache.seatunnel.common.utils.ConfigValueUtils.isStructured;
import static org.apache.seatunnel.common.utils.ConfigValueUtils.probeJson;
import static org.apache.seatunnel.common.utils.PlaceholderUtils.findPlaceholders;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ConfigValueUtilsTest {

    @Test
    void testParseValueWithEmptyString() {
        Object result = ConfigValueUtils.parseValue("");
        assertNotNull(result);
    }

    @Test
    void testParseValueWithNull() {
        assertDoesNotThrow(
                () -> {
                    ConfigValueUtils.parseValue(null);
                });
    }

    @Test
    void testParseValueWithBlankString() {
        Object result = ConfigValueUtils.parseValue(" ");
        assertNotNull(result);
    }

    @Test
    void testParseValueWithNormalString() {
        Object result = ConfigValueUtils.parseValue("\"hello\"").unwrapped();
        assertEquals("hello", result);
    }

    @Test
    void testParseValueWithNumber() {
        Object result = ConfigValueUtils.parseValue("235.60").unwrapped();
        assertEquals("235.60", result);
    }

    @Test
    void testParseValueWithNumber2() {
        Object result = ConfigValueUtils.parseValue("007").unwrapped();
        assertEquals("007", result);
    }

    @Test
    void testParseValueWithNumber3() {
        Object result = ConfigValueUtils.parseValue("1e3").unwrapped();
        assertEquals("1e3", result);
    }

    @Test
    void testParseValueWithBoolean() {
        Object result = ConfigValueUtils.parseValue("true").unwrapped();
        assertEquals("true", result);
    }

    @Test
    void testParseValueWithArray() {
        Object result = ConfigValueUtils.parseValue("[\"a\",\"b\"]");
        assertTrue(result instanceof List);
    }

    @Test
    void testParseValueWithJsonObject() {
        Object result = ConfigValueUtils.parseValue("{\"k1\":\"v1\",\"k2\":\"v2\"}");
        assertTrue(result instanceof Map);
    }

    @Test
    void testParseValueWithWrongJsonFormat() {
        // right json format should end with '}]',not ']}'
        String value =
                "[{\"table_path\":\"testdb.t_*\",\"use_regex\":\"true\"},{\"table_path\":\"testdb.tt\"]}";

        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueWithUnclosedJsonFormatThrows() {
        // right json format should end with '}'
        String value = "{\"k1\":\"v1\",\"k2\":\"v2\"";
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueAsMapWithHoconCompatibleJsonFormatThrowsException() {
        String value = "{\"k1\"=\"v1\",\"k2\":\"v2\"}";
        boolean isStructured = isStructured(value);
        Assertions.assertEquals(true, isStructured);
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value).unwrapped());
    }

    @Test
    void testParseJsonWithPlaceholderValue() {
        String value = "{\"k1\":\"v1\",\"k2\":${test}_v2}";

        assertTrue(isStructured(value));

        ConfigValue parsedValue = ConfigValueUtils.parseValue(value);
        Assertions.assertInstanceOf(ConfigObject.class, parsedValue);
        Assertions.assertThrows(ConfigException.NotResolved.class, parsedValue::unwrapped);
    }

    @Test
    void testParseValueThrowsForHoconShorthand() {
        // HOCON shorthand / non-JSON balanced braces are not supported; only strict JSON is
        // allowed.
        String value = "{k1,k2,[k3,k4]}";
        Assertions.assertFalse(isStructured(value));
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueThrowsForNestedHoconShorthand() {
        // Exact case from PR #12810 review: nested HOCON shorthand must not be parsed.
        String value = "{fields{id=int,name=string}}";
        Assertions.assertFalse(isStructured(value));
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueThrowsForTopLevelHoconEquals() {
        // HOCON shorthand with a top-level '=' is also rejected; only strict JSON is allowed.
        String value = "{a = 1}";
        Assertions.assertFalse(isStructured(value));
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueThrowsForMismatchedBrackets() {
        // Mismatched closing brackets are rejected.
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue("[1,2}"));
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue("{\"a\":1]"));
    }

    @Test
    void testParseValueThrowsForStructuredNonJson() {
        String value = "{\"k1\":}";
        boolean isStructured = isStructured(value);
        Assertions.assertTrue(isStructured);
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueThrowsForStructuredNonJson2() {
        // value of table_path option must be inside quotes
        String tableList = "[{\"table_path\":db.t_*,\"use_regex\":\"true\"}]";
        boolean isStructured = isStructured(tableList);
        Assertions.assertTrue(isStructured);
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(tableList));
    }

    @Test
    void testParseValueAsStringWithJsonStringFormatLike() {
        String value = "\"{k1,k2,[k3,k4]}\"";
        Object result = ConfigValueUtils.parseValue(value).unwrapped();
        Assertions.assertEquals(result, "{k1,k2,[k3,k4]}");
    }

    @Test
    void testListValueWithPlaceholder() {
        String value = "[\"v1\",\"v2\",${v3}_aaa]";

        Assertions.assertThrows(
                ConfigException.NotResolved.class,
                () -> ConfigValueUtils.parseValue(value).unwrapped());
    }

    @Test
    void testSingleValueInBrackets() {
        String value = "\"[a-z]\"";
        Object result = ConfigValueUtils.parseValue(value).unwrapped();
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertEquals(StringUtils.unwrap(value, "\""), result);
    }

    @Test
    void testQuotedSingleValueInBrackets() {
        String value = "[\"a-z\"]";
        Object result = ConfigValueUtils.parseValue(value).unwrapped();

        Assertions.assertInstanceOf(List.class, result);
        Assertions.assertEquals(List.of("a-z"), result);
    }

    @Test
    void testListValueWithQuotedPlaceholder() {
        String value = "[\"v1\",\"v2\",\"${v3}\",\"${v4}_aaa\"]";
        Object result = ConfigValueUtils.parseValue(value).unwrapped();
        assertTrue(result instanceof List);
        Assertions.assertEquals(result, List.of("v1", "v2", "${v3}", "${v4}_aaa"));
    }

    @Test
    void testParseValueWithNestedJson() {
        String assert_filed_rules =
                "["
                        + "{"
                        + "\"field_name\":\"movie_id\","
                        + "\"field_type\":\"bigint\","
                        + "\"field_value\":[{\"rule_type\":\"NOT_NULL\"}]"
                        + "},"
                        + "{"
                        + "\"field_name\":\"unix_time\","
                        + "\"field_type\":\"bigint\","
                        + "\"field_value\":[{\"rule_type\":\"NOT_NULL\"}]"
                        + "}"
                        + "]";

        Object result = ConfigValueUtils.parseValue(assert_filed_rules).unwrapped();
        Assertions.assertInstanceOf(List.class, result);
    }

    @Test
    void testProbeJson() {
        String value = "[${X}]";
        List<int[]> placeholders = findPlaceholders(value);
        Assertions.assertEquals(placeholders.size(), 1);
        String probedJson = probeJson(value, placeholders);
        Assertions.assertEquals(probedJson, "[\"X\"]");
    }

    @Test
    void testEmptyPlaceholderThrows() {
        String value = "{\"k\":${}}";
        Assertions.assertThrows(
                PlaceholderUtils.PlaceholderSyntaxException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testUnclosedPlaceholderThrows() {
        String value = "{\"k\":${X}";
        Assertions.assertEquals(false, isStructured(value));

        // The placeholder `${X` lacks its closing brace, leaving the object unbalanced.
        // This ambiguous JSON-like value must be rejected, not silently treated as a string.
        Assertions.assertThrows(
                ConfigValueUtils.StructuredValueParseException.class,
                () -> ConfigValueUtils.parseValue(value));
    }

    @Test
    void testParseValueExceptionDoesNotLeakRawValue() {
        // Security regression (PR #12810 F2): the error must not echo the raw value or keep the
        // original exception as a cause.
        String secret = "s3cr3t-password";
        String value = "{\"password\":" + secret;
        ConfigValueUtils.StructuredValueParseException ex =
                Assertions.assertThrows(
                        ConfigValueUtils.StructuredValueParseException.class,
                        () -> ConfigValueUtils.parseValue(value));
        Assertions.assertFalse(ex.getMessage().contains(secret));
        Assertions.assertNull(ex.getCause());
    }
}
