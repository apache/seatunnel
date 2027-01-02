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

package org.apache.seatunnel.api.configuration;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.impl.ConfigNumberUtils;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

public class ReadonlyConfigDecimalPrecisionTest {

    @Test
    public void testUnquotedDecimalLiteralsPreservePrecisionAndType() {
        String hocon =
                "int_val = 1\n"
                        + "long_val = 9007199254740992\n"
                        + "exact_double = 10.5\n"
                        + "whole_double = 10.0\n"
                        + "max_bound = 9007199254740993.0\n"
                        + "min_bound = 9007199254740995.0\n"
                        + "high_precision_frac = 0.99999999999999999\n";

        Config config = ConfigFactory.parseString(hocon);
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(config);
        Map<String, Object> sourceMap = readonlyConfig.getSourceMap();

        assertEquals(1, sourceMap.get("int_val"));
        assertInstanceOf(Integer.class, sourceMap.get("int_val"));

        assertEquals(9007199254740992L, sourceMap.get("long_val"));
        assertInstanceOf(Long.class, sourceMap.get("long_val"));

        assertEquals(10.5, sourceMap.get("exact_double"));
        assertInstanceOf(Double.class, sourceMap.get("exact_double"));

        assertEquals(10.0, sourceMap.get("whole_double"));
        assertInstanceOf(Double.class, sourceMap.get("whole_double"));

        assertEquals(new BigDecimal("9007199254740993.0"), sourceMap.get("max_bound"));
        assertEquals(new BigDecimal("9007199254740995.0"), sourceMap.get("min_bound"));
        assertEquals(new BigDecimal("0.99999999999999999"), sourceMap.get("high_precision_frac"));

        // Round-trip through toConfig() retains the original numeric text.
        Config roundTripped = readonlyConfig.toConfig();
        assertEquals(
                "9007199254740993.0",
                ConfigNumberUtils.getOriginalText(roundTripped.getValue("max_bound")));
        assertEquals(
                "9007199254740995.0",
                ConfigNumberUtils.getOriginalText(roundTripped.getValue("min_bound")));
        assertEquals(
                "0.99999999999999999",
                ConfigNumberUtils.getOriginalText(roundTripped.getValue("high_precision_frac")));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testNestedListAndMapDecimalPrecision() {
        String hocon =
                "rules {\n"
                        + "  field_rules = [{\n"
                        + "    field_name = \"id\"\n"
                        + "    field_value = [{\n"
                        + "      rule_type = MAX\n"
                        + "      rule_value = 9007199254740993.0\n"
                        + "    }]\n"
                        + "  }]\n"
                        + "}\n";

        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(ConfigFactory.parseString(hocon));
        Map<String, Object> rules =
                (Map<String, Object>) readonlyConfig.getSourceMap().get("rules");
        List<Map<String, Object>> fieldRules = (List<Map<String, Object>>) rules.get("field_rules");
        List<Map<String, Object>> fieldValues =
                (List<Map<String, Object>>) fieldRules.get(0).get("field_value");

        assertEquals(new BigDecimal("9007199254740993.0"), fieldValues.get(0).get("rule_value"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetNestedOptionPreservesExactDecimal() {
        String hocon =
                "rules {\n"
                        + "  field_rules = [{\n"
                        + "    field_name = \"id\"\n"
                        + "    field_value = [\n"
                        + "      { rule_type = MAX, rule_value = 9007199254740993.0 },\n"
                        + "      { rule_type = MIN, rule_value = 9007199254740995.0 },\n"
                        + "      { rule_type = MAX, rule_value = 10.5 }\n"
                        + "    ]\n"
                        + "  }]\n"
                        + "}\n";

        Option<Map<String, Object>> rulesOption =
                Options.key("rules")
                        .type(
                                new org.apache.seatunnel.shade.com.fasterxml.jackson.core.type
                                                .TypeReference<
                                        Map<String, Object>>() {})
                        .noDefaultValue();

        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(ConfigFactory.parseString(hocon));
        Map<String, Object> rules = readonlyConfig.get(rulesOption);
        List<Map<String, Object>> fieldRules = (List<Map<String, Object>>) rules.get("field_rules");
        List<Map<String, Object>> fieldValues =
                (List<Map<String, Object>>) fieldRules.get(0).get("field_value");

        assertEquals(new BigDecimal("9007199254740993.0"), fieldValues.get(0).get("rule_value"));
        assertInstanceOf(BigDecimal.class, fieldValues.get(0).get("rule_value"));
        assertEquals(new BigDecimal("9007199254740995.0"), fieldValues.get(1).get("rule_value"));
        assertInstanceOf(BigDecimal.class, fieldValues.get(1).get("rule_value"));
        assertEquals(10.5, fieldValues.get(2).get("rule_value"));
        assertInstanceOf(Double.class, fieldValues.get(2).get("rule_value"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testExponentNotationScaleZeroPreservesDecimalMarker() {
        String hocon =
                "exp_scale_zero = 9.007199254740993e15\n"
                        + "exp_scale_one = 9.0071992547409930e15\n"
                        + "rules {\n"
                        + "  field_rules = [{\n"
                        + "    field_name = \"id\"\n"
                        + "    field_value = [\n"
                        + "      { rule_type = MAX, rule_value = 9.007199254740993e15 },\n"
                        + "      { rule_type = MIN, rule_value = 9.0071992547409930e15 }\n"
                        + "    ]\n"
                        + "  }]\n"
                        + "}\n";

        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(ConfigFactory.parseString(hocon));
        assertEquals(
                new BigDecimal("9007199254740993.0"),
                readonlyConfig.getSourceMap().get("exp_scale_zero"));
        assertEquals(
                new BigDecimal("9007199254740993.0"),
                readonlyConfig.getSourceMap().get("exp_scale_one"));

        // Round-trip through toConfig() retains the decimal marker.
        Config roundTripped = readonlyConfig.toConfig();
        assertEquals(
                "9007199254740993.0",
                ConfigNumberUtils.getOriginalText(roundTripped.getValue("exp_scale_zero")));
        assertEquals(
                "9007199254740993.0",
                ConfigNumberUtils.getOriginalText(roundTripped.getValue("exp_scale_one")));

        // Nested option deserialization preserves BigDecimal instead of Double/Long.
        Option<Map<String, Object>> rulesOption =
                Options.key("rules")
                        .type(
                                new org.apache.seatunnel.shade.com.fasterxml.jackson.core.type
                                                .TypeReference<
                                        Map<String, Object>>() {})
                        .noDefaultValue();
        Map<String, Object> rules = readonlyConfig.get(rulesOption);
        List<Map<String, Object>> fieldRules = (List<Map<String, Object>>) rules.get("field_rules");
        List<Map<String, Object>> fieldValues =
                (List<Map<String, Object>>) fieldRules.get(0).get("field_value");

        assertEquals(new BigDecimal("9007199254740993.0"), fieldValues.get(0).get("rule_value"));
        assertInstanceOf(BigDecimal.class, fieldValues.get(0).get("rule_value"));
        assertEquals(new BigDecimal("9007199254740993.0"), fieldValues.get(1).get("rule_value"));
        assertInstanceOf(BigDecimal.class, fieldValues.get(1).get("rule_value"));
    }
}
