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

package org.apache.seatunnel.flink.assertion;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigValue;

import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.MapType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.connectors.seatunnel.assertion.excecutor.AssertExecutor;
import org.apache.seatunnel.connectors.seatunnel.assertion.rule.AssertFieldRule;
import org.apache.seatunnel.connectors.seatunnel.assertion.rule.AssertRuleParser;
import org.apache.seatunnel.format.json.JsonToRowConverters;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class AssertExecutorTest {
    SeaTunnelRow row = new SeaTunnelRow(new Object[] {"jared", 17});
    SeaTunnelRowType rowType =
            new SeaTunnelRowType(
                    new String[] {"name", "age"},
                    new SeaTunnelDataType[] {BasicType.STRING_TYPE, BasicType.INT_TYPE});
    private final SeaTunnelRowType oneInt =
            new SeaTunnelRowType(new String[] {"a"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
    private final SeaTunnelRowType twoInts =
            new SeaTunnelRowType(
                    new String[] {"a", "b"},
                    new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.INT_TYPE});
    AssertExecutor assertExecutor = new AssertExecutor();

    @Test
    public void testFailWithType() {
        List<AssertFieldRule> rules = Lists.newArrayList();
        AssertFieldRule rule1 = new AssertFieldRule();
        rule1.setFieldName("name");
        rule1.setFieldType(BasicType.INT_TYPE);
        rules.add(rule1);

        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNotNull(failRule);
    }

    /**
     * field_type is optional in the field rule definition. A rule that does not configure it must
     * check the value against the field type of the incoming row instead of dereferencing the
     * missing type.
     */
    @Test
    public void testNotNullRuleWithoutConfiguredFieldType() {
        AssertFieldRule rule = newFieldRule("name", AssertFieldRule.AssertRuleType.NOT_NULL);
        List<AssertFieldRule> rules = Collections.singletonList(rule);

        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNull(failRule);
    }

    /** Omitting field_type must not weaken the configured value rules. */
    @Test
    public void testValueRuleStillFailsWithoutConfiguredFieldType() {
        AssertFieldRule rule = newFieldRule("name", AssertFieldRule.AssertRuleType.MIN_LENGTH);
        rule.getFieldRules().get(0).setRuleValue(10.0);
        List<AssertFieldRule> rules = Collections.singletonList(rule);

        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNotNull(failRule);
        assertEquals("name", failRule.getFieldName());
    }

    /** A null value is judged only by the value rules, with or without a configured field_type. */
    @Test
    public void testNullValueWithoutConfiguredFieldType() {
        SeaTunnelRow nullNameRow = new SeaTunnelRow(new Object[] {null, 17});
        AssertFieldRule notNullRule = newFieldRule("name", AssertFieldRule.AssertRuleType.NOT_NULL);
        AssertFieldRule nullRule = newFieldRule("name", AssertFieldRule.AssertRuleType.NULL);
        List<AssertFieldRule> notNullRules = Collections.singletonList(notNullRule);
        List<AssertFieldRule> nullRules = Collections.singletonList(nullRule);

        AssertFieldRule failRule =
                assertExecutor.fail(nullNameRow, rowType, notNullRules).orElse(null);
        assertNotNull(failRule);
        assertNull(assertExecutor.fail(nullNameRow, rowType, nullRules).orElse(null));
    }

    /** An explicitly configured field_type is still the type the value has to match. */
    @Test
    public void testConfiguredNullFieldTypeRejectsNonNullValue() {
        AssertFieldRule rule = newFieldRule("name", AssertFieldRule.AssertRuleType.NOT_NULL);
        rule.setFieldType(BasicType.VOID_TYPE);
        List<AssertFieldRule> rules = Collections.singletonList(rule);

        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNotNull(failRule);
    }

    /** An unknown field name still fails fast instead of being skipped. */
    @Test
    public void testUnknownFieldNameStillThrows() {
        AssertFieldRule rule = newFieldRule("unknown", AssertFieldRule.AssertRuleType.NOT_NULL);
        List<AssertFieldRule> rules = Collections.singletonList(rule);

        assertThrows(
                IllegalArgumentException.class, () -> assertExecutor.fail(row, rowType, rules));
    }

    /**
     * Public configuration path: field_rules parsed from the plugin config without field_type must
     * still validate the incoming row.
     */
    @Test
    public void testFieldRulesWithoutFieldTypeFromConfig() {
        String rulesConfig =
                "rules = [{field_name = name, field_value = [{rule_type = NOT_NULL},"
                        + " {rule_type = MIN_LENGTH, rule_value = 3}]},"
                        + " {field_name = age, field_value = [{rule_type = NOT_NULL},"
                        + " {rule_type = MIN, rule_value = 13}]}]";
        List<? extends Config> ruleConfigList =
                ConfigFactory.parseString(rulesConfig).getConfigList("rules");

        List<AssertFieldRule> rules = new AssertRuleParser().parseRules(ruleConfigList);
        assertNull(rules.get(0).getFieldType());
        assertNull(rules.get(1).getFieldType());
        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNull(failRule);
    }

    @Test
    public void testFieldRulesWithoutFieldValueFromConfig() {
        String rulesConfig = "rules = [{field_name = age, field_type = int}]";
        List<? extends Config> ruleConfigList =
                ConfigFactory.parseString(rulesConfig).getConfigList("rules");

        List<AssertFieldRule> rules = new AssertRuleParser().parseRules(ruleConfigList);
        assertEquals(Collections.emptyList(), rules.get(0).getFieldRules());
        assertNull(assertExecutor.fail(row, rowType, rules).orElse(null));
    }

    @Test
    public void testNullFieldValueRulesAreTreatedAsEmpty() {
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("age");
        rule.setFieldType(BasicType.INT_TYPE);

        assertNull(assertExecutor.fail(row, rowType, Collections.singletonList(rule)).orElse(null));
    }

    @Test
    public void testFieldRulesWithExplicitEmptyFieldValueFromConfig() {
        String rulesConfig = "rules = [{field_name = age, field_type = int, field_value = []}]";
        List<? extends Config> ruleConfigList =
                ConfigFactory.parseString(rulesConfig).getConfigList("rules");

        List<AssertFieldRule> rules = new AssertRuleParser().parseRules(ruleConfigList);
        assertNull(assertExecutor.fail(row, rowType, rules).orElse(null));
    }

    @Test
    public void testFieldRulesWithoutFieldValueStillChecksConfiguredType() {
        String rulesConfig = "rules = [{field_name = age, field_type = string}]";
        List<? extends Config> ruleConfigList =
                ConfigFactory.parseString(rulesConfig).getConfigList("rules");

        List<AssertFieldRule> rules = new AssertRuleParser().parseRules(ruleConfigList);
        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNotNull(failRule);
    }

    @Test
    public void testConfiguredValueRuleStillAppliesWhenFieldValueIsPresent() {
        String rulesConfig =
                "rules = [{field_name = age, field_type = int, "
                        + "field_value = [{rule_type = MIN, rule_value = 18}]}]";
        List<? extends Config> ruleConfigList =
                ConfigFactory.parseString(rulesConfig).getConfigList("rules");

        List<AssertFieldRule> rules = new AssertRuleParser().parseRules(ruleConfigList);
        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNotNull(failRule);
    }

    private AssertFieldRule newFieldRule(
            String fieldName, AssertFieldRule.AssertRuleType ruleType) {
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName(fieldName);
        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setRuleType(ruleType);
        rule.setFieldRules(Collections.singletonList(valueRule));
        return rule;
    }

    @Test
    public void testFailWithValue() {
        List<AssertFieldRule> rules = Lists.newArrayList();
        AssertFieldRule rule1 = getFieldRule4Name();
        AssertFieldRule rule2 = getFieldRule4Age();

        rules.add(rule1);
        rules.add(rule2);

        AssertFieldRule failRule = assertExecutor.fail(row, rowType, rules).orElse(null);
        assertNull(failRule);
    }

    private AssertFieldRule getFieldRule4Age() {
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("age");
        rule.setFieldType(BasicType.INT_TYPE);

        List<AssertFieldRule.AssertRule> valueRules = Lists.newArrayList();

        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setRuleType(AssertFieldRule.AssertRuleType.NOT_NULL);
        AssertFieldRule.AssertRule valueRule1 = new AssertFieldRule.AssertRule();
        valueRule1.setRuleType(AssertFieldRule.AssertRuleType.MIN);
        valueRule1.setRuleValue(13.0);
        AssertFieldRule.AssertRule valueRule2 = new AssertFieldRule.AssertRule();
        valueRule2.setRuleType(AssertFieldRule.AssertRuleType.MAX);
        valueRule2.setRuleValue(25.0);

        valueRules.add(valueRule);
        valueRules.add(valueRule1);
        valueRules.add(valueRule2);
        rule.setFieldRules(valueRules);
        return rule;
    }

    private AssertFieldRule getFieldRule4Name() {
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("name");
        rule.setFieldType(BasicType.STRING_TYPE);

        List<AssertFieldRule.AssertRule> valueRules = Lists.newArrayList();

        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setRuleType(AssertFieldRule.AssertRuleType.NOT_NULL);
        AssertFieldRule.AssertRule valueRule1 = new AssertFieldRule.AssertRule();
        valueRule1.setRuleType(AssertFieldRule.AssertRuleType.MIN_LENGTH);
        valueRule1.setRuleValue(3.0);
        AssertFieldRule.AssertRule valueRule2 = new AssertFieldRule.AssertRule();
        valueRule2.setRuleType(AssertFieldRule.AssertRuleType.MAX_LENGTH);
        valueRule2.setRuleValue(5.0);

        valueRules.add(valueRule);
        valueRules.add(valueRule1);
        valueRules.add(valueRule2);
        rule.setFieldRules(valueRules);
        return rule;
    }

    @Test
    public void testDecimalTypeCheck() {
        assertFieldRuleNotNull(new DecimalType(10, 2), new BigDecimal("99999999.90"));
    }

    @Test
    public void testDecimalTypeCheckError() {
        List<AssertFieldRule> rules = Lists.newArrayList();
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("c_mock");
        DecimalType assertFieldType = new DecimalType(1, 0);
        rule.setFieldType(assertFieldType);

        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setRuleType(AssertFieldRule.AssertRuleType.NOT_NULL);
        rule.setFieldRules(Collections.singletonList(valueRule));
        rules.add(rule);

        SeaTunnelRow mockRow = new SeaTunnelRow(new Object[] {BigDecimal.valueOf(99999999.99)});
        SeaTunnelRowType mockType =
                new SeaTunnelRowType(
                        new String[] {"c_mock"}, new SeaTunnelDataType[] {new DecimalType(10, 2)});

        AssertFieldRule failRule = assertExecutor.fail(mockRow, mockType, rules).orElse(null);
        assertNotNull(failRule);
        assertEquals(assertFieldType, failRule.getFieldType());
        assertEquals("c_mock", failRule.getFieldName());
    }

    @Test
    public void testDecimalEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"999999.90\" }").getValue("equals_to"),
                new DecimalType(10, 2),
                new BigDecimal("999999.90"));
    }

    @Test
    public void testRowTypeCheck() {
        SeaTunnelRowType assertFieldType =
                new SeaTunnelRowType(
                        new String[] {"c_0"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        assertFieldRuleNotNull(assertFieldType, new SeaTunnelRow(new Object[] {0}));
    }

    @Test
    public void testNestedRowMissingField() {
        assertNotNull(validateNestedRow(twoInts, oneInt, 1));
    }

    @Test
    public void testNestedRowExtraField() {
        assertNotNull(validateNestedRow(oneInt, twoInts, 1, 2));
    }

    @Test
    public void testNestedRowMatchingFields() {
        assertNull(validateNestedRow(twoInts, twoInts, 1, 2));
    }

    @Test
    public void testNestedRowWrongFieldType() {
        SeaTunnelRowType intAndString =
                new SeaTunnelRowType(
                        new String[] {"a", "b"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        assertNotNull(validateNestedRow(twoInts, intAndString, 1, "2"));
    }

    private AssertFieldRule validateNestedRow(
            SeaTunnelRowType expected, SeaTunnelRowType actual, Object... fields) {
        AssertFieldRule rule = newFieldRule("x", AssertFieldRule.AssertRuleType.NOT_NULL);
        rule.setFieldType(expected);
        SeaTunnelRowType inputType =
                new SeaTunnelRowType(new String[] {"x"}, new SeaTunnelDataType[] {actual});
        SeaTunnelRow input = new SeaTunnelRow(new Object[] {new SeaTunnelRow(fields)});
        return assertExecutor.fail(input, inputType, Collections.singletonList(rule)).orElse(null);
    }

    @Test
    public void testRowEqualsTo() {
        SeaTunnelRowType assertFieldType =
                new SeaTunnelRowType(
                        new String[] {"c_0", "c_1"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = [0, \"xx\"]}").getValue("equals_to"),
                assertFieldType,
                new SeaTunnelRow(new Object[] {0, "xx"}));
    }

    @Test
    public void testNestRowEqualsTo() {
        SeaTunnelRowType assertFieldType =
                new SeaTunnelRowType(
                        new String[] {"c_0"},
                        new SeaTunnelDataType[] {
                            new SeaTunnelRowType(
                                    new String[] {"c_0_0"},
                                    new SeaTunnelDataType[] {BasicType.INT_TYPE})
                        });
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = [[1]]}").getValue("equals_to"),
                assertFieldType,
                new SeaTunnelRow(new Object[] {new SeaTunnelRow(new Object[] {1})}));
    }

    @Test
    public void testRowEqualsToWithNullArray() {
        SeaTunnelRowType type =
                new SeaTunnelRowType(
                        new String[] {"items"}, new SeaTunnelDataType[] {ArrayType.INT_ARRAY_TYPE});
        ConfigValue expected =
                ConfigFactory.parseString("equals_to = [null]").getValue("equals_to");
        assertFieldRuleEqualsTo(expected, type, new SeaTunnelRow(new Object[] {null}));
        assertFieldRuleEqualsTo(
                expected, type, new SeaTunnelRow(new Object[] {new Integer[] {1}}), false);
    }

    @Test
    public void testArrayEqualsToWithNullElement() {
        ConfigValue expected =
                ConfigFactory.parseString("equals_to = [null, 1]").getValue("equals_to");
        assertFieldRuleEqualsTo(expected, ArrayType.INT_ARRAY_TYPE, new Integer[] {null, 1});
        assertFieldRuleEqualsTo(
                expected, ArrayType.INT_ARRAY_TYPE, new Integer[] {null, null}, false);
    }

    @Test
    public void testMapEqualsToWithNullValue() {
        MapType<String, String> type = new MapType<>(BasicType.STRING_TYPE, BasicType.STRING_TYPE);
        ConfigValue expected =
                ConfigFactory.parseString("equals_to = { k0 = null }").getValue("equals_to");
        assertFieldRuleEqualsTo(expected, type, Collections.singletonMap("k0", null));
        assertFieldRuleEqualsTo(expected, type, Collections.singletonMap("k1", null), false);
    }

    @Test
    public void testArrayTypeCheck() {
        assertFieldRuleNotNull(ArrayType.INT_ARRAY_TYPE, new Integer[] {0, 1, 2});
    }

    @Test
    public void testArrayEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = [0, 1, 2]}").getValue("equals_to"),
                ArrayType.INT_ARRAY_TYPE,
                new Integer[] {0, 1, 2});
    }

    @Test
    public void testMapTypeCheck() {
        Map<String, String> map = new HashMap<>();
        map.put("k0", "v0");
        assertFieldRuleNotNull(
                new MapType<String, String>(BasicType.STRING_TYPE, BasicType.STRING_TYPE), map);
    }

    @Test
    public void testMapEqualsTo() {
        Map<String, String> map = new HashMap<>();
        map.put("k0", "v0");
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = { k0 = v0 } }").getValue("equals_to"),
                new MapType<String, String>(BasicType.STRING_TYPE, BasicType.STRING_TYPE),
                map);
    }

    @Test
    public void testSparseFloatVectorTypeCheck() {
        Map<Integer, Float> vector = new HashMap<>();
        vector.put(0, 0.1F);
        vector.put(3, 0.5F);

        assertFieldRuleNotNull(VectorType.VECTOR_SPARSE_FLOAT_TYPE, vector);
    }

    @Test
    public void testNullTypeCheck() {
        assertFieldRuleNull(BasicType.VOID_TYPE, null);
    }

    @Test
    public void testStringEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"string\" }").getValue("equals_to"),
                BasicType.STRING_TYPE,
                "string");
    }

    @Test
    public void testBooleanEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = false }").getValue("equals_to"),
                BasicType.BOOLEAN_TYPE,
                false);
    }

    @Test
    public void testTinyIntEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 1 }").getValue("equals_to"),
                BasicType.BYTE_TYPE,
                (byte) 1);
    }

    @Test
    public void testSmallIntEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 1 }").getValue("equals_to"),
                BasicType.SHORT_TYPE,
                (short) 1);
    }

    @Test
    public void testIntEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 333 }").getValue("equals_to"),
                BasicType.INT_TYPE,
                (int) 333);
    }

    @Test
    public void testBigIntEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 323232 }").getValue("equals_to"),
                BasicType.LONG_TYPE,
                (long) 323232L);
    }

    @Test
    public void testFloatEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 3.1 }").getValue("equals_to"),
                BasicType.FLOAT_TYPE,
                (float) 3.1);
    }

    @Test
    public void testDoubleEqualsTo() {
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = 19.33333 }").getValue("equals_to"),
                BasicType.DOUBLE_TYPE,
                (double) 19.33333);
    }

    @Test
    public void testBytesEqualsTo() throws IOException {
        byte[] bytes = "010101".getBytes();
        String base64Str = Base64.getEncoder().encodeToString("010101".getBytes());
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"" + base64Str + "\" }")
                        .getValue("equals_to"),
                PrimitiveByteArrayType.INSTANCE,
                (byte[]) bytes);
    }

    @Test
    public void testDateEqualsTo() throws IOException {
        String dateStr = "2024-01-24";
        LocalDate date =
                DateTimeFormatter.ISO_LOCAL_DATE.parse(dateStr).query(TemporalQueries.localDate());
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"" + dateStr + "\" }")
                        .getValue("equals_to"),
                LocalTimeType.LOCAL_DATE_TYPE,
                (LocalDate) date);
    }

    @Test
    public void testTimeEqualsTo() throws IOException {
        String timeStr = "12:11:34";
        LocalTime time =
                JsonToRowConverters.TIME_FORMAT.parse(timeStr).query(TemporalQueries.localTime());
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"" + timeStr + "\" }")
                        .getValue("equals_to"),
                LocalTimeType.LOCAL_TIME_TYPE,
                (LocalTime) time);
    }

    @Test
    public void testTimestampEqualsTo() throws IOException {
        String timestampStr = "2024-01-24T12:11:34.123";
        TemporalAccessor parsedTimestamp =
                DateTimeFormatter.ISO_LOCAL_DATE_TIME.parse(timestampStr);
        LocalTime time = parsedTimestamp.query(TemporalQueries.localTime());
        LocalDate date = parsedTimestamp.query(TemporalQueries.localDate());
        LocalDateTime timestamp = LocalDateTime.of(date, time);
        assertFieldRuleEqualsTo(
                ConfigFactory.parseString("{equals_to = \"" + timestampStr + "\" }")
                        .getValue("equals_to"),
                LocalTimeType.LOCAL_DATE_TIME_TYPE,
                (LocalDateTime) timestamp);
    }

    private void assertFieldRuleNotNull(SeaTunnelDataType<?> type, Object value) {
        assertFieldRuleMayNull(type, value, false);
    }

    private void assertFieldRuleNull(SeaTunnelDataType<?> type, Object value) {
        assertFieldRuleMayNull(type, value, true);
    }

    private void assertFieldRuleMayNull(SeaTunnelDataType<?> type, Object value, boolean isNull) {
        List<AssertFieldRule> rules = Lists.newArrayList();
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("c_mock");
        rule.setFieldType(type);

        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setRuleType(
                isNull
                        ? AssertFieldRule.AssertRuleType.NULL
                        : AssertFieldRule.AssertRuleType.NOT_NULL);

        rule.setFieldRules(Collections.singletonList(valueRule));
        rules.add(rule);

        SeaTunnelRow mockRow = new SeaTunnelRow(new Object[] {value});
        SeaTunnelRowType mockType =
                new SeaTunnelRowType(new String[] {"c_mock"}, new SeaTunnelDataType[] {type});

        AssertFieldRule failRule = assertExecutor.fail(mockRow, mockType, rules).orElse(null);
        assertNull(failRule);
    }

    private void assertFieldRuleEqualsTo(
            ConfigValue equalsTo, SeaTunnelDataType<?> type, Object expected) {
        assertFieldRuleEqualsTo(equalsTo, type, expected, true);
    }

    private void assertFieldRuleEqualsTo(
            ConfigValue equalsTo, SeaTunnelDataType<?> type, Object expected, boolean isEqualsTo) {
        List<AssertFieldRule> rules = Lists.newArrayList();
        AssertFieldRule rule = new AssertFieldRule();
        rule.setFieldName("c_mock");
        rule.setFieldType(type);

        AssertFieldRule.AssertRule valueRule = new AssertFieldRule.AssertRule();
        valueRule.setEqualTo(equalsTo.unwrapped());

        rule.setFieldRules(Collections.singletonList(valueRule));
        rules.add(rule);

        SeaTunnelRow mockRow = new SeaTunnelRow(new Object[] {expected});
        SeaTunnelRowType mockType =
                new SeaTunnelRowType(new String[] {"c_mock"}, new SeaTunnelDataType[] {type});

        AssertFieldRule failRule = assertExecutor.fail(mockRow, mockType, rules).orElse(null);
        if (isEqualsTo) {
            assertNull(failRule);
        } else {
            assertNotNull(failRule);
        }
    }

    @Test
    public void testBigintMinMaxExactBounds() {
        SeaTunnelRowType schema =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});

        // MAX = 9007199254740992
        List<AssertFieldRule> maxRules = buildRule("id", "MAX", 9007199254740992L);
        assertNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {9007199254740992L}), schema, maxRules)
                        .orElse(null));
        assertNotNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {9007199254740993L}), schema, maxRules)
                        .orElse(null));
        assertNotNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {9007199254740994L}), schema, maxRules)
                        .orElse(null));

        // MIN = 9007199254740993
        List<AssertFieldRule> minRules = buildRule("id", "MIN", 9007199254740993L);
        assertNotNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {9007199254740992L}), schema, minRules)
                        .orElse(null));

        // MIN = -9007199254740992
        List<AssertFieldRule> negMinRules = buildRule("id", "MIN", -9007199254740992L);
        assertNotNull(
                assertExecutor
                        .fail(
                                new SeaTunnelRow(new Object[] {-9007199254740993L}),
                                schema,
                                negMinRules)
                        .orElse(null));

        // Fractional bound check
        SeaTunnelRowType doubleSchema =
                new SeaTunnelRowType(
                        new String[] {"val"}, new SeaTunnelDataType<?>[] {BasicType.DOUBLE_TYPE});
        List<AssertFieldRule> fracMaxRules = buildRule("val", "MAX", 10.5);
        assertNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {10.5}), doubleSchema, fracMaxRules)
                        .orElse(null));
        assertNotNull(
                assertExecutor
                        .fail(new SeaTunnelRow(new Object[] {10.51}), doubleSchema, fracMaxRules)
                        .orElse(null));

        // Quoted decimal bound preserves exact precision
        List<AssertFieldRule> quotedExactMaxPassRules =
                buildRule("id", "MAX", "9007199254740993.0");
        assertNull(
                assertExecutor
                        .fail(
                                new SeaTunnelRow(new Object[] {9007199254740993L}),
                                schema,
                                quotedExactMaxPassRules)
                        .orElse(null));
        List<AssertFieldRule> quotedExactMaxFailRules =
                buildRule("id", "MAX", "9007199254740992.0");
        assertNotNull(
                assertExecutor
                        .fail(
                                new SeaTunnelRow(new Object[] {9007199254740993L}),
                                schema,
                                quotedExactMaxFailRules)
                        .orElse(null));
    }

    @Test
    public void testFloatingPointRowEqualityAtPowerOfTwo() {
        long twoToSixty = 1152921504606846976L;
        List<AssertFieldRule> maxRules = buildRule("val", "MAX", twoToSixty);
        List<AssertFieldRule> minRules = buildRule("val", "MIN", twoToSixty);

        SeaTunnelRowType doubleSchema =
                new SeaTunnelRowType(
                        new String[] {"val"}, new SeaTunnelDataType<?>[] {BasicType.DOUBLE_TYPE});
        SeaTunnelRow doubleRow = new SeaTunnelRow(new Object[] {(double) twoToSixty});
        assertNull(assertExecutor.fail(doubleRow, doubleSchema, maxRules).orElse(null));
        assertNull(assertExecutor.fail(doubleRow, doubleSchema, minRules).orElse(null));

        SeaTunnelRowType floatSchema =
                new SeaTunnelRowType(
                        new String[] {"val"}, new SeaTunnelDataType<?>[] {BasicType.FLOAT_TYPE});
        SeaTunnelRow floatRow = new SeaTunnelRow(new Object[] {(float) twoToSixty});
        assertNull(assertExecutor.fail(floatRow, floatSchema, maxRules).orElse(null));
        assertNull(assertExecutor.fail(floatRow, floatSchema, minRules).orElse(null));
    }

    private List<AssertFieldRule> buildRule(String fieldName, String ruleType, Object ruleValue) {
        Map<String, Object> bound = new HashMap<>();
        bound.put("rule_type", ruleType);
        bound.put("rule_value", ruleValue);
        Map<String, Object> field = new HashMap<>();
        field.put("field_name", fieldName);
        field.put("field_value", Collections.singletonList(bound));
        return new AssertRuleParser()
                .parseRules(Collections.singletonList(ConfigFactory.parseMap(field)));
    }
}
