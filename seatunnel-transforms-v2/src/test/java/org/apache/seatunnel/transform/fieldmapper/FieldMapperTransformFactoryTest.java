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

package org.apache.seatunnel.transform.fieldmapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.transform.common.TransformCommonOptions;
import org.apache.seatunnel.transform.common.TransformLevelRuleAssertions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class FieldMapperTransformFactoryTest {

    @Test
    void testTransformLevelRuleDetectionMatchesTheTableRule() {
        TransformLevelRuleAssertions.assertMatchesFactoryRule(
                new FieldMapperTransformFactory(), FieldMapperTransformConfig.FIELD_MAPPER);
    }

    private final OptionRule rule = new FieldMapperTransformFactory().optionRule();

    private void validate(Map<String, Object> config) {
        ConfigValidator.of(ReadonlyConfig.fromMap(config)).validate(rule);
    }

    @Test
    void testValidConfig() {
        Map<String, Object> cfg = new HashMap<>();
        Map<String, String> fieldMapper = new HashMap<>();
        fieldMapper.put("old_name", "new_name");
        cfg.put("field_mapper", fieldMapper);
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testDuplicateTargetsFail() {
        assertDuplicateTarget(Collections.singletonMap("field_mapper", duplicateTargets()));
    }

    @Test
    void testDuplicateTargetsInSecondTableFail() {
        Map<String, Object> second = tableRule();
        second.put("table_path", "test.second");
        second.put("field_mapper", duplicateTargets());
        OptionValidationException error =
                assertDuplicateTarget(
                        Collections.singletonMap(
                                "table_transform", Arrays.asList(tableRule(), second)));
        Assertions.assertTrue(error.getMessage().contains("test.second"), error.getMessage());
    }

    @Test
    void testTablesCanReuseOutputNames() {
        Map<String, Object> second = tableRule();
        second.put("table_path", "test.second");
        second.put("field_mapper", Collections.singletonMap("name", "name"));
        validate(Collections.singletonMap("table_transform", Arrays.asList(tableRule(), second)));
    }

    private Map<String, String> duplicateTargets() {
        Map<String, String> mapping = new HashMap<>();
        mapping.put("a", "x");
        mapping.put("b", "x");
        return mapping;
    }

    private OptionValidationException assertDuplicateTarget(Map<String, Object> config) {
        OptionValidationException error =
                Assertions.assertThrows(OptionValidationException.class, () -> validate(config));
        Assertions.assertTrue(error.getMessage().contains("field_mapper"), error.getMessage());
        Assertions.assertTrue(error.getMessage().contains("'x'"), error.getMessage());
        return error;
    }

    @Test
    void testMissingFieldMapperFails() {
        Map<String, Object> cfg = new HashMap<>();
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testEmptyFieldMapperFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("field_mapper", Collections.emptyMap());
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testTableTransformOnlyConfigPasses() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(tableRule()));
        Assertions.assertDoesNotThrow(() -> validate(cfg));
    }

    @Test
    void testTableTransformEntryWithoutTablePathFails() {
        Map<String, Object> entry = tableRule();
        entry.remove(TransformCommonOptions.TABLE_PATH.key());
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(entry));
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testTableTransformEntryMustSatisfyTheRule() {
        Map<String, Object> entry = tableRule();
        entry.remove("field_mapper");
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(entry));
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    /** A complete rule for a single table, used as a {@code table_transform} entry. */
    private Map<String, Object> tableRule() {
        Map<String, Object> entry = new HashMap<>();
        entry.put(TransformCommonOptions.TABLE_PATH.key(), "test.xyz");
        entry.put("field_mapper", Collections.singletonMap("name1", "name"));
        return entry;
    }
}
