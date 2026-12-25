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

package org.apache.seatunnel.transform.split;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.transform.common.TransformCommonOptions;
import org.apache.seatunnel.transform.common.TransformLevelRuleAssertions;
import org.apache.seatunnel.transform.exception.TransformException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class SplitTransformFactoryTest {

    @Test
    void testTransformLevelRuleDetectionMatchesTheTableRule() {
        TransformLevelRuleAssertions.assertMatchesFactoryRule(
                new SplitTransformFactory(),
                SplitTransformConfig.KEY_SEPARATOR,
                SplitTransformConfig.KEY_SPLIT_FIELD,
                SplitTransformConfig.KEY_OUTPUT_FIELDS);
    }

    private final OptionRule rule = new SplitTransformFactory().optionRule();

    private void validate(Map<String, Object> config) {
        ConfigValidator.of(ReadonlyConfig.fromMap(config)).validate(rule);
    }

    private Map<String, Object> validConfig() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put("separator", " ");
        cfg.put("split_field", "name");
        cfg.put("output_fields", Arrays.asList("first_name", "last_name"));
        return cfg;
    }

    @Test
    void testValidConfig() {
        Assertions.assertDoesNotThrow(() -> validate(validConfig()));
    }

    @Test
    void testMissingSeparatorFails() {
        Map<String, Object> cfg = validConfig();
        cfg.remove("separator");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMissingSplitFieldFails() {
        Map<String, Object> cfg = validConfig();
        cfg.remove("split_field");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testMissingOutputFieldsFails() {
        Map<String, Object> cfg = validConfig();
        cfg.remove("output_fields");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testEmptyOutputFieldsFails() {
        Map<String, Object> cfg = validConfig();
        cfg.put("output_fields", Collections.emptyList());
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
        entry.remove("separator");
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(entry));
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testIncompleteTransformLevelRuleWithTableTransformFails() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(tableRule()));
        cfg.put("separator", " ");
        Assertions.assertThrows(OptionValidationException.class, () -> validate(cfg));
    }

    @Test
    void testSplitFieldAfterColumnAddedBeforeIt() {
        PhysicalColumn id = PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null);
        PhysicalColumn name =
                PhysicalColumn.of("name", BasicType.STRING_TYPE, 32, true, null, null);
        CatalogTable table = catalogTable(id, name);
        SplitMultiCatalogTransform transform =
                new SplitMultiCatalogTransform(
                        Collections.singletonList(table), ReadonlyConfig.fromMap(validConfig()));

        Assertions.assertArrayEquals(
                new Object[] {1, "Ada Lovelace", "Ada", "Lovelace"},
                transform.map(new SeaTunnelRow(new Object[] {1, "Ada Lovelace"})).getFields());

        transform.mapSchemaChangeEvent(
                AlterTableAddColumnEvent.addFirst(
                        table.getTableId(),
                        PhysicalColumn.of("prefix", BasicType.STRING_TYPE, 32, true, null, null)));

        Assertions.assertArrayEquals(
                new Object[] {"guard", 1, "Grace Hopper", "Grace", "Hopper"},
                transform
                        .map(new SeaTunnelRow(new Object[] {"guard", 1, "Grace Hopper"}))
                        .getFields());
    }

    @Test
    void testSplitFieldAfterRestoringReorderedSchema() {
        PhysicalColumn id = PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null);
        PhysicalColumn name =
                PhysicalColumn.of("name", BasicType.STRING_TYPE, 32, true, null, null);
        SplitMultiCatalogTransform transform =
                new SplitMultiCatalogTransform(
                        Collections.singletonList(catalogTable(id, name)),
                        ReadonlyConfig.fromMap(validConfig()));
        transform.mapSchemaChangeEvent(new RestoreTableSchemaEvent(catalogTable(name, id)));

        Assertions.assertArrayEquals(
                new Object[] {"Grace Hopper", 1, "Grace", "Hopper"},
                transform.map(new SeaTunnelRow(new Object[] {"Grace Hopper", 1})).getFields());
    }

    @Test
    void testMissingSplitFieldAfterRestoringSchema() {
        PhysicalColumn id = PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null);
        PhysicalColumn name =
                PhysicalColumn.of("name", BasicType.STRING_TYPE, 32, true, null, null);
        PhysicalColumn title =
                PhysicalColumn.of("title", BasicType.STRING_TYPE, 32, true, null, null);
        SplitMultiCatalogTransform transform =
                new SplitMultiCatalogTransform(
                        Collections.singletonList(catalogTable(id, name)),
                        ReadonlyConfig.fromMap(validConfig()));

        TransformException exception =
                Assertions.assertThrows(
                        TransformException.class,
                        () ->
                                transform.mapSchemaChangeEvent(
                                        new RestoreTableSchemaEvent(catalogTable(id, title))));
        Assertions.assertTrue(
                exception
                        .getMessage()
                        .contains("The input field 'name' of 'Split' transform not found"));
    }

    @Test
    void testSplitTransformPreservesLegacySerializationIdentifier() {
        Assertions.assertEquals(
                1639310774856398916L,
                ObjectStreamClass.lookup(SplitTransform.class).getSerialVersionUID());
    }

    @Test
    void testLegacySerializedTransformSplitsAfterSchemaChange() throws Exception {
        SplitMultiCatalogTransform transform = readLegacySplitTransform();
        PhysicalColumn id = PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null);
        PhysicalColumn name =
                PhysicalColumn.of("name", BasicType.STRING_TYPE, 32, true, null, null);

        Assertions.assertArrayEquals(
                new Object[] {1, "Ada Lovelace", "Ada", "Lovelace"},
                transform.map(new SeaTunnelRow(new Object[] {1, "Ada Lovelace"})).getFields());

        transform.mapSchemaChangeEvent(
                AlterTableAddColumnEvent.addFirst(
                        catalogTable(id, name).getTableId(),
                        PhysicalColumn.of("prefix", BasicType.STRING_TYPE, 32, true, null, null)));

        Assertions.assertArrayEquals(
                new Object[] {"guard", 1, "Grace Hopper", "Grace", "Hopper"},
                transform
                        .map(new SeaTunnelRow(new Object[] {"guard", 1, "Grace Hopper"}))
                        .getFields());
    }

    private static SplitMultiCatalogTransform readLegacySplitTransform() throws Exception {
        try (InputStream resource =
                SplitTransformFactoryTest.class.getResourceAsStream(
                        "/serialization/legacy-split.base64")) {
            Assertions.assertNotNull(resource);
            BufferedReader reader =
                    new BufferedReader(new InputStreamReader(resource, StandardCharsets.US_ASCII));
            String line;
            while ((line = reader.readLine()) != null && !"-----BEGIN BASE64-----".equals(line)) {
                // Skip the license header.
            }
            Assertions.assertNotNull(line);
            StringBuilder encoded = new StringBuilder();
            while ((line = reader.readLine()) != null) {
                encoded.append(line);
            }
            try (ObjectInputStream input =
                    new ObjectInputStream(
                            new ByteArrayInputStream(
                                    Base64.getDecoder().decode(encoded.toString())))) {
                return (SplitMultiCatalogTransform) input.readObject();
            }
        }
    }

    private static CatalogTable catalogTable(PhysicalColumn first, PhysicalColumn second) {
        return CatalogTable.of(
                TableIdentifier.of("test", "test", "xyz"),
                TableSchema.builder().column(first).column(second).build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                null);
    }

    /** A complete rule for a single table, used as a {@code table_transform} entry. */
    private Map<String, Object> tableRule() {
        Map<String, Object> entry = new HashMap<>();
        entry.put(TransformCommonOptions.TABLE_PATH.key(), "test.xyz");
        entry.putAll(validConfig());
        return entry;
    }
}
