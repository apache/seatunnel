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

package org.apache.seatunnel.transform.copy;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.transform.common.TransformCommonOptions;
import org.apache.seatunnel.transform.filter.FilterFieldMultiCatalogTransform;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

class CopyFieldMultiCatalogTransformTest {

    @Test
    void allMatchModeAppliesCopyRulesInDeclarationOrder() {
        CatalogTable table = catalogTable();
        String tablePath = table.getTableId().toTablePath().toString();
        CopyFieldMultiCatalogTransform transform =
                new CopyFieldMultiCatalogTransform(
                        Collections.singletonList(table), allMatchConfig(tablePath));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1, "name-value"});
        row.setTableId(tablePath);

        SeaTunnelRow output = transform.map(row);

        Assertions.assertEquals(
                Arrays.asList("id", "name", "name2", "name3"), fieldNames(transform));
        Assertions.assertEquals(4, output.getArity());
        Assertions.assertEquals("name-value", output.getField(2));
        Assertions.assertEquals("name-value", output.getField(3));
    }

    @Test
    void copyUsesFilterColumnOrderAfterModifyColumnFirst() {
        SeaTunnelRowType sourceRowType =
                new SeaTunnelRowType(
                        new String[] {"name", "city"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "orders", sourceRowType);
        FilterFieldMultiCatalogTransform filter =
                new FilterFieldMultiCatalogTransform(
                        Collections.singletonList(table),
                        ReadonlyConfig.fromMap(
                                Collections.singletonMap(
                                        "include_fields", Arrays.asList("name", "city"))));
        CopyFieldMultiCatalogTransform copy =
                new CopyFieldMultiCatalogTransform(
                        filter.getProducedCatalogTables(),
                        ReadonlyConfig.fromMap(
                                Collections.singletonMap(
                                        CopyTransformConfig.FIELDS.key(),
                                        Collections.singletonMap("name_copy", "name"))));

        SchemaChangeEvent filteredEvent =
                filter.mapSchemaChangeEvent(
                        AlterTableModifyColumnEvent.modifyFirst(
                                table.getTableId(),
                                PhysicalColumn.of(
                                        "city", BasicType.STRING_TYPE, 64L, true, null, null)));
        if (filteredEvent != null) {
            copy.setInputCatalogTables(filter.getProducedCatalogTables());
            copy.mapSchemaChangeEvent(filteredEvent);
        }

        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {"Paris", "Alice"});
        sourceRow.setTableId(table.getTableId().toTablePath().toString());
        SeaTunnelRow filteredRow = filter.map(sourceRow);
        Assertions.assertArrayEquals(new Object[] {"Alice", "Paris"}, filteredRow.getFields());
        Assertions.assertArrayEquals(
                new Object[] {"Alice", "Paris", "Alice"}, copy.map(filteredRow).getFields());
        Assertions.assertEquals(Arrays.asList("name", "city", "name_copy"), fieldNames(copy));
    }

    @Test
    void allMatchModeUsesPreviousRuleTypeWhenSourceAddsCopyDestination() {
        CatalogTable table = catalogTable();
        String tablePath = table.getTableId().toTablePath().toString();
        CopyFieldMultiCatalogTransform transform =
                new CopyFieldMultiCatalogTransform(
                        Collections.singletonList(table), allMatchConfig(tablePath));

        transform.mapSchemaChangeEvent(
                AlterTableAddColumnEvent.add(
                        table.getTableId(),
                        PhysicalColumn.of(
                                "name2", PrimitiveByteArrayType.INSTANCE, 64L, true, null, null)));
        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {1, "Alice", new byte[] {1}});
        sourceRow.setTableId(tablePath);

        Assertions.assertArrayEquals(
                new Object[] {1, "Alice", "Alice", "Alice"}, transform.map(sourceRow).getFields());
        SeaTunnelRowType outputType =
                transform.getProducedCatalogTable().getTableSchema().toPhysicalRowDataType();
        Assertions.assertEquals(
                BasicType.STRING_TYPE, outputType.getFieldType(outputType.indexOf("name2")));
        Assertions.assertEquals(
                BasicType.STRING_TYPE, outputType.getFieldType(outputType.indexOf("name3")));
    }

    /** Adding a source column named name_copy must leave the shared input row intact. */
    @Test
    void copyDoesNotUpdateSharedInputRowWhenDestinationExists() {
        SeaTunnelRowType sourceRowType =
                new SeaTunnelRowType(
                        new String[] {"name", "city"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "database", "schema", "customers", sourceRowType);
        CopyFieldMultiCatalogTransform copy =
                new CopyFieldMultiCatalogTransform(
                        Collections.singletonList(table),
                        ReadonlyConfig.fromMap(
                                Collections.singletonMap(
                                        CopyTransformConfig.FIELDS.key(),
                                        Collections.singletonMap("name_copy", "name"))));

        copy.mapSchemaChangeEvent(
                AlterTableAddColumnEvent.addFirst(
                        table.getTableId(),
                        PhysicalColumn.of(
                                "name_copy", BasicType.STRING_TYPE, 32L, true, null, null)));
        SeaTunnelRow sourceRow = new SeaTunnelRow(new Object[] {"raw", "Alice", "Paris"});
        sourceRow.setTableId(table.getTableId().toTablePath().toString());

        SeaTunnelRow output = copy.map(sourceRow);

        Assertions.assertEquals(Arrays.asList("name_copy", "name", "city"), fieldNames(copy));
        Assertions.assertArrayEquals(new Object[] {"Alice", "Alice", "Paris"}, output.getFields());
        Assertions.assertNotSame(sourceRow, output);
        output.getOptions().put("branch", "copy");
        Assertions.assertFalse(sourceRow.getOptions().containsKey("branch"));
        Assertions.assertArrayEquals(new Object[] {"raw", "Alice", "Paris"}, sourceRow.getFields());
    }

    /** Tables without a matching {@code table_transform} entry must stay unchanged. */
    @Test
    void rulesOnlyConfigAppliesToListedTableAndLeavesUnlistedTableUnchanged() {
        CatalogTable listed = catalogTable("orders");
        CatalogTable unlisted = catalogTable("customers");
        String listedPath = listed.getTableId().toTablePath().toString();

        Map<String, Object> entry = new HashMap<>();
        entry.put(TransformCommonOptions.TABLE_PATH.key(), listedPath);
        entry.put(CopyTransformConfig.SRC_FIELD.key(), "name");
        entry.put(CopyTransformConfig.DEST_FIELD.key(), "name2");
        Map<String, Object> config = new HashMap<>();
        config.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(entry));

        CopyFieldMultiCatalogTransform transform =
                new CopyFieldMultiCatalogTransform(
                        Arrays.asList(listed, unlisted), ReadonlyConfig.fromMap(config));

        List<CatalogTable> produced = transform.getProducedCatalogTables();
        Assertions.assertEquals(Arrays.asList("id", "name", "name2"), fieldNames(produced.get(0)));
        Assertions.assertEquals(Arrays.asList("id", "name"), fieldNames(produced.get(1)));

        SeaTunnelRow listedRow = new SeaTunnelRow(new Object[] {1, "listed"});
        listedRow.setTableId(listedPath);
        SeaTunnelRow listedOutput = transform.map(listedRow);
        Assertions.assertEquals(3, listedOutput.getArity());
        Assertions.assertEquals("listed", listedOutput.getField(2));

        SeaTunnelRow unlistedRow = new SeaTunnelRow(new Object[] {2, "unlisted"});
        unlistedRow.setTableId(unlisted.getTableId().toTablePath().toString());
        SeaTunnelRow unlistedOutput = transform.map(unlistedRow);
        Assertions.assertEquals(2, unlistedOutput.getArity());
        Assertions.assertEquals("unlisted", unlistedOutput.getField(1));
    }

    private static ReadonlyConfig allMatchConfig(String tablePath) {
        Map<String, Object> firstRule = copyRule(tablePath, "name", "name2");
        Map<String, Object> secondRule = copyRule(tablePath, "name2", "name3");
        Map<String, Object> config = new HashMap<>();
        config.put(
                TransformCommonOptions.RULE_MATCH_MODE.key(),
                TransformCommonOptions.RuleMatchMode.ALL_MATCH);
        config.put(TransformCommonOptions.MULTI_TABLES.key(), Arrays.asList(firstRule, secondRule));
        return ReadonlyConfig.fromMap(config);
    }

    private static Map<String, Object> copyRule(
            String tablePath, String srcField, String destField) {
        Map<String, Object> rule = new HashMap<>();
        rule.put(TransformCommonOptions.TABLE_PATH.key(), tablePath);
        rule.put(CopyTransformConfig.SRC_FIELD.key(), srcField);
        rule.put(CopyTransformConfig.DEST_FIELD.key(), destField);
        return rule;
    }

    private static CatalogTable catalogTable() {
        return catalogTable("orders");
    }

    private static CatalogTable catalogTable(String tableName) {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        return CatalogTableUtil.getCatalogTable(
                "catalog", "database", "schema", tableName, rowType);
    }

    private static List<String> fieldNames(CopyFieldMultiCatalogTransform transform) {
        return fieldNames(transform.getProducedCatalogTable());
    }

    private static List<String> fieldNames(CatalogTable catalogTable) {
        return catalogTable.getTableSchema().getColumns().stream()
                .map(Column::getName)
                .collect(Collectors.toList());
    }
}
