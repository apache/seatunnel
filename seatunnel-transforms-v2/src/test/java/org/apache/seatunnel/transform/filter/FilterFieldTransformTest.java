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

package org.apache.seatunnel.transform.filter;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.transform.common.TransformCommonOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

class FilterFieldTransformTest {

    static List<String> filterKeys = Arrays.asList("key3", "key2");
    static CatalogTable catalogTable;
    static Object[] values;

    @BeforeAll
    static void setUp() {
        catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("catalog", TablePath.DEFAULT),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "key1",
                                                BasicType.STRING_TYPE,
                                                1L,
                                                Boolean.FALSE,
                                                null,
                                                null))
                                .column(
                                        PhysicalColumn.of(
                                                "key2",
                                                BasicType.STRING_TYPE,
                                                1L,
                                                Boolean.FALSE,
                                                null,
                                                null))
                                .column(
                                        PhysicalColumn.of(
                                                "key3",
                                                BasicType.STRING_TYPE,
                                                1L,
                                                Boolean.FALSE,
                                                null,
                                                null))
                                .column(
                                        PhysicalColumn.of(
                                                "key4",
                                                BasicType.STRING_TYPE,
                                                1L,
                                                Boolean.FALSE,
                                                null,
                                                null))
                                .column(
                                        PhysicalColumn.of(
                                                "key5",
                                                BasicType.STRING_TYPE,
                                                1L,
                                                Boolean.FALSE,
                                                null,
                                                null))
                                .build(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        "comment");
        values = new Object[] {"value1", "value2", "value3", "value4", "value5"};
        SeaTunnelRow inputRow = new SeaTunnelRow(values);
    }

    @Test
    void testConfig() {
        OptionRule rule = new FilterFieldTransformFactory().optionRule();

        // test both not set — validated via Factory optionRule
        OptionValidationException noneSetEx =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(ReadonlyConfig.fromMap(new HashMap<>()))
                                        .validate(rule));
        Assertions.assertTrue(
                noneSetEx.getMessage().contains("'include_fields'"),
                "Should mention include_fields: " + noneSetEx.getMessage());
        Assertions.assertTrue(
                noneSetEx.getMessage().contains("'exclude_fields'"),
                "Should mention exclude_fields: " + noneSetEx.getMessage());
        Assertions.assertTrue(
                noneSetEx.getMessage().contains("exclusive"),
                "Should mention exclusive: " + noneSetEx.getMessage());

        // test both include and exclude set
        OptionValidationException bothSetEx =
                Assertions.assertThrows(
                        OptionValidationException.class,
                        () ->
                                ConfigValidator.of(
                                                ReadonlyConfig.fromMap(
                                                        new HashMap<String, Object>() {
                                                            {
                                                                put(
                                                                        FilterFieldTransformConfig
                                                                                .INCLUDE_FIELDS
                                                                                .key(),
                                                                        filterKeys);
                                                                put(
                                                                        FilterFieldTransformConfig
                                                                                .EXCLUDE_FIELDS
                                                                                .key(),
                                                                        filterKeys);
                                                            }
                                                        }))
                                        .validate(rule));
        Assertions.assertTrue(
                bothSetEx.getMessage().contains("mutually exclusive"),
                "Should mention mutually exclusive: " + bothSetEx.getMessage());

        // no exception should be thrown now
        new FilterFieldTransform(
                ReadonlyConfig.fromMap(
                        new HashMap<String, Object>() {
                            {
                                put(FilterFieldTransformConfig.INCLUDE_FIELDS.key(), filterKeys);
                            }
                        }),
                catalogTable);

        new FilterFieldTransform(
                ReadonlyConfig.fromMap(
                        new HashMap<String, Object>() {
                            {
                                put(FilterFieldTransformConfig.EXCLUDE_FIELDS.key(), filterKeys);
                            }
                        }),
                catalogTable);
    }

    @Test
    void testInclude() {
        // default include
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(FilterFieldTransformConfig.INCLUDE_FIELDS.key(), filterKeys);

        FilterFieldTransform filterFieldTransform =
                new FilterFieldTransform(ReadonlyConfig.fromMap(configMap), catalogTable);

        // test output schema
        TableSchema resultSchema = filterFieldTransform.transformTableSchema();
        Assertions.assertNotNull(resultSchema);
        Assertions.assertEquals(filterKeys.size(), resultSchema.getColumns().size());
        for (int i = 0; i < resultSchema.getColumns().size(); i++) {
            Assertions.assertEquals(filterKeys.get(i), resultSchema.getColumns().get(i).getName());
        }

        // test output row
        SeaTunnelRow input = new SeaTunnelRow(values);
        SeaTunnelRow output = filterFieldTransform.transformRow(input);
        Assertions.assertNotNull(output);
        Assertions.assertEquals(filterKeys.size(), output.getFields().length);
        for (int i = 0; i < resultSchema.getFieldNames().length; i++) {
            Integer originalIndex =
                    catalogTable
                            .getTableSchema()
                            .toPhysicalRowDataType()
                            .indexOf(resultSchema.getFieldNames()[i]);
            // test the row's field value
            Assertions.assertEquals(input.getFields()[originalIndex], output.getFields()[i]);
        }
    }

    @Test
    void testExclude() {
        // exclude
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(FilterFieldTransformConfig.EXCLUDE_FIELDS.key(), filterKeys);
        FilterFieldTransform filterFieldTransform =
                new FilterFieldTransform(ReadonlyConfig.fromMap(configMap), catalogTable);

        // test output schema
        TableSchema resultSchema = filterFieldTransform.transformTableSchema();
        Assertions.assertNotNull(resultSchema);
        Assertions.assertEquals(
                catalogTable.getTableSchema().getColumns().size() - filterKeys.size(),
                resultSchema.getColumns().size());
        for (int i = 0; i < catalogTable.getTableSchema().getFieldNames().length; i++) {
            if (!filterKeys.contains(catalogTable.getTableSchema().getFieldNames()[i])) {
                int finalI = i;
                Assertions.assertTrue(
                        resultSchema.getColumns().stream()
                                .anyMatch(
                                        column ->
                                                column.getName()
                                                        .equals(
                                                                catalogTable.getTableSchema()
                                                                        .getFieldNames()[finalI])));
            }
        }

        // test output row
        SeaTunnelRow input = new SeaTunnelRow(values);
        SeaTunnelRow output = filterFieldTransform.transformRow(input);
        Assertions.assertNotNull(output);
        Assertions.assertEquals(
                catalogTable.getTableSchema().getColumns().size() - filterKeys.size(),
                output.getFields().length);
        for (int i = 0; i < output.getFields().length; i++) {
            if (!filterKeys.contains(catalogTable.getTableSchema().getFieldNames()[i])) {
                Integer originalIndex =
                        catalogTable
                                .getTableSchema()
                                .toPhysicalRowDataType()
                                .indexOf(catalogTable.getTableSchema().getFieldNames()[i]);
                // test the row's field value
                Assertions.assertEquals(input.getFields()[originalIndex], output.getFields()[i]);
            }
        }
    }

    @Test
    void testExcludeWithDuplicateFields() {
        Map<String, Object> singleConfig = new HashMap<>();
        singleConfig.put(
                FilterFieldTransformConfig.EXCLUDE_FIELDS.key(), Collections.singletonList("key3"));
        FilterFieldTransform singleTransform =
                new FilterFieldTransform(ReadonlyConfig.fromMap(singleConfig), catalogTable);

        Map<String, Object> duplicateConfig = new HashMap<>();
        duplicateConfig.put(
                FilterFieldTransformConfig.EXCLUDE_FIELDS.key(), Arrays.asList("key3", "key3"));
        FilterFieldTransform duplicateTransform =
                new FilterFieldTransform(ReadonlyConfig.fromMap(duplicateConfig), catalogTable);

        TableSchema singleSchema = singleTransform.transformTableSchema();
        TableSchema duplicateSchema = duplicateTransform.transformTableSchema();
        Assertions.assertEquals(
                Arrays.asList("key1", "key2", "key4", "key5"),
                Arrays.asList(singleSchema.getFieldNames()));
        Assertions.assertEquals(
                Arrays.asList(singleSchema.getFieldNames()),
                Arrays.asList(duplicateSchema.getFieldNames()));

        SeaTunnelRow input = new SeaTunnelRow(values);
        SeaTunnelRow singleOutput = singleTransform.transformRow(input);
        SeaTunnelRow duplicateOutput = duplicateTransform.transformRow(input);
        Assertions.assertArrayEquals(
                new Object[] {"value1", "value2", "value4", "value5"}, singleOutput.getFields());
        Assertions.assertArrayEquals(singleOutput.getFields(), duplicateOutput.getFields());

        // Regression test where excludeFields.size() == inputColumns.size()
        SeaTunnelRowType twoColType =
                new SeaTunnelRowType(
                        new String[] {"id", "age"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.INT_TYPE});
        CatalogTable twoColTable =
                CatalogTableUtil.getCatalogTable("catalog", "test", null, "users", twoColType);
        Map<String, Object> twoColConfig = new HashMap<>();
        twoColConfig.put(
                FilterFieldTransformConfig.EXCLUDE_FIELDS.key(), Arrays.asList("age", "age"));
        FilterFieldTransform twoColTransform =
                new FilterFieldTransform(ReadonlyConfig.fromMap(twoColConfig), twoColTable);

        TableSchema twoColSchema = twoColTransform.transformTableSchema();
        Assertions.assertEquals(
                Collections.singletonList("id"), Arrays.asList(twoColSchema.getFieldNames()));
        SeaTunnelRow twoColOutput =
                twoColTransform.transformRow(new SeaTunnelRow(new Object[] {1, 20}));
        Assertions.assertArrayEquals(new Object[] {1}, twoColOutput.getFields());
    }

    /** Tables without a matching {@code table_transform} entry must stay unchanged. */
    @Test
    void testMultiTableRulesOnlyLeavesUnlistedTablesUnchanged() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable listed =
                CatalogTableUtil.getCatalogTable("catalog", "test", null, "xyz", rowType);
        CatalogTable unlisted =
                CatalogTableUtil.getCatalogTable("catalog", "test", null, "www", rowType);

        Map<String, Object> entry = new HashMap<>();
        entry.put(TransformCommonOptions.TABLE_PATH.key(), "test.xyz");
        entry.put(FilterFieldTransformConfig.INCLUDE_FIELDS.key(), Collections.singletonList("id"));
        Map<String, Object> config = new HashMap<>();
        config.put(TransformCommonOptions.MULTI_TABLES.key(), Collections.singletonList(entry));

        FilterFieldMultiCatalogTransform transform =
                new FilterFieldMultiCatalogTransform(
                        Arrays.asList(listed, unlisted), ReadonlyConfig.fromMap(config));

        List<CatalogTable> produced = transform.getProducedCatalogTables();
        Assertions.assertEquals(Collections.singletonList("id"), columnNames(produced.get(0)));
        Assertions.assertEquals(Arrays.asList("id", "name"), columnNames(produced.get(1)));

        SeaTunnelRow listedRow = new SeaTunnelRow(new Object[] {1, "listed"});
        listedRow.setTableId("test.xyz");
        SeaTunnelRow listedOutput = transform.map(listedRow);
        Assertions.assertEquals(1, listedOutput.getArity());
        Assertions.assertEquals(1, listedOutput.getField(0));

        SeaTunnelRow unlistedRow = new SeaTunnelRow(new Object[] {2, "unlisted"});
        unlistedRow.setTableId("test.www");
        SeaTunnelRow unlistedOutput = transform.map(unlistedRow);
        Assertions.assertEquals(2, unlistedOutput.getArity());
        Assertions.assertEquals(2, unlistedOutput.getField(0));
        Assertions.assertEquals("unlisted", unlistedOutput.getField(1));
    }

    private static List<String> columnNames(CatalogTable catalogTable) {
        return catalogTable.getTableSchema().getColumns().stream()
                .map(Column::getName)
                .collect(Collectors.toList());
    }
}
