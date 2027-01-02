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

package org.apache.seatunnel.transform.validator;

import org.apache.seatunnel.shade.com.google.common.collect.ImmutableMap;
import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.transform.exception.TransformException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DataValidatorTransformTest {

    private static ReadonlyConfig routeToTableConfig(String errorTableName) {
        return ReadonlyConfig.fromMap(
                ImmutableMap.of(
                        "row_error_handle_way",
                        "ROUTE_TO_TABLE",
                        "row_error_handle_way.error_table",
                        errorTableName,
                        "field_rules",
                        Arrays.asList(
                                ImmutableMap.of("field_name", "name", "rule_type", "NOT_NULL"))));
    }

    @Test
    void routeToTableShouldUseSameDatabaseInErrorRowTableId() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);

        DataValidatorTransform transform =
                new DataValidatorTransform(routeToTableConfig("ffp"), inputCatalogTable);

        SeaTunnelRow invalidRow = new SeaTunnelRow(new Object[] {1, null});
        SeaTunnelRow routedRow = transform.map(invalidRow);

        assertEquals("db1.ffp", routedRow.getTableId());

        List<CatalogTable> producedTables = transform.getProducedCatalogTables();
        assertEquals(2, producedTables.size());
        assertEquals("db1.source", producedTables.get(0).getTablePath().toString());
        assertEquals("db1.ffp", producedTables.get(1).getTablePath().toString());
    }

    @Test
    void routeToTableShouldPreserveSchemaInErrorRowTableId() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable(
                        "catalog", "db1", "schema1", "source", inputRowType);

        DataValidatorTransform transform =
                new DataValidatorTransform(routeToTableConfig("ffp"), inputCatalogTable);

        SeaTunnelRow invalidRow = new SeaTunnelRow(new Object[] {1, null});
        SeaTunnelRow routedRow = transform.map(invalidRow);

        assertEquals("db1.schema1.ffp", routedRow.getTableId());

        List<CatalogTable> producedTables = transform.getProducedCatalogTables();
        assertEquals(2, producedTables.size());
        assertEquals("db1.schema1.source", producedTables.get(0).getTablePath().toString());
        assertEquals("db1.schema1.ffp", producedTables.get(1).getTablePath().toString());
    }

    @Test
    void routeToTableShouldWorkWithoutDatabaseAndSchemaPrefix() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", null, null, "source", inputRowType);

        DataValidatorTransform transform =
                new DataValidatorTransform(routeToTableConfig("ffp"), inputCatalogTable);

        SeaTunnelRow invalidRow = new SeaTunnelRow(new Object[] {1, null});
        SeaTunnelRow routedRow = transform.map(invalidRow);

        assertEquals("ffp", routedRow.getTableId());

        List<CatalogTable> producedTables = transform.getProducedCatalogTables();
        assertEquals(2, producedTables.size());
        assertEquals("source", producedTables.get(0).getTablePath().toString());
        assertEquals("ffp", producedTables.get(1).getTablePath().toString());
    }

    @Test
    void routeToTableShouldRespectQualifiedErrorTablePath() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"id", "name"},
                        new SeaTunnelDataType[] {BasicType.INT_TYPE, BasicType.STRING_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);

        DataValidatorTransform transform =
                new DataValidatorTransform(routeToTableConfig("db2.ffp"), inputCatalogTable);

        SeaTunnelRow invalidRow = new SeaTunnelRow(new Object[] {1, null});
        SeaTunnelRow routedRow = transform.map(invalidRow);

        assertEquals("db2.ffp", routedRow.getTableId());

        List<CatalogTable> producedTables = transform.getProducedCatalogTables();
        assertEquals(2, producedTables.size());
        assertEquals("db1.source", producedTables.get(0).getTablePath().toString());
        assertEquals("db2.ffp", producedTables.get(1).getTablePath().toString());
    }

    private static DataValidatorTransform rangeTransform(String bounds) {
        String job =
                "transform { DataValidator { row_error_handle_way = FAIL, "
                        + "field_rules = [{ field_name = id, rule_type = RANGE, "
                        + bounds
                        + " }] } }";
        return rangeTransform(ConfigFactory.parseString(job));
    }

    private static DataValidatorTransform rangeTransform(Config job) {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable("catalog", "db", null, "source", rowType);
        return new DataValidatorTransform(
                ReadonlyConfig.fromConfig(job.getConfigList("transform").get(0)), table);
    }

    private static void assertRejected(DataValidatorTransform transform, String reason) {
        TransformException failure =
                assertThrows(
                        TransformException.class,
                        () -> transform.map(new SeaTunnelRow(new Object[] {1})));
        assertEquals(CommonErrorCode.VALIDATION_FAILED, failure.getSeaTunnelErrorCode());
        assertTrue(failure.getMessage().contains(reason), failure::getMessage);
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"0.99999999999999999\"", "0.99999999999999999"})
    void rangeShouldPreserveDecimalMaximum(String literal) {
        DataValidatorTransform transform = rangeTransform("max_value = " + literal);
        assertDecimalMaximum(transform);
    }

    @Test
    void rangeShouldPreserveJsonMaximum() {
        Config job =
                ConfigFactory.parseString(
                        "{\"transform\":[{\"row_error_handle_way\":\"FAIL\",\"field_rules\":["
                                + "{\"field_name\":\"id\",\"rule_type\":\"RANGE\",\"max_value\":0.99999999999999999}],"
                                + "\"plugin_name\":\"DataValidator\"}]}",
                        ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON));
        assertDecimalMaximum(rangeTransform(job));
    }

    @Test
    void rangeShouldPreserveMaximumWhenRuleTypeIsAReference() {
        Config job =
                ConfigFactory.parseString(
                                "kind = RANGE\ntransform { DataValidator { row_error_handle_way = FAIL, "
                                        + "field_rules = [{ field_name = id, rule_type = ${kind}, "
                                        + "max_value = 0.99999999999999999 }] } }")
                        .resolve();
        assertDecimalMaximum(rangeTransform(job));
    }

    private static void assertDecimalMaximum(DataValidatorTransform transform) {
        SeaTunnelRow zero = new SeaTunnelRow(new Object[] {0});
        assertEquals(zero, transform.map(zero));
        assertRejected(transform, "Value 1 exceeds maximum 0.99999999999999999");
    }

    @ParameterizedTest
    @ValueSource(strings = {"\"1.00000000000000001\"", "1.00000000000000001"})
    void rangeShouldPreserveDecimalMinimum(String literal) {
        assertRejected(
                rangeTransform("min_value = " + literal),
                "Value 1 is below minimum 1.00000000000000001");
    }

    @Test
    void rangeShouldRespectInclusiveAndExclusiveBounds() {
        SeaTunnelRow one = new SeaTunnelRow(new Object[] {1});
        assertEquals(
                one, rangeTransform("min_value = 1, max_value = 1, max_inclusive = true").map(one));
        assertRejected(
                rangeTransform("max_value = 1, max_inclusive = false"),
                "Value 1 exceeds maximum 1");
        assertRejected(
                rangeTransform("min_value = 1, min_inclusive = false"),
                "Value 1 is below minimum 1");
    }

    @Test
    void rangeShouldStillCompareNonnumericBoundsAsStrings() {
        assertRejected(rangeTransform("max_value = \"0a\""), "Value 1 exceeds maximum 0a");
    }

    @Test
    void rangeRuleShouldValidateDecimalFieldAgainstIntegerBounds() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"amount"}, new SeaTunnelDataType[] {new DecimalType(10, 2)});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        ImmutableMap.of(
                                "field_rules",
                                Arrays.asList(
                                        ImmutableMap.of(
                                                "field_name",
                                                "amount",
                                                "rules",
                                                Arrays.asList(
                                                        ImmutableMap.of(
                                                                "rule_type",
                                                                "RANGE",
                                                                "min_value",
                                                                0,
                                                                "max_value",
                                                                1000))))));
        DataValidatorTransform transform = new DataValidatorTransform(config, inputCatalogTable);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {new BigDecimal("99.99")});

        assertEquals(row, transform.map(row));
    }

    @Test
    void rangeRuleShouldValidateBigintFieldAgainstIntegerBounds() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"quantity"}, new SeaTunnelDataType[] {BasicType.LONG_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        ImmutableMap.of(
                                "field_rules",
                                Arrays.asList(
                                        ImmutableMap.of(
                                                "field_name",
                                                "quantity",
                                                "rules",
                                                Arrays.asList(
                                                        ImmutableMap.of(
                                                                "rule_type",
                                                                "RANGE",
                                                                "min_value",
                                                                0,
                                                                "max_value",
                                                                1000))))));
        DataValidatorTransform transform = new DataValidatorTransform(config, inputCatalogTable);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {500L});

        assertEquals(row, transform.map(row));
    }

    @Test
    void rangeRuleShouldValidateDoubleFieldAgainstIntegerBounds() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"score"}, new SeaTunnelDataType[] {BasicType.DOUBLE_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        ImmutableMap.of(
                                "field_rules",
                                Arrays.asList(
                                        ImmutableMap.of(
                                                "field_name",
                                                "score",
                                                "rules",
                                                Arrays.asList(
                                                        ImmutableMap.of(
                                                                "rule_type",
                                                                "RANGE",
                                                                "min_value",
                                                                0,
                                                                "max_value",
                                                                100))))));
        DataValidatorTransform transform = new DataValidatorTransform(config, inputCatalogTable);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {85.5d});

        assertEquals(row, transform.map(row));
    }

    @Test
    void rangeRuleShouldRouteNonFiniteDoubleToErrorTableWithIntegerBounds() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"score"}, new SeaTunnelDataType[] {BasicType.DOUBLE_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        ImmutableMap.of(
                                "row_error_handle_way",
                                "ROUTE_TO_TABLE",
                                "row_error_handle_way.error_table",
                                "ffp",
                                "field_rules",
                                Arrays.asList(
                                        ImmutableMap.of(
                                                "field_name",
                                                "score",
                                                "rules",
                                                Arrays.asList(
                                                        ImmutableMap.of(
                                                                "rule_type",
                                                                "RANGE",
                                                                "min_value",
                                                                0,
                                                                "max_value",
                                                                100))))));
        DataValidatorTransform transform = new DataValidatorTransform(config, inputCatalogTable);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {Double.NaN});

        SeaTunnelRow routedRow = transform.map(row);
        assertEquals("db1.ffp", routedRow.getTableId());
    }

    @Test
    void rangeRuleShouldValidateNumericStringFieldAgainstIntegerBounds() {
        SeaTunnelRowType inputRowType =
                new SeaTunnelRowType(
                        new String[] {"quantity"}, new SeaTunnelDataType[] {BasicType.STRING_TYPE});
        CatalogTable inputCatalogTable =
                CatalogTableUtil.getCatalogTable("catalog", "db1", null, "source", inputRowType);
        ReadonlyConfig config =
                ReadonlyConfig.fromMap(
                        ImmutableMap.of(
                                "field_rules",
                                Arrays.asList(
                                        ImmutableMap.of(
                                                "field_name",
                                                "quantity",
                                                "rules",
                                                Arrays.asList(
                                                        ImmutableMap.of(
                                                                "rule_type",
                                                                "RANGE",
                                                                "min_value",
                                                                0,
                                                                "max_value",
                                                                1000))))));
        DataValidatorTransform transform = new DataValidatorTransform(config, inputCatalogTable);
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"500"});

        assertEquals(row, transform.map(row));
    }
}
