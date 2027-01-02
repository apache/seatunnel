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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.transform.exception.TransformException;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DataValidatorTransformTest {

    private static DataValidatorTransform validatorForIdColumn(List<Map<String, String>> rules) {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"id"}, new SeaTunnelDataType[] {BasicType.INT_TYPE});
        CatalogTable table =
                CatalogTableUtil.getCatalogTable("catalog", "db", null, "source", rowType);
        ReadonlyConfig config = ReadonlyConfig.fromMap(ImmutableMap.of("field_rules", rules));
        return new DataValidatorTransform(config, table);
    }

    @Test
    void shouldPassThroughRowsWhenAllConfiguredFieldsAreMissing() {
        DataValidatorTransform transform =
                validatorForIdColumn(
                        List.of(ImmutableMap.of("field_name", "missing", "rule_type", "NOT_NULL")));
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {1});

        assertSame(row, transform.map(row));
    }

    @Test
    void shouldStillValidatePresentFieldsWhenAnotherFieldIsMissing() {
        DataValidatorTransform transform =
                validatorForIdColumn(
                        List.of(
                                ImmutableMap.of("field_name", "missing", "rule_type", "NOT_NULL"),
                                ImmutableMap.of("field_name", "id", "rule_type", "NOT_NULL")));
        SeaTunnelRow valid = new SeaTunnelRow(new Object[] {1});
        SeaTunnelRow invalid = new SeaTunnelRow(new Object[] {null});

        assertSame(valid, transform.map(valid));
        assertThrows(TransformException.class, () -> transform.map(invalid));
    }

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
