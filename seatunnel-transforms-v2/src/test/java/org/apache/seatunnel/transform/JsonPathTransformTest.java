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
package org.apache.seatunnel.transform;

import org.apache.seatunnel.shade.com.google.common.collect.ImmutableMap;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.transform.common.ErrorHandleWay;
import org.apache.seatunnel.transform.common.TransformCommonOptions;
import org.apache.seatunnel.transform.exception.ErrorDataTransformException;
import org.apache.seatunnel.transform.exception.TransformException;
import org.apache.seatunnel.transform.jsonpath.JsonPathTransform;
import org.apache.seatunnel.transform.jsonpath.JsonPathTransformConfig;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.jayway.jsonpath.JsonPathException;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public class JsonPathTransformTest {

    @Test
    public void testJsonPath() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(), "f1")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f1\": 1}"}));
        Assertions.assertEquals(
                "1", outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("f1")));
    }

    @Test
    public void testErrorHandleWay() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(), "f1")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        CatalogTable outputTable = transform.getProducedCatalogTable();
        final JsonPathTransform finalTransform = transform;
        Assertions.assertThrows(
                ErrorDataTransformException.class,
                () -> finalTransform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"})));

        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.FAIL.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        JsonPathTransform finalTransform1 = transform;
        Assertions.assertThrows(
                ErrorDataTransformException.class,
                () -> finalTransform1.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"})));

        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.SKIP.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
        Assertions.assertNotNull(outputRow);
        Assertions.assertNull(outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("f1")));

        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.SKIP_ROW.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
        Assertions.assertNull(outputRow);

        configMap.put(
                TransformCommonOptions.ROW_ERROR_HANDLE_WAY_OPTION.key(),
                ErrorHandleWay.SKIP.name());
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(), "f1")));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
        Assertions.assertNull(outputRow);

        configMap.put(
                TransformCommonOptions.ROW_ERROR_HANDLE_WAY_OPTION.key(),
                ErrorHandleWay.SKIP.name());
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.FAIL.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        try {
            outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
            Assertions.fail("should throw exception");
        } catch (Exception e) {
            // ignore
        }

        configMap.put(
                TransformCommonOptions.ROW_ERROR_HANDLE_WAY_OPTION.key(),
                ErrorHandleWay.FAIL.name());
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.SKIP.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
        Assertions.assertNotNull(outputRow);
        Assertions.assertNull(outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("f1")));

        configMap.put(
                TransformCommonOptions.ROW_ERROR_HANDLE_WAY_OPTION.key(),
                ErrorHandleWay.FAIL.name());
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(),
                                "data",
                                JsonPathTransformConfig.PATH.key(),
                                "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                "f1",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                ErrorHandleWay.SKIP_ROW.name())));
        config = ReadonlyConfig.fromMap(configMap);
        transform = new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        outputTable = transform.getProducedCatalogTable();
        outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f2\": 1}"}));
        Assertions.assertNull(outputRow);
    }

    @Test
    public void testOutputColumn() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.f1",
                                JsonPathTransformConfig.DEST_FIELD.key(), "f1")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);

        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("default", "default", "default", "default"),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "data",
                                                BasicType.STRING_TYPE,
                                                1024,
                                                true,
                                                null,
                                                null))
                                .build(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        null);
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);
        CatalogTable outputCatalogTable = transform.getProducedCatalogTable();
        Column f1 = outputCatalogTable.getTableSchema().getColumn("f1");
        Assertions.assertEquals(BasicType.STRING_TYPE, f1.getDataType());
        Assertions.assertEquals(1024, f1.getColumnLength());

        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {"{\"f1\": 1}"}));
        Assertions.assertNotNull(outputRow);
    }

    @Test
    public void testBatchFieldsValidation() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), Arrays.asList("$.id", "$.name"),
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                        Arrays.asList("id", "name", "age"),
                                JsonPathTransformConfig.DEST_TYPE.key(),
                                        Arrays.asList("bigint", "string"))));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        Assertions.assertThrows(
                TransformException.class,
                () -> {
                    JsonPathTransformConfig.of(config, table);
                });
    }

    @Test
    public void testBatchFields() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), Arrays.asList("$.id", "$.name"),
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                        Arrays.asList("id", "name"),
                                JsonPathTransformConfig.DEST_TYPE.key(),
                                        Arrays.asList("bigint", "string")),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.status",
                                JsonPathTransformConfig.DEST_FIELD.key(), "status",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        SeaTunnelRow outputRow =
                transform.map(
                        new SeaTunnelRow(
                                new Object[] {
                                    "{\"id\": 1001, \"name\": \"John\", \"status\": 1}"
                                }));

        Assertions.assertEquals(
                1001L, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("id")));
        Assertions.assertEquals(
                "John", outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("name")));
        Assertions.assertEquals(
                1, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("status")));
    }

    @Test
    public void testBatchFieldsWithNestedJson() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(),
                                        Arrays.asList(
                                                "$.user.profile.name",
                                                "$.user.profile.age",
                                                "$.user.settings.theme"),
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                        Arrays.asList("user_name", "user_age", "user_theme"),
                                JsonPathTransformConfig.DEST_TYPE.key(),
                                        Arrays.asList("string", "int", "string"))));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData =
                "{\"user\":{\"profile\":{\"name\":\"Alice\",\"age\":25},\"settings\":{\"theme\":\"dark\"}}}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));
        Assertions.assertEquals(
                "Alice",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_name")));
        Assertions.assertEquals(
                25, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_age")));
        Assertions.assertEquals(
                "dark",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_theme")));
    }

    @Test
    public void testBatchFieldsWithArrays() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(),
                                        Arrays.asList(
                                                "$.orders[0].id",
                                                "$.orders[0].amount",
                                                "$.orders[1].id"),
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                        Arrays.asList(
                                                "first_order_id",
                                                "first_amount",
                                                "second_order_id"),
                                JsonPathTransformConfig.DEST_TYPE.key(),
                                        Arrays.asList("int", "double", "int"))));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData =
                "{\"orders\":[{\"id\":101,\"amount\":50.5},{\"id\":102,\"amount\":75.8}]}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));
        Assertions.assertEquals(
                101,
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("first_order_id")));
        Assertions.assertEquals(
                50.5,
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("first_amount")));
        Assertions.assertEquals(
                102,
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("second_order_id")));
    }

    @Test
    public void testAllFieldsInSingleBatchConfig() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(),
                                        Arrays.asList(
                                                "$.id",
                                                "$.name",
                                                "$.status",
                                                "$.user.profile.age",
                                                "$.user.profile.email",
                                                "$.user.settings.theme",
                                                "$.orders[0].id",
                                                "$.orders[0].amount",
                                                "$.orders[1].id",
                                                "$.metadata.created_at",
                                                "$.total"),
                                JsonPathTransformConfig.DEST_FIELD.key(),
                                        Arrays.asList(
                                                "id",
                                                "name",
                                                "status",
                                                "user_age",
                                                "user_email",
                                                "user_theme",
                                                "order1_id",
                                                "order1_amount",
                                                "order2_id",
                                                "created_at",
                                                "total"),
                                JsonPathTransformConfig.DEST_TYPE.key(),
                                        Arrays.asList(
                                                "bigint", "string", "int", "int", "string",
                                                "string", "int", "double", "int", "string",
                                                "double"))));

        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        String allTypesJsonData =
                "{"
                        + "\"id\": 1001,"
                        + "\"name\": \"CompleteTest\","
                        + "\"status\": 1,"
                        + "\"total\": 599.99,"
                        + "\"user\": {"
                        + "  \"profile\": {"
                        + "    \"age\": 30,"
                        + "    \"email\": \"test@example.com\""
                        + "  },"
                        + "  \"settings\": {"
                        + "    \"theme\": \"light\""
                        + "  }"
                        + "},"
                        + "\"orders\": ["
                        + "  {\"id\": 201, \"amount\": 299.99},"
                        + "  {\"id\": 202, \"amount\": 300.00}"
                        + "],"
                        + "\"metadata\": {"
                        + "  \"created_at\": \"2023-10-30T12:00:00Z\""
                        + "}"
                        + "}";

        CatalogTable outputTable = transform.getProducedCatalogTable();
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {allTypesJsonData}));

        String[] fieldNames = outputTable.getSeaTunnelRowType().getFieldNames();
        Assertions.assertEquals(12, fieldNames.length);
        Assertions.assertEquals(
                1001L, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("id")));
        Assertions.assertEquals(
                "CompleteTest",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("name")));
        Assertions.assertEquals(
                1, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("status")));
        Assertions.assertEquals(
                599.99, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("total")));

        Assertions.assertEquals(
                30, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_age")));
        Assertions.assertEquals(
                "test@example.com",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_email")));
        Assertions.assertEquals(
                "light",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_theme")));

        Assertions.assertEquals(
                201, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("order1_id")));
        Assertions.assertEquals(
                299.99,
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("order1_amount")));
        Assertions.assertEquals(
                202, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("order2_id")));
        Assertions.assertEquals(
                "2023-10-30T12:00:00Z",
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("created_at")));
    }

    @Test
    public void testMultipleDateColumnsWithDifferentFormats() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.hired",
                                JsonPathTransformConfig.DEST_FIELD.key(), "hire_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.created",
                                JsonPathTransformConfig.DEST_FIELD.key(), "created_at",
                                JsonPathTransformConfig.DEST_TYPE.key(), "timestamp"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.updated",
                                JsonPathTransformConfig.DEST_FIELD.key(), "updated_at",
                                JsonPathTransformConfig.DEST_TYPE.key(), "timestamp")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData =
                "{\"birth\": \"1990/05/20\","
                        + " \"hired\": \"2024-01-15\","
                        + " \"created\": \"2024/01/15 10:30:00\","
                        + " \"updated\": \"2024-03-20 14:00:00\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertEquals(
                LocalDate.of(1990, 5, 20),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
        Assertions.assertEquals(
                LocalDate.of(2024, 1, 15),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("hire_date")));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 15, 10, 30, 0),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("created_at")));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 3, 20, 14, 0, 0),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("updated_at")));
    }

    @Test
    public void testMultipleDateColumnsWithNullValues() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.hired",
                                JsonPathTransformConfig.DEST_FIELD.key(), "hire_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.created",
                                JsonPathTransformConfig.DEST_FIELD.key(), "created_at",
                                JsonPathTransformConfig.DEST_TYPE.key(), "timestamp")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData =
                "{\"birth\": \"1990/05/20\","
                        + " \"hired\": null,"
                        + " \"created\": \"2024/01/15 10:30:00\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertNotNull(outputRow);
        Assertions.assertEquals(
                LocalDate.of(1990, 5, 20),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
        Assertions.assertNull(
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("hire_date")));
        Assertions.assertEquals(
                LocalDateTime.of(2024, 1, 15, 10, 30, 0),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("created_at")));
    }

    @Test
    public void testSingleDateColumn() {
        // Verify that the behavior of a single date column remains consistent with the
        // modifications
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData = "{\"birth\": \"2024-01-15\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertEquals(
                LocalDate.of(2024, 1, 15),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
    }

    @Test
    public void testMultipleDateColumnsWithSameFormat() {
        // Verify that multiple date columns with the same format can share cache
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.hired",
                                JsonPathTransformConfig.DEST_FIELD.key(), "hire_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData = "{\"birth\": \"2024-01-15\", \"hired\": \"2024-02-20\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertEquals(
                LocalDate.of(2024, 1, 15),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
        Assertions.assertEquals(
                LocalDate.of(2024, 2, 20),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("hire_date")));
    }

    @Test
    public void testMixedTypeColumns() {
        // Verify mixed configuration of date columns with string and integer columns
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.name",
                                JsonPathTransformConfig.DEST_FIELD.key(), "user_name",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.age",
                                JsonPathTransformConfig.DEST_FIELD.key(), "user_age",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData = "{\"name\": \"John\", \"age\": 30, \"birth\": \"2024-01-15\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertEquals(
                "John", outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_name")));
        Assertions.assertEquals(
                30, outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("user_age")));
        Assertions.assertEquals(
                LocalDate.of(2024, 1, 15),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
    }

    @Test
    public void testInvalidDateFormat() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        String jsonData = "{\"birth\": \"invalid-date\"}";
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () -> transform.map(new SeaTunnelRow(new Object[] {jsonData})));
    }

    @Test
    public void testLeapYearDate() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.birth",
                                JsonPathTransformConfig.DEST_FIELD.key(), "birth_date",
                                JsonPathTransformConfig.DEST_TYPE.key(), "date")));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(JsonPathTransformConfig.of(config, table), table);

        CatalogTable outputTable = transform.getProducedCatalogTable();
        String jsonData = "{\"birth\": \"2024-02-29\"}";
        SeaTunnelRow outputRow = transform.map(new SeaTunnelRow(new Object[] {jsonData}));

        Assertions.assertEquals(
                LocalDate.of(2024, 2, 29),
                outputRow.getField(outputTable.getSeaTunnelRowType().indexOf("birth_date")));
    }

    @Test
    public void testReuseReadContextParsesSharedSrcFieldOncePerRow() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.a",
                                JsonPathTransformConfig.DEST_FIELD.key(), "a",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.b",
                                JsonPathTransformConfig.DEST_FIELD.key(), "b",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.c",
                                JsonPathTransformConfig.DEST_FIELD.key(), "c",
                                JsonPathTransformConfig.DEST_TYPE.key(), "boolean",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "FAIL")));
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(
                        JsonPathTransformConfig.of(ReadonlyConfig.fromMap(configMap), table),
                        table);
        CatalogTable outputTable = transform.getProducedCatalogTable();

        AtomicInteger row1Reads = new AtomicInteger();
        SeaTunnelRow out1 =
                transform.map(
                        new SeaTunnelRow(
                                new Object[] {
                                    countingJson("{\"a\":1,\"b\":\"hello\",\"c\":true}", row1Reads)
                                }));
        Assertions.assertEquals(1, row1Reads.get());
        Assertions.assertEquals(1, out1.getField(outputTable.getSeaTunnelRowType().indexOf("a")));
        Assertions.assertEquals(
                "hello", out1.getField(outputTable.getSeaTunnelRowType().indexOf("b")));
        Assertions.assertEquals(
                true, out1.getField(outputTable.getSeaTunnelRowType().indexOf("c")));

        AtomicInteger row2Reads = new AtomicInteger();
        SeaTunnelRow out2 =
                transform.map(
                        new SeaTunnelRow(
                                new Object[] {
                                    countingJson("{\"a\":2,\"b\":\"world\",\"c\":false}", row2Reads)
                                }));
        Assertions.assertEquals(1, row2Reads.get());
        Assertions.assertEquals(2, out2.getField(outputTable.getSeaTunnelRowType().indexOf("a")));
        Assertions.assertEquals(
                "world", out2.getField(outputTable.getSeaTunnelRowType().indexOf("b")));
        Assertions.assertEquals(
                false, out2.getField(outputTable.getSeaTunnelRowType().indexOf("c")));

        AtomicInteger brokenRowReads = new AtomicInteger();
        ErrorDataTransformException failure =
                Assertions.assertThrows(
                        ErrorDataTransformException.class,
                        () ->
                                transform.map(
                                        new SeaTunnelRow(
                                                new Object[] {
                                                    countingJson("{broken", brokenRowReads)
                                                })));
        Assertions.assertEquals(1, brokenRowReads.get());
        Assertions.assertTrue(failure.getMessage().contains("column_index=2"));
        Assertions.assertTrue(failure.getMessage().contains("dest_field=c"));
    }

    @Test
    public void testMultipleSharedSrcFieldsPreserveColumnOrderAndReusePerField() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data1",
                                JsonPathTransformConfig.PATH.key(), "$.x",
                                JsonPathTransformConfig.DEST_FIELD.key(), "x",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data2",
                                JsonPathTransformConfig.PATH.key(), "$.y",
                                JsonPathTransformConfig.DEST_FIELD.key(), "y",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "FAIL"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data1",
                                JsonPathTransformConfig.PATH.key(), "$.x2",
                                JsonPathTransformConfig.DEST_FIELD.key(), "x2",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "FAIL"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data2",
                                JsonPathTransformConfig.PATH.key(), "$.y2",
                                JsonPathTransformConfig.DEST_FIELD.key(), "y2",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP")));
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data1", "data2"},
                                new SeaTunnelDataType[] {
                                    BasicType.STRING_TYPE, BasicType.STRING_TYPE
                                }));
        JsonPathTransform transform =
                new JsonPathTransform(
                        JsonPathTransformConfig.of(ReadonlyConfig.fromMap(configMap), table),
                        table);
        CatalogTable outputTable = transform.getProducedCatalogTable();

        AtomicInteger reads1 = new AtomicInteger();
        AtomicInteger reads2 = new AtomicInteger();
        SeaTunnelRow out =
                transform.map(
                        new SeaTunnelRow(
                                new Object[] {
                                    countingJson("{\"x\":10,\"x2\":20}", reads1),
                                    countingJson("{\"y\":\"a\",\"y2\":\"b\"}", reads2)
                                }));
        Assertions.assertEquals(1, reads1.get());
        Assertions.assertEquals(1, reads2.get());
        Assertions.assertEquals(10, out.getField(outputTable.getSeaTunnelRowType().indexOf("x")));
        Assertions.assertEquals("a", out.getField(outputTable.getSeaTunnelRowType().indexOf("y")));
        Assertions.assertEquals(20, out.getField(outputTable.getSeaTunnelRowType().indexOf("x2")));
        Assertions.assertEquals("b", out.getField(outputTable.getSeaTunnelRowType().indexOf("y2")));

        ErrorDataTransformException failure =
                Assertions.assertThrows(
                        ErrorDataTransformException.class,
                        () ->
                                transform.map(
                                        new SeaTunnelRow(new Object[] {"{broken1", "{broken2"})));
        Assertions.assertTrue(failure.getMessage().contains("column_index=1"));
        Assertions.assertTrue(failure.getMessage().contains("src_field=data2"));
    }

    @Test
    public void testJsonPathTransformIsSerializable() throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.name",
                                JsonPathTransformConfig.DEST_FIELD.key(), "user_name",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.age",
                                JsonPathTransformConfig.DEST_FIELD.key(), "user_age",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int")));
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform original =
                new JsonPathTransform(
                        JsonPathTransformConfig.of(ReadonlyConfig.fromMap(configMap), table),
                        table);
        original.getProducedCatalogTable();

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(original);
        }
        JsonPathTransform deserialized;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            deserialized = (JsonPathTransform) ois.readObject();
        }
        CatalogTable outputTable = deserialized.getProducedCatalogTable();

        AtomicInteger reads = new AtomicInteger();
        SeaTunnelRow out =
                deserialized.map(
                        new SeaTunnelRow(
                                new Object[] {
                                    countingJson("{\"name\":\"Alice\",\"age\":28}", reads)
                                }));
        Assertions.assertEquals(1, reads.get());
        Assertions.assertEquals(
                "Alice", out.getField(outputTable.getSeaTunnelRowType().indexOf("user_name")));
        Assertions.assertEquals(
                28, out.getField(outputTable.getSeaTunnelRowType().indexOf("user_age")));
    }

    @Test
    public void testInvalidPathStillFailsAfterSharedSrcFieldParseError() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put(
                JsonPathTransformConfig.COLUMNS.key(),
                Arrays.asList(
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$.a",
                                JsonPathTransformConfig.DEST_FIELD.key(), "a",
                                JsonPathTransformConfig.DEST_TYPE.key(), "int",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP"),
                        ImmutableMap.of(
                                JsonPathTransformConfig.SRC_FIELD.key(), "data",
                                JsonPathTransformConfig.PATH.key(), "$['unclosed",
                                JsonPathTransformConfig.DEST_FIELD.key(), "b",
                                JsonPathTransformConfig.DEST_TYPE.key(), "string",
                                TransformCommonOptions.COLUMN_ERROR_HANDLE_WAY_OPTION.key(),
                                        "SKIP")));
        CatalogTable table =
                CatalogTableUtil.getCatalogTable(
                        "test",
                        new SeaTunnelRowType(
                                new String[] {"data"},
                                new SeaTunnelDataType[] {BasicType.STRING_TYPE}));
        JsonPathTransform transform =
                new JsonPathTransform(
                        JsonPathTransformConfig.of(ReadonlyConfig.fromMap(configMap), table),
                        table);
        transform.getProducedCatalogTable();

        JsonPathException failure =
                Assertions.assertThrows(
                        JsonPathException.class,
                        () -> transform.map(new SeaTunnelRow(new Object[] {"{broken"})));
        Assertions.assertTrue(failure.getMessage().contains("column_index=1"));
        Assertions.assertTrue(failure.getMessage().contains("dest_field=b"));
    }

    private static Object countingJson(String payload, AtomicInteger readCounter) {
        return new Object() {
            @Override
            public String toString() {
                readCounter.incrementAndGet();
                return payload;
            }
        };
    }
}
