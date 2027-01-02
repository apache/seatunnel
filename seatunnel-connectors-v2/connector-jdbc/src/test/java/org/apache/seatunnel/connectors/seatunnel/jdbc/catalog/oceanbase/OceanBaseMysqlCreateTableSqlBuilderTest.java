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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.oceanbase;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.mysql.MySqlCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.oceanbase.OceanBaseMySqlTypeConverter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class OceanBaseMysqlCreateTableSqlBuilderTest {

    @Test
    public void testBuildCreateTableSqlWithTableOptions() {
        TablePath tablePath = TablePath.of("test_db", "test_table");
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 0, false, null, "id"))
                        .primaryKey(PrimaryKey.of("id", Lists.newArrayList("id")))
                        .build();
        Map<String, String> options = new HashMap<>();
        options.put(MySqlCatalog.TABLE_OPTION_ENGINE, "InnoDB");
        options.put(MySqlCatalog.TABLE_OPTION_CHARSET, "utf8mb4");
        options.put(MySqlCatalog.TABLE_OPTION_COLLATE, "utf8mb4_unicode_ci");
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", "test_db", "test_table"),
                        tableSchema,
                        options,
                        Collections.emptyList(),
                        "table with options");

        String createTableSql =
                OceanBaseMysqlCreateTableSqlBuilder.builder(
                                tablePath, catalogTable, OceanBaseMySqlTypeConverter.INSTANCE, true)
                        .build(DatabaseIdentifier.OCEANBASE);

        Assertions.assertTrue(createTableSql.contains("ENGINE = InnoDB"));
        Assertions.assertTrue(createTableSql.contains("DEFAULT CHARSET = utf8mb4"));
        Assertions.assertTrue(createTableSql.contains("COLLATE = utf8mb4_unicode_ci"));
    }

    @Test
    public void testNullablePrimaryKeyColumnIsNotNullWhenCreateIndex() {
        TablePath tablePath = TablePath.of("test_db", "test_table");
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 0, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "description", BasicType.STRING_TYPE, 32, true, null, null))
                        .primaryKey(PrimaryKey.of("id", Lists.newArrayList("id")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", "test_db", "test_table"),
                        tableSchema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "test table");

        String createTableSql =
                OceanBaseMysqlCreateTableSqlBuilder.builder(
                                tablePath, catalogTable, OceanBaseMySqlTypeConverter.INSTANCE, true)
                        .build(DatabaseIdentifier.OCEANBASE);

        Assertions.assertTrue(createTableSql.contains("`id` INT NOT NULL"));
        Assertions.assertTrue(createTableSql.contains("`description` VARCHAR(32) NULL"));
        Assertions.assertTrue(createTableSql.contains("PRIMARY KEY (`id`)"));

        String createTableSqlWithoutIndex =
                OceanBaseMysqlCreateTableSqlBuilder.builder(
                                tablePath,
                                catalogTable,
                                OceanBaseMySqlTypeConverter.INSTANCE,
                                false)
                        .build(DatabaseIdentifier.OCEANBASE);

        Assertions.assertTrue(createTableSqlWithoutIndex.contains("`id` INT NULL"));
        Assertions.assertFalse(createTableSqlWithoutIndex.contains("PRIMARY KEY"));
    }

    @Test
    public void testKeepSourceTypesOfMysqlModeTable() {
        String sql = buildSql(DatabaseIdentifier.OCEANBASE, "mysql", mysqlModeColumns());

        Assertions.assertTrue(sql.contains("`code` varchar(64) NOT NULL"), sql);
        Assertions.assertTrue(sql.contains("`doc` json NULL"), sql);
        Assertions.assertTrue(sql.contains("`cnt` int(10) unsigned NULL"), sql);
        Assertions.assertTrue(sql.contains("`body` text NULL"), sql);
        Assertions.assertTrue(sql.contains("PRIMARY KEY (`code`)"), sql);
        // A text column needs a length in an index.
        Assertions.assertTrue(sql.contains("KEY `idx_body` (`body`(255) ASC)"), sql);
    }

    /** Oracle mode has the same catalog name, but its types are not valid in MySQL mode. */
    @Test
    public void testConvertSourceTypesOfOracleModeTable() {
        List<Column> columns =
                Arrays.asList(
                        column("code", BasicType.STRING_TYPE, 64L, false, "VARCHAR2(64)"),
                        column("body", BasicType.STRING_TYPE, 4000L, true, "CLOB"),
                        column("cnt", BasicType.INT_TYPE, null, true, "NUMBER(9)"));

        String sql = buildSql(DatabaseIdentifier.OCEANBASE, null, columns);

        Assertions.assertTrue(sql.contains("`code` VARCHAR(64) NOT NULL"), sql);
        Assertions.assertTrue(sql.contains("`body` TEXT NULL"), sql);
        Assertions.assertTrue(sql.contains("`cnt` INT NULL"), sql);
    }

    private static List<Column> mysqlModeColumns() {
        return Arrays.asList(
                column("code", BasicType.STRING_TYPE, 256L, false, "varchar(64)"),
                column("doc", BasicType.STRING_TYPE, null, true, "json"),
                column("cnt", BasicType.LONG_TYPE, null, true, "int(10) unsigned"),
                column("body", BasicType.STRING_TYPE, 65535L, true, "text"));
    }

    private static Column column(
            String name,
            SeaTunnelDataType<?> type,
            Long length,
            boolean nullable,
            String sourceType) {
        return PhysicalColumn.builder()
                .name(name)
                .dataType(type)
                .columnLength(length)
                .nullable(nullable)
                .sourceType(sourceType)
                .build();
    }

    private static String buildSql(String catalogName, String mode, List<Column> columns) {
        Map<String, String> options = new HashMap<>();
        if (mode != null) {
            options.put(JdbcCommonOptions.COMPATIBLE_MODE.key(), mode);
        }
        TableSchema tableSchema =
                TableSchema.builder()
                        .columns(columns)
                        .primaryKey(PrimaryKey.of("PRIMARY", Lists.newArrayList("code")))
                        .constraintKey(
                                ConstraintKey.of(
                                        ConstraintKey.ConstraintType.INDEX_KEY,
                                        "idx_body",
                                        Lists.newArrayList(
                                                ConstraintKey.ConstraintKeyColumn.of(
                                                        "body", ConstraintKey.ColumnSortType.ASC))))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(catalogName, "test_db", "orders"),
                        tableSchema,
                        options,
                        Collections.emptyList(),
                        "");
        return OceanBaseMysqlCreateTableSqlBuilder.builder(
                        TablePath.of("test_db", "orders"),
                        catalogTable,
                        OceanBaseMySqlTypeConverter.INSTANCE,
                        true)
                .build(catalogTable.getCatalogName());
    }
}
