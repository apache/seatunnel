/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file distributed with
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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.analyticdb;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.factory.CatalogFactory;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.DecimalType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AnalyticDBMySqlCatalogTest {

    private static AnalyticDBMySqlCatalog createCatalog() {
        return new AnalyticDBMySqlCatalog(
                "adb",
                "user",
                "pwd",
                JdbcUrlUtil.getUrlInfo("jdbc:mysql://localhost:3306/test_db"),
                "com.mysql.cj.jdbc.Driver");
    }

    @Test
    void testCatalogFactoryDiscovery() {
        CatalogFactory factory =
                FactoryUtil.discoverFactory(
                        Thread.currentThread().getContextClassLoader(),
                        CatalogFactory.class,
                        DatabaseIdentifier.ANALYTICDB_MYSQL);
        Assertions.assertInstanceOf(AnalyticDBMySqlCatalogFactory.class, factory);

        Map<String, Object> config = new HashMap<>();
        config.put("url", "jdbc:mysql://localhost:3306/test_db");
        config.put("username", "user");
        config.put("password", "pwd");
        config.put("driver", "com.mysql.cj.jdbc.Driver");
        Catalog catalog = factory.createCatalog("adb", ReadonlyConfig.fromMap(config));
        Assertions.assertInstanceOf(AnalyticDBMySqlCatalog.class, catalog);
    }

    @Test
    void testBuildColumnHandlesConflictingAdbMetadata() throws SQLException {
        AnalyticDBMySqlCatalog catalog = createCatalog();

        // Numeric DECIMAL reporting both NUMERIC_PRECISION and CHARACTER_OCTET_LENGTH.
        ResultSet decimalRs = mockColumnRow("amount", "decimal(18,4)", "decimal", 18, 4, 20L, 0);
        Column decimalCol = catalog.buildColumn(decimalRs);
        Assertions.assertEquals(new DecimalType(18, 4), decimalCol.getDataType());

        // Numeric DOUBLE reporting both NUMERIC_PRECISION and CHARACTER_OCTET_LENGTH.
        ResultSet doubleRs = mockColumnRow("ratio", "double", "double", 22, 0, 22L, 0);
        Column doubleCol = catalog.buildColumn(doubleRs);
        Assertions.assertEquals(BasicType.DOUBLE_TYPE, doubleCol.getDataType());

        // Character VARCHAR reporting both CHARACTER_OCTET_LENGTH and NUMERIC_PRECISION.
        ResultSet varcharRs = mockColumnRow("name", "varchar(64)", "varchar", 64, 0, 256L, 0);
        Column varcharCol = catalog.buildColumn(varcharRs);
        Assertions.assertEquals(BasicType.STRING_TYPE, varcharCol.getDataType());
        Assertions.assertEquals(256L, varcharCol.getColumnLength());

        // Datetime DATETIME(3) and TIMESTAMP(3) reporting both DATETIME_PRECISION and
        // NUMERIC_SCALE.
        ResultSet datetimeRs = mockColumnRow("created_at", "datetime(3)", "datetime", 0, 3, 0L, 3);
        Column datetimeCol = catalog.buildColumn(datetimeRs);
        Assertions.assertEquals(LocalTimeType.LOCAL_DATE_TIME_TYPE, datetimeCol.getDataType());
        Assertions.assertEquals(3, datetimeCol.getScale());

        ResultSet timestampRs =
                mockColumnRow("updated_at", "timestamp(3)", "timestamp", 0, 3, 0L, 3);
        Column timestampCol = catalog.buildColumn(timestampRs);
        Assertions.assertEquals(LocalTimeType.OFFSET_DATE_TIME_TYPE, timestampCol.getDataType());
        Assertions.assertEquals(3, timestampCol.getScale());
    }

    @Test
    void testGetCreateTableSqlDeduplicatesIndexes() {
        AnalyticDBMySqlCatalog catalog = createCatalog();

        TableSchema schema =
                TableSchema.builder()
                        .columns(
                                Arrays.asList(
                                        PhysicalColumn.of(
                                                "id", BasicType.LONG_TYPE, 20L, false, null, ""),
                                        PhysicalColumn.of(
                                                "order_no",
                                                BasicType.STRING_TYPE,
                                                64L,
                                                false,
                                                null,
                                                ""),
                                        PhysicalColumn.of(
                                                "user_id",
                                                BasicType.LONG_TYPE,
                                                20L,
                                                true,
                                                null,
                                                "")))
                        .primaryKey(PrimaryKey.of("PRIMARY", Collections.singletonList("id")))
                        .constraintKey(
                                Arrays.asList(
                                        // Redundant secondary index matching primary key column
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.INDEX_KEY,
                                                "idx_id_dup",
                                                Collections.singletonList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "ID",
                                                                ConstraintKey.ColumnSortType.ASC))),
                                        // Plain index on order_no followed by UNIQUE on same column
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.INDEX_KEY,
                                                "idx_order_no",
                                                Collections.singletonList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "order_no",
                                                                ConstraintKey.ColumnSortType.ASC))),
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.UNIQUE_KEY,
                                                "uk_order_no",
                                                Collections.singletonList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "ORDER_NO",
                                                                ConstraintKey.ColumnSortType.ASC))),
                                        // Distinct secondary index that should be preserved
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.INDEX_KEY,
                                                "idx_user_id",
                                                Collections.singletonList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "user_id",
                                                                ConstraintKey.ColumnSortType
                                                                        .ASC)))))
                        .build();

        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("mysql", "test_db", "orders"),
                        schema,
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "");

        CatalogTable deduped = AnalyticDBMySqlCatalog.deduplicateCatalogTable(table);
        List<ConstraintKey> keys = deduped.getTableSchema().getConstraintKeys();
        Assertions.assertEquals(2, keys.size());
        Assertions.assertEquals("uk_order_no", keys.get(0).getConstraintName());
        Assertions.assertEquals(
                ConstraintKey.ConstraintType.UNIQUE_KEY, keys.get(0).getConstraintType());
        Assertions.assertEquals("idx_user_id", keys.get(1).getConstraintName());

        String ddl = catalog.getCreateTableSql(TablePath.of("test_db", "orders"), table, true);
        Assertions.assertFalse(ddl.contains("idx_id_dup"), ddl);
        Assertions.assertFalse(ddl.contains("idx_order_no"), ddl);
        Assertions.assertTrue(ddl.contains("uk_order_no"), ddl);
        Assertions.assertTrue(ddl.contains("idx_user_id"), ddl);
    }

    private static ResultSet mockColumnRow(
            String columnName,
            String columnType,
            String dataType,
            int numericPrecision,
            int numericScale,
            long charOctetLength,
            int datetimePrecision)
            throws SQLException {
        ResultSet rs = mock(ResultSet.class);
        when(rs.getString("COLUMN_NAME")).thenReturn(columnName);
        when(rs.getString("COLUMN_TYPE")).thenReturn(columnType);
        when(rs.getString("DATA_TYPE")).thenReturn(dataType);
        when(rs.getString("COLUMN_COMMENT")).thenReturn("");
        when(rs.getObject("COLUMN_DEFAULT")).thenReturn(null);
        when(rs.getString("IS_NULLABLE")).thenReturn("YES");
        when(rs.getInt("NUMERIC_PRECISION")).thenReturn(numericPrecision);
        when(rs.getInt("NUMERIC_SCALE")).thenReturn(numericScale);
        when(rs.getLong("CHARACTER_OCTET_LENGTH")).thenReturn(charOctetLength);
        when(rs.getInt("DATETIME_PRECISION")).thenReturn(datetimePrecision);
        return rs;
    }
}
