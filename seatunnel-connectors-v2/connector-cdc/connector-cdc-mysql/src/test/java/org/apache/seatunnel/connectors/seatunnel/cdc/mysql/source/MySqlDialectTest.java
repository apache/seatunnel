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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.common.utils.SeaTunnelException;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfigFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;
import io.debezium.relational.Tables;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class MySqlDialectTest {

    private static final TableId CATALOG_TABLE = TableId.parse("db1.shard_1");

    /** Matches the capture filter but was created after the catalog tables were resolved. */
    private static final TableId NEW_TABLE = TableId.parse("db1.shard_2");

    @Test
    public void testTableWithoutCatalogTableIsNotCaptured() {
        MySqlDialect dialect = createDialect(Collections.singletonList(catalogTable()));

        Assertions.assertEquals(
                Collections.singletonList(CATALOG_TABLE),
                dialect.retainCapturedTables(Arrays.asList(CATALOG_TABLE, NEW_TABLE)));
    }

    @Test
    public void testCatalogTablesAreCaptured() {
        MySqlDialect dialect = createDialect(Collections.singletonList(catalogTable()));
        List<TableId> tables = Collections.singletonList(CATALOG_TABLE);

        Assertions.assertSame(tables, dialect.retainCapturedTables(tables));
    }

    /** Table ids that never match are a configuration problem, not a table that was added. */
    @Test
    public void testNoTableMatchingTheCatalogTablesIsRejected() {
        MySqlDialect dialect = createDialect(Collections.singletonList(catalogTable()));

        SeaTunnelException exception =
                Assertions.assertThrows(
                        SeaTunnelException.class,
                        () ->
                                dialect.retainCapturedTables(
                                        Collections.singletonList(TableId.parse("DB1.SHARD_1"))));
        Assertions.assertTrue(exception.getMessage().contains("DB1.SHARD_1"));
        Assertions.assertTrue(exception.getMessage().contains("db1.shard_1"));
    }

    /** The change stream must not see a table the job has no catalog table for. */
    @Test
    public void testChangeStreamIsRestrictedToCatalogTables() {
        MySqlSourceConfigFactory factory = createConfigFactory();
        MySqlDialect dialect = new MySqlDialect(factory, Collections.singletonList(catalogTable()));

        Tables.TableFilter configured =
                factory.create(0).getDbzConnectorConfig().getTableFilters().dataCollectionFilter();
        Assertions.assertTrue(configured.isIncluded(CATALOG_TABLE));
        Assertions.assertTrue(configured.isIncluded(NEW_TABLE));

        Tables.TableFilter captured =
                dialect.createCapturedTablesConnectorConfig(factory.create(0), false)
                        .getTableFilters()
                        .dataCollectionFilter();
        Assertions.assertTrue(captured.isIncluded(CATALOG_TABLE));
        Assertions.assertFalse(captured.isIncluded(NEW_TABLE));
        // the table name is taken literally: `shard_1` is no pattern for `shard_10`
        Assertions.assertFalse(captured.isIncluded(TableId.parse("db1.shard_10")));
        Assertions.assertFalse(captured.isIncluded(TableId.parse("db1xshard_1")));
    }

    @Test
    public void testChangeStreamRespectsTableNameCase() {
        MySqlSourceConfigFactory factory = createConfigFactory();
        MySqlDialect dialect = new MySqlDialect(factory, Collections.singletonList(catalogTable()));
        TableId otherTable = TableId.parse("db1.SHARD_1");
        TableId otherDatabase = TableId.parse("DB1.shard_1");

        Tables.TableFilter captured =
                dialect.createCapturedTablesConnectorConfig(factory.create(0), false)
                        .getTableFilters()
                        .dataCollectionFilter();
        Assertions.assertTrue(captured.isIncluded(CATALOG_TABLE));
        Assertions.assertFalse(captured.isIncluded(otherTable));
        Assertions.assertFalse(captured.isIncluded(otherDatabase));

        Tables.TableFilter caseInsensitive =
                dialect.createCapturedTablesConnectorConfig(factory.create(0), true)
                        .getTableFilters()
                        .dataCollectionFilter();
        Assertions.assertTrue(caseInsensitive.isIncluded(otherTable));
        Assertions.assertTrue(caseInsensitive.isIncluded(otherDatabase));
        Assertions.assertFalse(caseInsensitive.isIncluded(NEW_TABLE));
    }

    @Test
    public void testChangeStreamKeepsTableNamesWithSpecialCharacters() {
        MySqlSourceConfigFactory factory = createConfigFactory();
        TableId special = new TableId("db1", null, "shard,1.a$b");
        MySqlDialect dialect =
                new MySqlDialect(
                        factory, Arrays.asList(catalogTable(CATALOG_TABLE), catalogTable(special)));

        Tables.TableFilter captured =
                dialect.createCapturedTablesConnectorConfig(factory.create(0), false)
                        .getTableFilters()
                        .dataCollectionFilter();
        Assertions.assertTrue(captured.isIncluded(CATALOG_TABLE));
        Assertions.assertTrue(captured.isIncluded(special));
        Assertions.assertFalse(captured.isIncluded(new TableId("db1", null, "shard")));
        Assertions.assertFalse(captured.isIncluded(new TableId("db1", null, "shard,1xa$b")));
    }

    /** Without catalog tables there is nothing to restrict the configured filter to. */
    @Test
    public void testChangeStreamKeepsConfiguredFilterWithoutCatalogTables() {
        MySqlSourceConfigFactory factory = createConfigFactory();
        MySqlDialect dialect = new MySqlDialect(factory, Collections.emptyList());

        Tables.TableFilter filter =
                dialect.createCapturedTablesConnectorConfig(factory.create(0), false)
                        .getTableFilters()
                        .dataCollectionFilter();
        Assertions.assertTrue(filter.isIncluded(CATALOG_TABLE));
        Assertions.assertTrue(filter.isIncluded(NEW_TABLE));
    }

    private static MySqlDialect createDialect(List<CatalogTable> catalogTables) {
        return new MySqlDialect(createConfigFactory(), catalogTables);
    }

    private static MySqlSourceConfigFactory createConfigFactory() {
        MySqlSourceConfigFactory factory = new MySqlSourceConfigFactory();
        factory.hostname("localhost");
        factory.username("test");
        factory.password("test");
        factory.databaseList("db1");
        factory.tableList("db1\\.shard_[0-9]+");
        return factory;
    }

    private static CatalogTable catalogTable() {
        return catalogTable(CATALOG_TABLE);
    }

    private static CatalogTable catalogTable(TableId tableId) {
        return CatalogTable.of(
                TableIdentifier.of("test", TablePath.of(tableId.catalog(), tableId.table())),
                TableSchema.builder()
                        .column(
                                PhysicalColumn.builder()
                                        .name("id")
                                        .dataType(BasicType.LONG_TYPE)
                                        .build())
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                null);
    }
}
