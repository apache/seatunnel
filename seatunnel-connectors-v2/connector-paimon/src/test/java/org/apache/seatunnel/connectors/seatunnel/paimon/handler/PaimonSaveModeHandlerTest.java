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

package org.apache.seatunnel.connectors.seatunnel.paimon.handler;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.SupportLoadTable;

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class PaimonSaveModeHandlerTest {

    private static final String CATALOG_NAME = "paimon_catalog";
    private static final String DATABASE_NAME = "default";
    private static final String TABLE_NAME = "drop_data_table";

    @TempDir private Path temporaryFolder;

    private PaimonCatalog paimonCatalog;
    private ReadonlyConfig readonlyConfig;
    private TablePath tablePath;
    private CatalogTable catalogTable;

    @BeforeEach
    public void before() throws Exception {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", temporaryFolder.toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        properties.put("paimon.table.write-props", new HashMap<String, String>());
        readonlyConfig = ReadonlyConfig.fromMap(properties);

        tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        catalogTable = createCatalogTable();

        paimonCatalog = new PaimonCatalog(CATALOG_NAME, readonlyConfig);
        paimonCatalog.open();
        paimonCatalog.createDatabase(tablePath, true);
        paimonCatalog.createTable(tablePath, catalogTable, false);
    }

    @Test
    public void dropDataShouldRefreshStaleLoadTableAfterTruncateRecreatesTable() {
        FileStoreTable tableBeforeTruncate =
                (FileStoreTable) paimonCatalog.getPaimonTable(tablePath);
        TestSupportLoadTable supportLoadTable = new TestSupportLoadTable();
        supportLoadTable.setLoadTable(tableBeforeTruncate);

        PaimonSaveModeHandler handler =
                new PaimonSaveModeHandler(
                        supportLoadTable,
                        SchemaSaveMode.CREATE_SCHEMA_WHEN_NOT_EXIST,
                        DataSaveMode.DROP_DATA,
                        paimonCatalog,
                        catalogTable,
                        null,
                        null);

        handler.handleSaveMode();

        FileStoreTable tableAfterTruncate =
                (FileStoreTable) paimonCatalog.getPaimonTable(tablePath);
        Table loadTable = supportLoadTable.getLoadTable();
        Assertions.assertNotNull(loadTable);
        Assertions.assertNotSame(
                tableBeforeTruncate,
                loadTable,
                "DROP_DATA must reload FileStoreTable after drop+create truncate.");
        Assertions.assertSame(
                tableAfterTruncate,
                loadTable,
                "Load table must match the latest catalog table instance.");
    }

    @AfterEach
    public void after() {
        if (paimonCatalog != null) {
            paimonCatalog.close();
        }
    }

    private static CatalogTable createCatalogTable() {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .primaryKey(
                                org.apache.seatunnel.api.table.catalog.PrimaryKey.of(
                                        "pk", Collections.singletonList("id")))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                schema,
                new HashMap<>(),
                Collections.emptyList(),
                "drop data test table");
    }

    private static class TestSupportLoadTable implements SupportLoadTable<Table> {
        private Table table;

        @Override
        public void setLoadTable(Table table) {
            this.table = table;
        }

        @Override
        public Table getLoadTable() {
            return table;
        }
    }
}