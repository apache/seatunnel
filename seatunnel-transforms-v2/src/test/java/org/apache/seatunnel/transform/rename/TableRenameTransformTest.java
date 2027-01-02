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

package org.apache.seatunnel.transform.rename;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

public class TableRenameTransformTest {

    private static final CatalogTable DEFAULT_TABLE =
            CatalogTable.of(
                    TableIdentifier.of("test", "Database-x", "Schema-x", "Table-x"),
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "f1",
                                            BasicType.LONG_TYPE,
                                            null,
                                            null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "f2",
                                            BasicType.LONG_TYPE,
                                            null,
                                            null,
                                            true,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "f3",
                                            BasicType.LONG_TYPE,
                                            null,
                                            null,
                                            true,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk1", Arrays.asList("f1")))
                            .constraintKey(
                                    ConstraintKey.of(
                                            ConstraintKey.ConstraintType.UNIQUE_KEY,
                                            "uk1",
                                            Arrays.asList(
                                                    ConstraintKey.ConstraintKeyColumn.of(
                                                            "f2", ConstraintKey.ColumnSortType.ASC),
                                                    ConstraintKey.ConstraintKeyColumn.of(
                                                            "f3",
                                                            ConstraintKey.ColumnSortType.ASC))))
                            .build(),
                    Collections.emptyMap(),
                    Collections.singletonList("f2"),
                    null);

    @Test
    public void testRename() {
        SeaTunnelRow inputRow = new SeaTunnelRow(new Object[] {1L, 1L, 1L});
        inputRow.setTableId(DEFAULT_TABLE.getTablePath().getFullName());
        AlterTableAddColumnEvent inputEvent =
                AlterTableAddColumnEvent.add(
                        DEFAULT_TABLE.getTableId(),
                        PhysicalColumn.of("f4", BasicType.LONG_TYPE, null, null, true, null, null));

        TableRenameConfig config = new TableRenameConfig().setConvertCase(ConvertCase.LOWER);

        TableRenameTransform transform = new TableRenameTransform(config, DEFAULT_TABLE);
        List<CatalogTable> outputCatalogTable = transform.getProducedCatalogTables();
        SeaTunnelRow outputRow = transform.map(inputRow);
        SchemaChangeEvent outputEvent = transform.mapSchemaChangeEvent(inputEvent);
        Assertions.assertEquals(
                "database-x.schema-x.table-x",
                outputCatalogTable.get(0).getTableId().toTablePath().getFullName());
        Assertions.assertEquals("database-x.schema-x.table-x", outputRow.getTableId());
        Assertions.assertEquals(
                "database-x.schema-x.table-x", outputEvent.tablePath().getFullName());

        config = new TableRenameConfig().setConvertCase(ConvertCase.UPPER);
        transform = new TableRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTables();
        outputRow = transform.map(inputRow);
        outputEvent = transform.mapSchemaChangeEvent(inputEvent);
        Assertions.assertEquals(
                "DATABASE-X.SCHEMA-X.TABLE-X",
                outputCatalogTable.get(0).getTableId().toTablePath().getFullName());
        Assertions.assertEquals("DATABASE-X.SCHEMA-X.TABLE-X", outputRow.getTableId());
        Assertions.assertEquals(
                "DATABASE-X.SCHEMA-X.TABLE-X", outputEvent.tablePath().getFullName());

        config = new TableRenameConfig().setPrefix("user-").setSuffix("-table");
        transform = new TableRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTables();
        outputRow = transform.map(inputRow);
        outputEvent = transform.mapSchemaChangeEvent(inputEvent);
        Assertions.assertEquals(
                "Database-x.Schema-x.user-Table-x-table",
                outputCatalogTable.get(0).getTableId().toTablePath().getFullName());
        Assertions.assertEquals("Database-x.Schema-x.user-Table-x-table", outputRow.getTableId());
        Assertions.assertEquals(
                "Database-x.Schema-x.user-Table-x-table", outputEvent.tablePath().getFullName());

        config =
                new TableRenameConfig()
                        .setReplacementsWithRegex(
                                Arrays.asList(
                                        new TableRenameConfig.ReplacementsWithRegex("Table", "t1"),
                                        new TableRenameConfig.ReplacementsWithRegex(
                                                "Table", "t2")));
        transform = new TableRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTables();
        outputRow = transform.map(inputRow);
        outputEvent = transform.mapSchemaChangeEvent(inputEvent);
        Assertions.assertEquals(
                "Database-x.Schema-x.t2-x",
                outputCatalogTable.get(0).getTableId().toTablePath().getFullName());
        Assertions.assertEquals("Database-x.Schema-x.t2-x", outputRow.getTableId());
        Assertions.assertEquals("Database-x.Schema-x.t2-x", outputEvent.tablePath().getFullName());
    }

    @Test
    void testRestoreEventUsesRenamedTable() {
        TableRenameConfig config = new TableRenameConfig().setPrefix("restored-");
        TableRenameTransform transform = new TableRenameTransform(config, DEFAULT_TABLE);
        transform.getProducedCatalogTable();
        CatalogTable restoredTable =
                CatalogTable.of(
                        DEFAULT_TABLE.getTableId(),
                        TableSchema.builder()
                                .columns(DEFAULT_TABLE.getTableSchema().getColumns())
                                .column(
                                        PhysicalColumn.of(
                                                "f4", BasicType.STRING_TYPE, 64L, true, null, null))
                                .primaryKey(DEFAULT_TABLE.getTableSchema().getPrimaryKey())
                                .constraintKey(DEFAULT_TABLE.getTableSchema().getConstraintKeys())
                                .build(),
                        DEFAULT_TABLE.getOptions(),
                        DEFAULT_TABLE.getPartitionKeys(),
                        DEFAULT_TABLE.getComment());

        RestoreTableSchemaEvent outputEvent =
                (RestoreTableSchemaEvent)
                        transform.mapSchemaChangeEvent(new RestoreTableSchemaEvent(restoredTable));

        Assertions.assertEquals(
                "Database-x.Schema-x.restored-Table-x", outputEvent.tablePath().getFullName());
        Assertions.assertEquals(
                4, outputEvent.getChangeAfter().getTableSchema().getColumns().size());
        Assertions.assertEquals(
                "f4", outputEvent.getChangeAfter().getTableSchema().getFieldNames()[3]);
    }

    @Test
    public void testReplacementAfterUnicodeExpansion() {
        TableRenameConfig config =
                new TableRenameConfig()
                        .setConvertCase(ConvertCase.UPPER)
                        .setReplacementsWithRegex(
                                Arrays.asList(
                                        new TableRenameConfig.ReplacementsWithRegex("_id$", "_key"),
                                        new TableRenameConfig.ReplacementsWithRegex("ßx", "tag")));
        TableRenameTransform transform = new TableRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("STRASSE_key", transform.convertName("straße_id"));
        Assertions.assertEquals("SStagAtagB", transform.convertName("ßßxaßxb"));
    }

    @Test
    public void testLowercasePreservesContextAcrossMatch() {
        TableRenameConfig config =
                new TableRenameConfig()
                        .setConvertCase(ConvertCase.LOWER)
                        .setReplacementsWithRegex(
                                Collections.singletonList(
                                        new TableRenameConfig.ReplacementsWithRegex("A$", "_key")));
        TableRenameTransform transform = new TableRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("i\u0307σ_key", transform.convertName("İΣA"));
    }

    @Test
    public void testConvertCaseIsLocaleIndependent() {
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            TableRenameConfig config = new TableRenameConfig().setConvertCase(ConvertCase.UPPER);
            TableRenameTransform transform = new TableRenameTransform(config, DEFAULT_TABLE);
            Assertions.assertEquals("I", transform.convertCase("i"));
            Assertions.assertEquals("ABC", transform.convertCase("abc"));

            config = new TableRenameConfig().setConvertCase(ConvertCase.LOWER);
            transform = new TableRenameTransform(config, DEFAULT_TABLE);
            Assertions.assertEquals("i", transform.convertCase("I"));
            Assertions.assertEquals("abc", transform.convertCase("ABC"));
        } finally {
            Locale.setDefault(original);
        }
    }
}
