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
import org.apache.seatunnel.api.table.schema.event.AlterTableChangeColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableDropColumnEvent;
import org.apache.seatunnel.api.table.schema.event.AlterTableModifyColumnEvent;
import org.apache.seatunnel.api.table.schema.event.RestoreTableSchemaEvent;
import org.apache.seatunnel.api.table.type.BasicType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.stream.Collectors;

public class FieldRenameTransformTest {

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
        AlterTableAddColumnEvent addColumnEvent =
                AlterTableAddColumnEvent.add(
                        DEFAULT_TABLE.getTableId(),
                        PhysicalColumn.of("f4", BasicType.LONG_TYPE, null, null, true, null, null));
        AlterTableModifyColumnEvent modifyColumnEvent =
                AlterTableModifyColumnEvent.modify(
                        DEFAULT_TABLE.getTableId(),
                        PhysicalColumn.of("f4", BasicType.INT_TYPE, null, null, true, null, null));
        AlterTableChangeColumnEvent changeColumnEvent =
                AlterTableChangeColumnEvent.change(
                        DEFAULT_TABLE.getTableId(),
                        "f4",
                        PhysicalColumn.of("f5", BasicType.INT_TYPE, null, null, true, null, null));
        AlterTableDropColumnEvent dropColumnEvent =
                new AlterTableDropColumnEvent(DEFAULT_TABLE.getTableId(), "f5");

        FieldRenameConfig config = new FieldRenameConfig().setConvertCase(ConvertCase.LOWER);
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);
        CatalogTable outputCatalogTable = transform.getProducedCatalogTable();
        AlterTableAddColumnEvent outputAddEvent =
                (AlterTableAddColumnEvent) transform.mapSchemaChangeEvent(addColumnEvent);
        AlterTableModifyColumnEvent outputModifyEvent =
                (AlterTableModifyColumnEvent) transform.mapSchemaChangeEvent(modifyColumnEvent);
        AlterTableChangeColumnEvent outputChangeEvent =
                (AlterTableChangeColumnEvent) transform.mapSchemaChangeEvent(changeColumnEvent);
        AlterTableDropColumnEvent outputDropEvent =
                (AlterTableDropColumnEvent) transform.mapSchemaChangeEvent(dropColumnEvent);

        Assertions.assertIterableEquals(
                Arrays.asList("f1", "f2", "f3"),
                Arrays.asList(outputCatalogTable.getTableSchema().getFieldNames()));
        Assertions.assertIterableEquals(
                Arrays.asList("f1"),
                outputCatalogTable.getTableSchema().getPrimaryKey().getColumnNames());
        outputCatalogTable.getTableSchema().getConstraintKeys().stream()
                .forEach(
                        key ->
                                Assertions.assertIterableEquals(
                                        Arrays.asList("f2", "f3"),
                                        key.getColumnNames().stream()
                                                .map(
                                                        ConstraintKey.ConstraintKeyColumn
                                                                ::getColumnName)
                                                .collect(Collectors.toList())));
        Assertions.assertEquals("f4", outputAddEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputModifyEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputChangeEvent.getOldColumn());
        Assertions.assertEquals("f5", outputChangeEvent.getColumn().getName());
        Assertions.assertEquals("f5", outputDropEvent.getColumn());

        config = new FieldRenameConfig().setConvertCase(ConvertCase.UPPER);
        transform = new FieldRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTable();
        outputAddEvent = (AlterTableAddColumnEvent) transform.mapSchemaChangeEvent(addColumnEvent);
        outputModifyEvent =
                (AlterTableModifyColumnEvent) transform.mapSchemaChangeEvent(modifyColumnEvent);
        outputChangeEvent =
                (AlterTableChangeColumnEvent) transform.mapSchemaChangeEvent(changeColumnEvent);
        outputDropEvent =
                (AlterTableDropColumnEvent) transform.mapSchemaChangeEvent(dropColumnEvent);
        Assertions.assertIterableEquals(
                Arrays.asList("F1", "F2", "F3"),
                Arrays.asList(outputCatalogTable.getTableSchema().getFieldNames()));
        Assertions.assertIterableEquals(
                Arrays.asList("F1"),
                outputCatalogTable.getTableSchema().getPrimaryKey().getColumnNames());
        outputCatalogTable.getTableSchema().getConstraintKeys().stream()
                .forEach(
                        key ->
                                Assertions.assertIterableEquals(
                                        Arrays.asList("F2", "F3"),
                                        key.getColumnNames().stream()
                                                .map(
                                                        ConstraintKey.ConstraintKeyColumn
                                                                ::getColumnName)
                                                .collect(Collectors.toList())));
        Assertions.assertEquals("F4", outputAddEvent.getColumn().getName());
        Assertions.assertEquals("F4", outputModifyEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputChangeEvent.getOldColumn());
        Assertions.assertEquals("f5", outputChangeEvent.getColumn().getName());
        Assertions.assertEquals("F5", outputDropEvent.getColumn());

        config = new FieldRenameConfig().setPrefix("p-").setSuffix("-s");
        transform = new FieldRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTable();
        outputAddEvent = (AlterTableAddColumnEvent) transform.mapSchemaChangeEvent(addColumnEvent);
        outputModifyEvent =
                (AlterTableModifyColumnEvent) transform.mapSchemaChangeEvent(modifyColumnEvent);
        outputChangeEvent =
                (AlterTableChangeColumnEvent) transform.mapSchemaChangeEvent(changeColumnEvent);
        outputDropEvent =
                (AlterTableDropColumnEvent) transform.mapSchemaChangeEvent(dropColumnEvent);
        Assertions.assertIterableEquals(
                Arrays.asList("p-f1-s", "p-f2-s", "p-f3-s"),
                Arrays.asList(outputCatalogTable.getTableSchema().getFieldNames()));
        Assertions.assertIterableEquals(
                Arrays.asList("p-f1-s"),
                outputCatalogTable.getTableSchema().getPrimaryKey().getColumnNames());
        outputCatalogTable.getTableSchema().getConstraintKeys().stream()
                .forEach(
                        key ->
                                Assertions.assertIterableEquals(
                                        Arrays.asList("p-f2-s", "p-f3-s"),
                                        key.getColumnNames().stream()
                                                .map(
                                                        ConstraintKey.ConstraintKeyColumn
                                                                ::getColumnName)
                                                .collect(Collectors.toList())));
        Assertions.assertEquals("p-f4-s", outputAddEvent.getColumn().getName());
        Assertions.assertEquals("p-f4-s", outputModifyEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputChangeEvent.getOldColumn());
        Assertions.assertEquals("f5", outputChangeEvent.getColumn().getName());
        Assertions.assertEquals("p-f5-s", outputDropEvent.getColumn());

        config =
                new FieldRenameConfig()
                        .setReplacementsWithRegex(
                                Arrays.asList(
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "f1", "t1", true),
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "f1", "t2", true)));
        transform = new FieldRenameTransform(config, DEFAULT_TABLE);
        outputCatalogTable = transform.getProducedCatalogTable();
        outputAddEvent = (AlterTableAddColumnEvent) transform.mapSchemaChangeEvent(addColumnEvent);
        outputModifyEvent =
                (AlterTableModifyColumnEvent) transform.mapSchemaChangeEvent(modifyColumnEvent);
        outputChangeEvent =
                (AlterTableChangeColumnEvent) transform.mapSchemaChangeEvent(changeColumnEvent);
        outputDropEvent =
                (AlterTableDropColumnEvent) transform.mapSchemaChangeEvent(dropColumnEvent);
        Assertions.assertIterableEquals(
                Arrays.asList("t2", "f2", "f3"),
                Arrays.asList(outputCatalogTable.getTableSchema().getFieldNames()));
        Assertions.assertIterableEquals(
                Arrays.asList("t2"),
                outputCatalogTable.getTableSchema().getPrimaryKey().getColumnNames());
        outputCatalogTable.getTableSchema().getConstraintKeys().stream()
                .forEach(
                        key ->
                                Assertions.assertIterableEquals(
                                        Arrays.asList("f2", "f3"),
                                        key.getColumnNames().stream()
                                                .map(
                                                        ConstraintKey.ConstraintKeyColumn
                                                                ::getColumnName)
                                                .collect(Collectors.toList())));
        Assertions.assertEquals("f4", outputAddEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputModifyEvent.getColumn().getName());
        Assertions.assertEquals("f4", outputChangeEvent.getOldColumn());
        Assertions.assertEquals("f5", outputChangeEvent.getColumn().getName());
        Assertions.assertEquals("f5", outputDropEvent.getColumn());
    }

    @Test
    public void testReplacementAfterUnicodeExpansion() {
        FieldRenameConfig config =
                new FieldRenameConfig()
                        .setConvertCase(ConvertCase.UPPER)
                        .setReplacementsWithRegex(
                                Arrays.asList(
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "straße_id", "ignored", false),
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "_id$", "_key", true),
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "straße", "street", false)));
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("STRASSE_key", transform.convertName("straße_id"));
        Assertions.assertEquals("street", transform.convertName("straße"));
        Assertions.assertEquals("STRASSE_ID", transform.convertName("straße_ID"));
    }

    @Test
    public void testZeroWidthReplacementAfterLowercaseExpansion() {
        FieldRenameConfig config =
                new FieldRenameConfig()
                        .setConvertCase(ConvertCase.LOWER)
                        .setReplacementsWithRegex(
                                Collections.singletonList(
                                        new FieldRenameConfig.ReplacementsWithRegex(
                                                "(?=ID)", "_", true)));
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("i\u0307d_id", transform.convertName("İDID"));
    }

    @Test
    public void testRegexReplacementEnabledByDefault() {
        FieldRenameConfig.ReplacementsWithRegex rule =
                new FieldRenameConfig.ReplacementsWithRegex();
        rule.setReplaceFrom("(?<=[a-z0-9])(?=[A-Z])");
        rule.setReplaceTo("_");

        FieldRenameConfig config =
                new FieldRenameConfig()
                        .setConvertCase(ConvertCase.LOWER)
                        .setReplacementsWithRegex(Collections.singletonList(rule));
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("invoice_num", transform.convertName("InvoiceNum"));
        Assertions.assertEquals("vendor_id", transform.convertName("VendorID"));
    }

    @Test
    public void testRegexReplacementCanBeDisabled() {
        FieldRenameConfig.ReplacementsWithRegex rule =
                new FieldRenameConfig.ReplacementsWithRegex();
        rule.setReplaceFrom("(?<=[a-z0-9])(?=[A-Z])");
        rule.setReplaceTo("_");
        rule.setIsRegex(false);

        FieldRenameConfig config =
                new FieldRenameConfig()
                        .setConvertCase(ConvertCase.LOWER)
                        .setReplacementsWithRegex(Collections.singletonList(rule));
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);

        Assertions.assertEquals("invoicenum", transform.convertName("InvoiceNum"));
    }

    @Test
    public void testRestoreEventPropagatesRenamedSchema() {
        FieldRenameConfig config = new FieldRenameConfig().setPrefix("restored-");
        FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);
        CatalogTable restoredTable =
                CatalogTable.of(
                        DEFAULT_TABLE.getTableId(),
                        TableSchema.builder()
                                .columns(DEFAULT_TABLE.getTableSchema().getColumns())
                                .column(
                                        PhysicalColumn.of(
                                                "f4", BasicType.STRING_TYPE, 64L, true, null, null))
                                .build(),
                        DEFAULT_TABLE.getOptions(),
                        DEFAULT_TABLE.getPartitionKeys(),
                        DEFAULT_TABLE.getComment());

        RestoreTableSchemaEvent event =
                (RestoreTableSchemaEvent)
                        transform.mapSchemaChangeEvent(new RestoreTableSchemaEvent(restoredTable));

        Assertions.assertArrayEquals(
                new String[] {"restored-f1", "restored-f2", "restored-f3", "restored-f4"},
                event.getChangeAfter().getTableSchema().getFieldNames());
    }

    @Test
    public void testConvertCaseIsLocaleIndependent() {
        Locale original = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            FieldRenameConfig config = new FieldRenameConfig().setConvertCase(ConvertCase.UPPER);
            FieldRenameTransform transform = new FieldRenameTransform(config, DEFAULT_TABLE);
            Assertions.assertEquals("I", transform.convertName("i"));
            Assertions.assertEquals("ABC", transform.convertName("abc"));

            config = new FieldRenameConfig().setConvertCase(ConvertCase.LOWER);
            transform = new FieldRenameTransform(config, DEFAULT_TABLE);
            Assertions.assertEquals("i", transform.convertName("I"));
            Assertions.assertEquals("abc", transform.convertName("ABC"));
        } finally {
            Locale.setDefault(original);
        }
    }
}
