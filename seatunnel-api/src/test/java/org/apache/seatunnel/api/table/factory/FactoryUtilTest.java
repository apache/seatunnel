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

package org.apache.seatunnel.api.table.factory;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

public class FactoryUtilTest {

    @Test
    void producedTableWithDuplicateFieldIsRejectedWithTransformAndFieldName() {
        CatalogTable produced = table("x", "x");

        FactoryException error =
                Assertions.assertThrows(
                        FactoryException.class,
                        () ->
                                FactoryUtil.checkProducedCatalogTables(
                                        "FieldMapper", Collections.singletonList(produced)));

        Assertions.assertTrue(error.getMessage().contains("Transform 'FieldMapper'"));
        Assertions.assertTrue(error.getMessage().contains("default.sample"));
        Assertions.assertTrue(error.getMessage().contains("duplicate field 'x'"));
    }

    @Test
    void producedTableWithBlankFieldIsRejected() {
        CatalogTable produced = table("a", " ");

        FactoryException error =
                Assertions.assertThrows(
                        FactoryException.class,
                        () ->
                                FactoryUtil.checkProducedCatalogTables(
                                        "Sql", Collections.singletonList(produced)));

        Assertions.assertTrue(error.getMessage().contains("empty field name"));
    }

    @Test
    void producedTablesWithUniqueFieldsPass() {
        // The same name in two different tables is fine; only a repeat within a table fails.
        Assertions.assertDoesNotThrow(
                () ->
                        FactoryUtil.checkProducedCatalogTables(
                                "Sql", Arrays.asList(table("a", "b"), table("a", "c"))));
        Assertions.assertDoesNotThrow(() -> FactoryUtil.checkProducedCatalogTables("Sql", null));
        Assertions.assertDoesNotThrow(
                () -> FactoryUtil.checkProducedCatalogTables("Sql", Collections.emptyList()));
    }

    private static CatalogTable table(String... fieldNames) {
        TableSchema.Builder schema = TableSchema.builder();
        for (String fieldName : fieldNames) {
            schema.column(
                    PhysicalColumn.of(
                            fieldName, BasicType.STRING_TYPE, (Long) null, true, null, null));
        }
        return CatalogTable.of(
                TableIdentifier.of("default", "default", "sample"),
                schema.build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }
}
