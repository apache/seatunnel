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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.psql;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.ConstraintKey;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql.PostgresNativeVectorTypeConverter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PostgresCreateTableSqlBuilderTest {

    @Test
    void build() {
        Arrays.asList(true, false)
                .forEach(
                        otherDB -> {
                            CatalogTable catalogTable = catalogTable(otherDB);
                            PostgresCreateTableSqlBuilder postgresCreateTableSqlBuilder =
                                    new PostgresCreateTableSqlBuilder(catalogTable, true);
                            String createTableSql =
                                    postgresCreateTableSqlBuilder.build(
                                            catalogTable.getTableId().toTablePath());
                            String pattern =
                                    "CREATE TABLE \"test\" \\(\n"
                                            + "\"id\" int4 NOT NULL,\n"
                                            + "\"name\" text NOT NULL,\n"
                                            + "\"age\" int4 NOT NULL,\n"
                                            + "\tCONSTRAINT \"([a-zA-Z0-9]+)\" PRIMARY KEY \\(\"id\",\"name\"\\),\n"
                                            + "\tCONSTRAINT \"([a-zA-Z0-9]+)\" UNIQUE \\(\"name\"\\)\n"
                                            + "\\);";
                            Assertions.assertTrue(
                                    Pattern.compile(pattern).matcher(createTableSql).find());

                            Assertions.assertEquals(
                                    Lists.newArrayList("CREATE INDEX ON \"test\"(\"age\");"),
                                    postgresCreateTableSqlBuilder.getCreateIndexSqls());

                            // skip index
                            PostgresCreateTableSqlBuilder postgresCreateTableSqlBuilderSkipIndex =
                                    new PostgresCreateTableSqlBuilder(catalogTable, false);
                            String createTableSqlSkipIndex =
                                    postgresCreateTableSqlBuilderSkipIndex.build(
                                            catalogTable.getTableId().toTablePath());
                            Assertions.assertEquals(
                                    "CREATE TABLE \"test\" (\n"
                                            + "\"id\" int4 NOT NULL,\n"
                                            + "\"name\" text NOT NULL,\n"
                                            + "\"age\" int4 NOT NULL\n"
                                            + ");",
                                    createTableSqlSkipIndex);
                            Assertions.assertEquals(
                                    Lists.newArrayList(),
                                    postgresCreateTableSqlBuilderSkipIndex.getCreateIndexSqls());
                        });
    }

    @Test
    void testNativePostgresVectorDimensionsSurviveSourceTypeShortcut() {
        for (String type : Arrays.asList("vector(3)", "vector")) {
            Column vector =
                    PostgresNativeVectorTypeConverter.INSTANCE.convert(
                            BasicTypeDefine.builder()
                                    .name("embedding")
                                    .dataType("vector")
                                    .columnType(type)
                                    .build());
            CatalogTable source =
                    CatalogTable.of(
                            TableIdentifier.of(
                                    DatabaseIdentifier.POSTGRESQL, "database", "public", "vectors"),
                            TableSchema.builder().column(vector).build(),
                            Collections.emptyMap(),
                            Collections.emptyList(),
                            "",
                            DatabaseIdentifier.POSTGRESQL);
            String ddl =
                    new PostgresCreateTableSqlBuilder(source, false).build(source.getTablePath());
            Assertions.assertTrue(ddl.contains("\"embedding\" " + type), ddl);
            if ("vector".equals(type)) {
                Assertions.assertFalse(
                        ddl.contains("vector("), "unconstrained vectors must remain unconstrained");
            }
        }
    }

    /**
     * Native reverse conversion must be selected explicitly for non-PostgreSQL source schemas. The
     * old builder continues to reject vector types instead of leaking DDL to vendor callers.
     */
    @Test
    void testVectorDdlRequiresExplicitNativeConverter() {
        Column vector =
                PostgresNativeVectorTypeConverter.INSTANCE.convert(
                        BasicTypeDefine.builder()
                                .name("embedding")
                                .dataType("vector")
                                .columnType("vector(3)")
                                .build());
        CatalogTable source =
                CatalogTable.of(
                        TableIdentifier.of("external", "database", "public", "vectors"),
                        TableSchema.builder().column(vector).build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "",
                        "external");
        Assertions.assertThrows(
                SeaTunnelRuntimeException.class,
                () ->
                        new PostgresCreateTableSqlBuilder(source, false)
                                .build(source.getTablePath()));
        String ddl =
                new PostgresCreateTableSqlBuilder(
                                source, false, PostgresNativeVectorTypeConverter.INSTANCE)
                        .build(source.getTablePath());
        Assertions.assertTrue(ddl.contains("\"embedding\" vector(3)"), ddl);
    }

    @Test
    void testBuildCreateTableSqlWithTableOptions() {
        CatalogTable catalogTable = catalogTable(false);
        Map<String, String> options = new HashMap<>(catalogTable.getOptions());
        options.put(PostgresCatalog.TABLE_OPTION_TABLESPACE, "pg_default");
        options.put(PostgresCatalog.TABLE_OPTION_FILLFACTOR, "70");
        CatalogTable tableWithOptions =
                CatalogTable.of(
                        catalogTable.getTableId(),
                        catalogTable.getTableSchema(),
                        options,
                        catalogTable.getPartitionKeys(),
                        catalogTable.getComment());

        String createTableSql =
                new PostgresCreateTableSqlBuilder(tableWithOptions, false)
                        .build(tableWithOptions.getTableId().toTablePath());

        Assertions.assertTrue(createTableSql.contains("WITH (fillfactor=70)"));
        Assertions.assertTrue(createTableSql.contains("TABLESPACE \"pg_default\""));
    }

    @Test
    void testBuildCreateTableSqlWithTableOptionsIgnoresFieldIde() {
        CatalogTable catalogTable = catalogTable(false);
        Map<String, String> options = new HashMap<>(catalogTable.getOptions());
        options.put("fieldIde", "UPPERCASE");
        options.put(PostgresCatalog.TABLE_OPTION_TABLESPACE, "pg_default");
        options.put(PostgresCatalog.TABLE_OPTION_FILLFACTOR, "70");
        CatalogTable tableWithOptions =
                CatalogTable.of(
                        catalogTable.getTableId(),
                        catalogTable.getTableSchema(),
                        options,
                        catalogTable.getPartitionKeys(),
                        catalogTable.getComment());

        String createTableSql =
                new PostgresCreateTableSqlBuilder(tableWithOptions, false)
                        .build(tableWithOptions.getTableId().toTablePath());

        Assertions.assertTrue(createTableSql.contains("WITH (fillfactor=70)"));
        Assertions.assertTrue(
                createTableSql.contains("TABLESPACE \"pg_default\""),
                "tablespace must not be rewritten by fieldIde; got: " + createTableSql);
        Assertions.assertFalse(createTableSql.contains("TABLESPACE \"PG_DEFAULT\""));
    }

    private CatalogTable catalogTable(boolean otherDB) {
        TableIdentifier tableIdentifier =
                TableIdentifier.of(
                        otherDB ? DatabaseIdentifier.MYSQL : DatabaseIdentifier.POSTGRESQL,
                        "public",
                        "test");
        List<Column> columns;
        if (otherDB) {
            columns =
                    Lists.newArrayList(
                            PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, ""),
                            PhysicalColumn.of("name", BasicType.STRING_TYPE, 0, false, null, ""),
                            PhysicalColumn.of("age", BasicType.INT_TYPE, 0, false, null, ""));
        } else {
            columns =
                    Lists.newArrayList(
                            PhysicalColumn.of(
                                    "id",
                                    BasicType.INT_TYPE,
                                    0,
                                    false,
                                    null,
                                    "",
                                    "int4",
                                    false,
                                    false,
                                    null,
                                    Collections.emptyMap(),
                                    null),
                            PhysicalColumn.of(
                                    "name",
                                    BasicType.STRING_TYPE,
                                    0,
                                    false,
                                    null,
                                    "",
                                    "text",
                                    false,
                                    false,
                                    null,
                                    Collections.emptyMap(),
                                    null),
                            PhysicalColumn.of(
                                    "age",
                                    BasicType.INT_TYPE,
                                    0,
                                    false,
                                    null,
                                    "",
                                    "int4",
                                    false,
                                    false,
                                    null,
                                    Collections.emptyMap(),
                                    null));
        }
        TableSchema tableSchema =
                TableSchema.builder()
                        .columns(columns)
                        .primaryKey(PrimaryKey.of("pk_id_name", Lists.newArrayList("id", "name")))
                        .constraintKey(
                                Lists.newArrayList(
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.UNIQUE_KEY,
                                                "unique_name",
                                                Lists.newArrayList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "name",
                                                                ConstraintKey.ColumnSortType.ASC))),
                                        ConstraintKey.of(
                                                ConstraintKey.ConstraintType.INDEX_KEY,
                                                "index_age",
                                                Lists.newArrayList(
                                                        ConstraintKey.ConstraintKeyColumn.of(
                                                                "age",
                                                                ConstraintKey.ColumnSortType
                                                                        .ASC)))))
                        .build();

        return CatalogTable.of(
                tableIdentifier,
                tableSchema,
                Collections.emptyMap(),
                Collections.emptyList(),
                "test table");
    }

    @Test
    public void testColumnSinkType() {
        PostgresCreateTableSqlBuilder sqlBuilder = mock(PostgresCreateTableSqlBuilder.class);

        Column column = mock(Column.class);
        when(column.getSinkType()).thenReturn("VARCHAR(10)");
        when(column.getDataType()).thenReturn((SeaTunnelDataType) BasicType.INT_TYPE);
        when(column.getName()).thenReturn("col1");
        when(sqlBuilder.buildColumnSql(column)).thenCallRealMethod();

        String result = sqlBuilder.buildColumnSql(column);

        Assertions.assertEquals("\"col1\" VARCHAR(10) NOT NULL", result);
    }
}
