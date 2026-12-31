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

package org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.dm;

import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.SQLPreviewResult;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.catalog.exception.CatalogException;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

class DamengCatalogTest {

    /**
     * Metadata measured on DM V8 (0x7000c) for columns declared with length 10 or 100, on databases
     * initialized with each LENGTH_IN_CHAR / CHARSET combination. Every one of these columns
     * accepts exactly the declared number of characters, single-byte or Chinese.
     */
    @ParameterizedTest(name = "{0} {1} on LENGTH_IN_CHAR={2}, {3}")
    @CsvSource({
        // type, declared, LENGTH_IN_CHAR, charset, DATA_LENGTH, CHAR_LENGTH, SYSCOLUMNS.LENGTH$
        "NVARCHAR,  10,  0, GB18030, 20,  10,  10",
        "NVARCHAR2, 10,  0, GB18030, 20,  0,   10",
        "NVARCHAR,  100, 0, GB18030, 200, 100, 100",
        "NVARCHAR2, 100, 0, GB18030, 200, 0,   100",
        "NVARCHAR,  10,  1, GB18030, 20,  10,  10",
        "NVARCHAR2, 10,  1, GB18030, 20,  0,   10",
        "NVARCHAR,  10,  0, UTF-8,   40,  10,  10",
        "NVARCHAR2, 10,  0, UTF-8,   40,  0,   10",
        "NVARCHAR,  100, 0, UTF-8,   400, 100, 100",
        "NVARCHAR2, 100, 0, UTF-8,   400, 0,   100",
        "NVARCHAR,  10,  1, UTF-8,   40,  10,  10",
        "NVARCHAR2, 10,  1, UTF-8,   40,  0,   10",
    })
    void nationalCharLengthIsTheDeclaredLength(
            String type,
            long declared,
            int lengthInChar,
            String charset,
            long dataLength,
            long charLength,
            long sysColumnsLength) {
        Assertions.assertEquals(
                declared,
                DamengCatalog.nationalCharLength(type, dataLength, charLength, sysColumnsLength));
    }

    @Test
    void nationalCharLengthFallsBackWhenTheDeclaredLengthIsUnknown() {
        // NVARCHAR still has CHAR_LENGTH.
        Assertions.assertEquals(10, DamengCatalog.nationalCharLength("NVARCHAR", 20, 10, 0));
        // NVARCHAR2 has CHAR_LENGTH = 0: keep the byte count, which oversizes but never
        // truncates, instead of guessing a bytes-per-character ratio.
        Assertions.assertEquals(40, DamengCatalog.nationalCharLength("NVARCHAR2", 40, 0, 0));
        Assertions.assertEquals(10, DamengCatalog.nationalCharLength("nvarchar2", 20, 0, 10));
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
        // type, DATA_LENGTH, CHAR_LENGTH, SYSCOLUMNS.LENGTH$
        "CHAR,      10, 10, 10",
        "CHARACTER, 10, 10, 10",
        "VARCHAR,   10, 10, 10",
        "VARCHAR2,  10, 10, 10",
        "NCHAR,     10, 10, 10",
        // VARCHAR(10 CHAR) on GB18030: kept as DATA_LENGTH, as before this change.
        "VARCHAR,   20, 10, 10",
        "VARBINARY, 8,  0,  8",
    })
    void otherTypesKeepDataLength(
            String type, long dataLength, long charLength, long sysColumnsLength) {
        Assertions.assertEquals(
                dataLength,
                DamengCatalog.nationalCharLength(type, dataLength, charLength, sysColumnsLength));
    }

    @ParameterizedTest(name = "{0}({1}) with DATA_LENGTH {2}")
    @CsvSource({
        "NVARCHAR,  10, 20, 10",
        "NVARCHAR2, 10, 20, 0",
        "NVARCHAR,  10, 40, 10",
        "NVARCHAR2, 10, 40, 0",
    })
    void buildColumnReportsTheDeclaredNationalCharLength(
            String type, long declared, long dataLength, long charLength) throws SQLException {
        Column column = catalog().buildColumn(resultSet(type, dataLength, charLength, declared));
        Assertions.assertEquals(type + "(" + declared + ")", column.getSourceType());
        Assertions.assertEquals(declared * 4, column.getColumnLength());
    }

    @Test
    void buildColumnKeepsCharAndVarcharUnchanged() throws SQLException {
        Column varchar = catalog().buildColumn(resultSet("VARCHAR", 10, 10, 10));
        Assertions.assertEquals("VARCHAR2(10)", varchar.getSourceType());
        Assertions.assertEquals(40, varchar.getColumnLength());

        Column nchar = catalog().buildColumn(resultSet("NCHAR", 10, 10, 10));
        Assertions.assertEquals("NCHAR(10)", nchar.getSourceType());
        Assertions.assertEquals(40, nchar.getColumnLength());

        Column charColumn = catalog().buildColumn(resultSet("CHAR", 10, 10, 10));
        Assertions.assertEquals("CHAR(10)", charColumn.getSourceType());
        Assertions.assertEquals(40, charColumn.getColumnLength());
    }

    @Test
    void tableExistsBindsTheSchemaAndTableAndCoversTablesAndViews() throws SQLException {
        TestableDamengCatalog catalog = new TestableDamengCatalog(false, false, false, false, true);

        Assertions.assertTrue(catalog.tableExists(TablePath.of("DAMENG", "SYSDBA", "V_ORDER")));

        Assertions.assertEquals(
                Collections.singletonList(
                        "SELECT OWNER, TABLE_NAME FROM ALL_TABLES WHERE OWNER = ? AND TABLE_NAME = ?"
                                + " UNION ALL SELECT OWNER, VIEW_NAME FROM ALL_VIEWS"
                                + " WHERE OWNER = ? AND VIEW_NAME = ?"),
                catalog.executedSql);
        Assertions.assertEquals(
                Arrays.asList("SYSDBA", "V_ORDER", "SYSDBA", "V_ORDER"), catalog.boundNames);
        catalog.executedSql.forEach(
                sql -> {
                    Assertions.assertFalse(sql.contains("SYSDBA"));
                    Assertions.assertFalse(sql.contains("V_ORDER"));
                });
    }

    /**
     * The generated-SQL sink leaves the schema null when {@code table} is not dotted, while the
     * write path quotes {@code database} as the schema. The catalog must resolve the table in the
     * configured schema, not probe {@code OWNER = 'null'} or create it in the current schema.
     */
    @Test
    void tableExistsFillsABlankSchemaFromTheDatabaseName() throws SQLException {
        TestableDamengCatalog catalog = new TestableDamengCatalog(false, false, false, false, true);

        Assertions.assertTrue(catalog.tableExists(TablePath.of("MYDB", null, "T")));

        Assertions.assertEquals(Arrays.asList("MYDB", "T", "MYDB", "T"), catalog.boundNames);
    }

    @Test
    void tableExistsKeepsAnExplicitSchema() throws SQLException {
        TestableDamengCatalog catalog = new TestableDamengCatalog(false, false, false, false, true);

        Assertions.assertTrue(catalog.tableExists(TablePath.of("DAMENG", "OTHER", "T")));

        Assertions.assertEquals(Arrays.asList("OTHER", "T", "OTHER", "T"), catalog.boundNames);
    }

    @Test
    void tableExistsBindsANameContainingAQuote() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, false);

        Assertions.assertFalse(catalog.tableExists(TablePath.of("MYDB", null, "O'HARA")));

        Assertions.assertEquals(
                Arrays.asList("MYDB", "O'HARA", "MYDB", "O'HARA"), catalog.boundNames);
        catalog.executedSql.forEach(sql -> Assertions.assertFalse(sql.contains("O'HARA")));
    }

    @Test
    void createTableQualifiesTheTableWithTheDatabaseNameWhenTheSchemaIsBlank() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, true);

        catalog.createTable(TablePath.of("MYDB", null, "T"), catalogTable(), true, false);

        String ddl = catalog.executedSql.get(catalog.executedSql.size() - 1);
        Assertions.assertTrue(ddl.contains("CREATE TABLE \"MYDB\".\"T\""), ddl);
    }

    @Test
    void createTableKeepsAnExplicitSchema() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, true);

        catalog.createTable(TablePath.of("MYDB", "OTHER", "T"), catalogTable(), true, false);

        String ddl = catalog.executedSql.get(catalog.executedSql.size() - 1);
        Assertions.assertTrue(ddl.contains("CREATE TABLE \"OTHER\".\"T\""), ddl);
    }

    @Test
    void previewActionRendersTheSchemaQualifiedDdl() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, true);

        SQLPreviewResult preview =
                (SQLPreviewResult)
                        catalog.previewAction(
                                Catalog.ActionType.CREATE_TABLE,
                                TablePath.of("MYDB", null, "T"),
                                Optional.of(catalogTable()));

        Assertions.assertTrue(preview.getSql().contains("CREATE TABLE \"MYDB\".\"T\""));
    }

    @Test
    void dropTableAndTruncateTableUseTheDatabaseNameAsTheSchema() throws SQLException {
        TestableDamengCatalog catalog = new TestableDamengCatalog(false, false, false, false, true);

        catalog.dropTable(TablePath.of("MYDB", null, "T"), true);
        catalog.truncateTable(TablePath.of("MYDB", null, "T"), true);

        Assertions.assertTrue(
                catalog.executedSql.contains("DROP TABLE \"MYDB\".\"T\""),
                catalog.executedSql.toString());
        Assertions.assertTrue(
                catalog.executedSql.contains("TRUNCATE TABLE \"MYDB\".\"T\""),
                catalog.executedSql.toString());
    }

    @Test
    void isExistsDataUsesTheDatabaseNameAsTheSchema() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, false);

        Assertions.assertFalse(catalog.isExistsData(TablePath.of("MYDB", null, "T")));

        Assertions.assertTrue(
                catalog.executedSql.contains("select * from \"MYDB\".\"T\" LIMIT 1"),
                catalog.executedSql.toString());
    }

    @Test
    void columnMetadataProbeBindsTheSchemaAndTableNames() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, false);

        catalog.buildColumnsReturnTablaSchemaBuilder(
                TablePath.of("MYDB", "MYDB", "T"), catalog.connection);

        Assertions.assertEquals(1, catalog.executedSql.size());
        String sql = catalog.executedSql.get(0);
        Assertions.assertTrue(sql.contains("WHERE COLUMNS.OWNER = ?"), sql);
        Assertions.assertTrue(sql.contains("AND COLUMNS.TABLE_NAME = ?"), sql);
        Assertions.assertFalse(sql.contains("MYDB"));
        Assertions.assertFalse(sql.contains("'T'"));
        Assertions.assertEquals(Arrays.asList("MYDB", "T"), catalog.boundNames);
    }

    /**
     * The JDBC sink resolves the configured {@code database} option into {@code
     * TablePath.databaseName} while {@code DmdbDialect.tableIdentifier(database, table)} quotes it
     * as a schema, so a schema name reaches {@code databaseExists}. A {@code v$database}-only check
     * reported it as missing and routed it into {@code createDatabase()}, which throws {@code
     * UnsupportedOperationException} because a Dameng instance cannot create a database.
     */
    @Test
    void databaseExistsAcceptsTheInstanceDatabaseNameWithoutQueryingSchemas() throws SQLException {
        TestableDamengCatalog catalog = catalog(true, true);

        Assertions.assertTrue(catalog.databaseExists("DAMENG"));

        Assertions.assertEquals(
                Collections.singletonList("SELECT name FROM v$database WHERE name = ?"),
                catalog.executedSql);
        Assertions.assertEquals(Collections.singletonList("DAMENG"), catalog.boundNames);
    }

    @Test
    void databaseExistsFallsBackToTheSchemaForANameMissingFromV$database() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, true);

        Assertions.assertTrue(catalog.databaseExists("MYDB"));

        Assertions.assertEquals(
                Arrays.asList(
                        "SELECT name FROM v$database WHERE name = ?",
                        "SELECT OBJECT_NAME FROM ALL_OBJECTS WHERE OBJECT_TYPE = 'SCH'"
                                + " AND OBJECT_NAME = ?"),
                catalog.executedSql);
        // The name is bound, never concatenated into the statement.
        Assertions.assertEquals(Arrays.asList("MYDB", "MYDB"), catalog.boundNames);
        catalog.executedSql.forEach(sql -> Assertions.assertFalse(sql.contains("MYDB")));
    }

    @Test
    void databaseExistsRejectsAnUnknownName() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, false);

        Assertions.assertFalse(catalog.databaseExists("NO_SUCH_NAME"));
    }

    @Test
    void databaseExistsFallsBackToTheSchemaWhenTheInstanceProbeIsDenied() throws SQLException {
        // A schema owner allowed to create the table but denied the dynamic view.
        TestableDamengCatalog catalog = catalog(false, true, true, false);

        Assertions.assertTrue(catalog.databaseExists("MYDB"));

        Assertions.assertEquals(
                Arrays.asList(
                        "SELECT name FROM v$database WHERE name = ?",
                        "SELECT OBJECT_NAME FROM ALL_OBJECTS WHERE OBJECT_TYPE = 'SCH'"
                                + " AND OBJECT_NAME = ?"),
                catalog.executedSql);
        Assertions.assertEquals(Arrays.asList("MYDB", "MYDB"), catalog.boundNames);
    }

    @Test
    void databaseExistsReportsBothProbesWhenNeitherIsPermitted() throws SQLException {
        TestableDamengCatalog catalog = catalog(false, false, true, true);

        CatalogException exception =
                Assertions.assertThrows(
                        CatalogException.class, () -> catalog.databaseExists("MYDB"));

        Assertions.assertEquals(1, exception.getCause().getSuppressed().length);
        Assertions.assertInstanceOf(SQLException.class, exception.getCause().getSuppressed()[0]);
    }

    @Test
    void databaseExistsRejectsABlankNameWithoutQuerying() throws SQLException {
        TestableDamengCatalog catalog = catalog(true, true);

        Assertions.assertFalse(catalog.databaseExists(" "));
        Assertions.assertTrue(catalog.executedSql.isEmpty());
    }

    private static TestableDamengCatalog catalog(boolean databaseRowExists, boolean schemaRowExists)
            throws SQLException {
        return catalog(databaseRowExists, schemaRowExists, false, false);
    }

    /**
     * A denied probe answers with an {@link SQLException} instead of a result, so the fallback
     * between the instance database and the schema can be exercised without a restricted instance.
     */
    private static TestableDamengCatalog catalog(
            boolean databaseRowExists,
            boolean schemaRowExists,
            boolean databaseProbeDenied,
            boolean schemaProbeDenied)
            throws SQLException {
        return new TestableDamengCatalog(
                databaseRowExists, schemaRowExists, databaseProbeDenied, schemaProbeDenied, false);
    }

    private static CatalogTable catalogTable() {
        return CatalogTable.of(
                TableIdentifier.of("dameng", TablePath.of("MYDB", null, "T")),
                TableSchema.builder()
                        .column(PhysicalColumn.of("ID", BasicType.INT_TYPE, 0L, true, null, null))
                        .build(),
                new HashMap<>(),
                new ArrayList<>(),
                null);
    }

    /**
     * Records every statement the catalog prepares and every name it binds, so probe order,
     * short-circuits, bound values and the rendered DDL are asserted without a Dameng instance.
     * {@code defaultSchema} is null, matching the production catalog that {@code
     * JdbcCatalogUtils.extractCatalogConfig} builds.
     */
    private static class TestableDamengCatalog extends DamengCatalog {

        private final List<String> executedSql = new ArrayList<>();
        private final List<String> boundNames = new ArrayList<>();
        private final Connection connection;

        private TestableDamengCatalog(
                boolean databaseRowExists,
                boolean schemaRowExists,
                boolean databaseProbeDenied,
                boolean schemaProbeDenied,
                boolean tableRowExists)
                throws SQLException {
            super(
                    "dameng",
                    "SYSDBA",
                    "SYSDBA",
                    JdbcUrlUtil.getUrlInfo("jdbc:dm://localhost:5236"),
                    null,
                    "dm.jdbc.driver.DmDriver");
            connection = Mockito.mock(Connection.class);
            Mockito.when(connection.prepareStatement(Mockito.anyString()))
                    .thenAnswer(
                            invocation -> {
                                String sql = invocation.getArgument(0);
                                executedSql.add(sql);
                                PreparedStatement statement = Mockito.mock(PreparedStatement.class);
                                Mockito.doAnswer(
                                                set -> {
                                                    boundNames.add(set.getArgument(1));
                                                    return null;
                                                })
                                        .when(statement)
                                        .setString(
                                                Mockito.anyInt(), Mockito.nullable(String.class));
                                boolean instanceProbe = sql.contains("v$database");
                                boolean schemaProbe = sql.contains("ALL_OBJECTS");
                                if ((instanceProbe && databaseProbeDenied)
                                        || (schemaProbe && schemaProbeDenied)) {
                                    Mockito.when(statement.executeQuery())
                                            .thenThrow(new SQLException("No privilege on " + sql));
                                    return statement;
                                }
                                boolean rowExists =
                                        instanceProbe
                                                ? databaseRowExists
                                                : schemaProbe
                                                        ? schemaRowExists
                                                        : sql.contains("ALL_TABLES")
                                                                && tableRowExists;
                                ResultSet resultSet = Mockito.mock(ResultSet.class);
                                Mockito.when(resultSet.next()).thenReturn(rowExists);
                                Mockito.when(statement.executeQuery()).thenReturn(resultSet);
                                return statement;
                            });
            connectionMap.put("jdbc:dm://localhost:5236", connection);
        }
    }

    private static DamengCatalog catalog() {
        return new DamengCatalog(
                "dameng",
                "SYSDBA",
                "SYSDBA",
                JdbcUrlUtil.getUrlInfo("jdbc:dm://localhost:5236"),
                "SYSDBA",
                "dm.jdbc.driver.DmDriver");
    }

    private static ResultSet resultSet(
            String type, long dataLength, long charLength, long declaredLength)
            throws SQLException {
        ResultSet resultSet = Mockito.mock(ResultSet.class);
        Mockito.when(resultSet.getString("COLUMN_NAME")).thenReturn("C");
        Mockito.when(resultSet.getString("DATA_TYPE")).thenReturn(type);
        Mockito.when(resultSet.getLong("DATA_LENGTH")).thenReturn(dataLength);
        Mockito.when(resultSet.getLong("CHAR_LENGTH")).thenReturn(charLength);
        Mockito.when(resultSet.getLong("DECLARED_LENGTH")).thenReturn(declaredLength);
        Mockito.when(resultSet.getString("NULLABLE")).thenReturn("Y");
        return resultSet;
    }
}
