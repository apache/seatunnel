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

import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.exception.CatalogException;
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
import java.util.List;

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
    void existenceCheckCoversTablesAndViews() {
        String sql =
                catalog().getTableWithConditionSql(TablePath.of("DAMENG", "SYSDBA", "V_ORDER"));
        Assertions.assertEquals(
                "SELECT OWNER, TABLE_NAME FROM ALL_TABLES"
                        + " where OWNER = 'SYSDBA' and TABLE_NAME = 'V_ORDER'"
                        + " UNION ALL SELECT OWNER, VIEW_NAME FROM ALL_VIEWS"
                        + " where OWNER = 'SYSDBA' and VIEW_NAME = 'V_ORDER'",
                sql);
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
        Connection connection = Mockito.mock(Connection.class);
        Mockito.when(connection.prepareStatement(Mockito.anyString()))
                .thenAnswer(
                        invocation -> {
                            String sql = invocation.getArgument(0);
                            boolean instanceProbe = sql.contains("v$database");
                            PreparedStatement statement = Mockito.mock(PreparedStatement.class);
                            if (instanceProbe ? databaseProbeDenied : schemaProbeDenied) {
                                Mockito.when(statement.executeQuery())
                                        .thenThrow(new SQLException("No privilege on " + sql));
                                return statement;
                            }
                            boolean rowExists = instanceProbe ? databaseRowExists : schemaRowExists;
                            ResultSet resultSet = Mockito.mock(ResultSet.class);
                            Mockito.when(resultSet.next()).thenReturn(rowExists);
                            Mockito.when(statement.executeQuery()).thenReturn(resultSet);
                            return statement;
                        });
        return new TestableDamengCatalog(connection);
    }

    /**
     * Records the probes {@code databaseExists} issues, so the database-then-schema order, the
     * short-circuit and the bound name are asserted without a Dameng instance.
     */
    private static class TestableDamengCatalog extends DamengCatalog {

        private final List<String> executedSql = new ArrayList<>();
        private final List<String> boundNames = new ArrayList<>();

        private TestableDamengCatalog(Connection connection) {
            super(
                    "dameng",
                    "SYSDBA",
                    "SYSDBA",
                    JdbcUrlUtil.getUrlInfo("jdbc:dm://localhost:5236"),
                    "SYSDBA",
                    "dm.jdbc.driver.DmDriver");
            connectionMap.put("jdbc:dm://localhost:5236", connection);
        }

        @Override
        boolean nameExists(String sql, String name) throws SQLException {
            executedSql.add(sql);
            boundNames.add(name);
            return super.nameExists(sql, name);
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
