/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.jdbc;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.utils.CatalogUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.saphana.SapHanaDialect;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.saphana.SapHanaTypeMapper;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.FieldNamedPreparedStatement;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.SneakyThrows;

import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;

public class JdbcHanaIT extends AbstractJdbcIT {
    private static final String HANA_IMAGE = "saplabs/hanaexpress:2.00.088.00.20251110.1";
    private static final String HANA_NETWORK_ALIASES = "e2e_saphana";
    private static final String DRIVER_CLASS = "com.sap.db.jdbc.Driver";
    private static final int HANA_PORT = 39017;
    private static final String HANA_URL = "jdbc:sap://" + HOST + ":%s";
    private static final String USERNAME = "SYSTEM";
    private static final String PASSWORD = "testPassword123";
    private static final String DATABASE = "TEST";
    private static final String SOURCE_TABLE = "ALLDATATYPES";
    // HANA creates its tenant database after the container process starts, which can exceed five
    // minutes on shared CI runners even though startup is still progressing normally.
    private static final Duration HANA_STARTUP_TIMEOUT = Duration.of(10, ChronoUnit.MINUTES);

    private static final List<String> CONFIG_FILE =
            Lists.newArrayList(
                    "/jdbc_sap_hana_source_and_sink.conf",
                    "/jdbc_sap_hana_test_view_and_synonym.conf");

    // TODO The current Docker image cannot handle the annotated type normally,
    //  but the corresponding type can be handled normally on the standard HANA service
    private static final String CREATE_SOURCE_SQL =
            "CREATE TABLE %s (\n"
                    + "INT_VALUE INT PRIMARY KEY, \n"
                    + "VARCHAR_VALUE VARCHAR, \n"
                    + "VARCHAR_VALUE_255 VARCHAR(255), \n"
                    + "NVARCHAR_VALUE NVARCHAR, \n"
                    + "NVARCHAR_VALUE_255 NVARCHAR(255), \n"
                    + "CHAR_VALUE CHAR, \n"
                    + "CHAR_VALUE_15 CHAR(15), \n"
                    + "TEXT_VALUE TEXT, \n"
                    + "BINTEXT_VALUE BINTEXT, \n"
                    //                + "DECIMAL_VALUE DECIMAL, \n"
                    + "DECIMAL_VALUE_10_2 DECIMAL(10, 2), \n"
                    //                + "SAMLL_DECIMAL_VALUE SMALLDECIMAL, \n"
                    + "TIMESTAMP_VALUE TIMESTAMP, \n"
                    + "SECOND_DATE_VALUE SECONDDATE,\n"
                    + "BOOLEAN_VALUE BOOLEAN, \n"
                    + "DATE_VALUE DATE, \n"
                    + "TIME_VALUE TIME, \n"
                    + "BIGINT_VALUE BIGINT, \n"
                    + "SMALLINT_VALUE SMALLINT, \n"
                    + "TINYINT_VALUE TINYINT, \n"
                    + "REAL_VALUE REAL, \n"
                    + "DOUBLE_VALUE DOUBLE, \n"
                    + "FLOAT_VALUE FLOAT, \n"
                    + "FLOAT_VALUE_10 FLOAT(10), \n"
                    //                + "BLOB_VALUE BLOB, \n"
                    + "CLOB_VALUE CLOB, \n"
                    + "NCLOB_VALUE NCLOB, \n"
                    //                + "BINARY_VALUE BINARY(16), \n"
                    //                + "VARBINARY_VALUE VARBINARY, \n"
                    //                + "VARBINARY_VALUE_256 VARBINARY(256), \n"
                    //                + "GEOMETRY_VALUE ST_GEOMETRY, \n"
                    //                + "GEOGRAPHY_VALUE ST_POINT, \n"
                    + "ALPHANUM_VALUE ALPHANUM, \n"
                    + "ALPHANUM_VALUE_20 ALPHANUM(20), \n"
                    + "SHORTTEXT_VALUE_255 SHORTTEXT(255) \n"
                    + ");";

    @Override
    JdbcCase getJdbcCase() {
        String jdbcUrl = String.format(HANA_URL, HANA_PORT);
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable(DATABASE, SOURCE_TABLE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(HANA_IMAGE)
                .networkAliases(HANA_NETWORK_ALIASES)
                .driverClass(DRIVER_CLASS)
                .host(HOST)
                .port(HANA_PORT)
                .localPort(HANA_PORT)
                .jdbcTemplate(HANA_URL)
                .jdbcUrl(jdbcUrl)
                .userName(USERNAME)
                .password(PASSWORD)
                .database(DATABASE)
                // HANA stores these test tables under schema TEST. Keep the test-side schema so
                // comparison and cleanup qualify the same schema, but keep the connector config on
                // database-only mode to avoid producing a TEST.TEST.table identifier in sink SQL.
                .schema(DATABASE)
                .sourceTable(SOURCE_TABLE)
                .sinkTable(SOURCE_TABLE + "_SINK")
                .createSql(CREATE_SOURCE_SQL)
                .configFile(CONFIG_FILE)
                .insertSql(insertSql)
                .useSaveModeCreateTable(true)
                .testData(testDataSet)
                .build();
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames =
                new String[] {
                    "INT_VALUE",
                    "VARCHAR_VALUE",
                    "VARCHAR_VALUE_255",
                    "NVARCHAR_VALUE",
                    "NVARCHAR_VALUE_255",
                    "CHAR_VALUE",
                    "CHAR_VALUE_15",
                    "TEXT_VALUE",
                    "BINTEXT_VALUE",
                    "DECIMAL_VALUE_10_2",
                    "TIMESTAMP_VALUE",
                    "SECOND_DATE_VALUE",
                    "BOOLEAN_VALUE",
                    "DATE_VALUE",
                    "TIME_VALUE",
                    "BIGINT_VALUE",
                    "SMALLINT_VALUE",
                    "TINYINT_VALUE",
                    "REAL_VALUE",
                    "DOUBLE_VALUE",
                    "FLOAT_VALUE",
                    "FLOAT_VALUE_10",
                    "CLOB_VALUE",
                    "NCLOB_VALUE",
                    "ALPHANUM_VALUE",
                    "ALPHANUM_VALUE_20",
                    "SHORTTEXT_VALUE_255"
                };
        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                i,
                                "v",
                                "varchar_value_255",
                                "n",
                                "nvarchar_value_255",
                                "c",
                                "char_10",
                                "text_value",
                                "bintext_value",
                                1.0,
                                Date.valueOf(LocalDate.now()),
                                Date.valueOf(LocalDate.now()),
                                true,
                                Date.valueOf(LocalDate.now()),
                                Date.valueOf(LocalDate.now()),
                                1L,
                                1,
                                1,
                                1.0,
                                1.0,
                                1.0,
                                1.0,
                                "clob_value",
                                "nclob_value",
                                "a",
                                "alphanum_value_20",
                                "shorttext_value_255"
                            });
            rows.add(row);
        }

        return Pair.of(fieldNames, rows);
    }

    public String quoteIdentifier(String field) {
        return "\"" + field + "\"";
    }

    @Override
    protected void createSchemaIfNeeded() {
        String sql = "CREATE SCHEMA " + DATABASE;
        try {
            connection.prepareStatement(sql).executeUpdate();
        } catch (Exception e) {
            throw new SeaTunnelRuntimeException(
                    JdbcITErrorCode.CREATE_TABLE_FAILED, "Fail to execute sql " + sql, e);
        }
    }

    protected void createNeededTables() {
        try (Statement statement = connection.createStatement()) {
            String createTemplate = jdbcCase.getCreateSql();

            String createSource =
                    String.format(
                            createTemplate,
                            buildTableInfoWithSchema(
                                    jdbcCase.getDatabase(),
                                    jdbcCase.getSchema(),
                                    jdbcCase.getSourceTable()));
            statement.execute(createSource);

            if (!jdbcCase.isUseSaveModeCreateTable()) {
                if (jdbcCase.getSinkCreateSql() != null) {
                    createTemplate = jdbcCase.getSinkCreateSql();
                }
                String createSink =
                        String.format(
                                createTemplate,
                                buildTableInfoWithSchema(
                                        jdbcCase.getDatabase(),
                                        jdbcCase.getSchema(),
                                        jdbcCase.getSinkTable()));
                statement.execute(createSink);
            }
            // create view and synonym
            String createViewSql =
                    "CREATE VIEW TEST.ALLDATATYPES_VIEW AS SELECT * FROM TEST.ALLDATATYPES;";
            String createSynonymSql =
                    "CREATE SYNONYM TEST.ALLDATATYPES_SYNONYM FOR TEST.ALLDATATYPES;";
            statement.execute(createViewSql);
            statement.execute(createSynonymSql);
            connection.commit();
        } catch (Exception exception) {
            log.error(ExceptionUtils.getMessage(exception));
            throw new SeaTunnelRuntimeException(JdbcITErrorCode.CREATE_TABLE_FAILED, exception);
        }
    }

    @Override
    GenericContainer<?> initContainer() {
        GenericContainer<?> container =
                new GenericContainer<>(HANA_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HANA_NETWORK_ALIASES)
                        .withCommand("--master-password", PASSWORD, "--agree-to-sap-license")
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(HANA_IMAGE)))
                        .waitingFor(
                                Wait.forLogMessage(".*Startup finished!.*", 1)
                                        .withStartupTimeout(HANA_STARTUP_TIMEOUT));
        container.addExposedPort(HANA_PORT);
        return container;
    }

    @SneakyThrows
    @Test
    public void testCatalog() {
        CatalogTable catalogTable =
                CatalogUtils.getCatalogTable(
                        connection, TablePath.of(SOURCE_TABLE), new SapHanaTypeMapper());
        List<String> columnNames = catalogTable.getTableSchema().getPrimaryKey().getColumnNames();
        Assertions.assertEquals(1, columnNames.size());
        Assertions.assertEquals(27, catalogTable.getTableSchema().getColumns().size());
        assertCharColumn(catalogTable, "CHAR_VALUE", 1L);
        assertCharColumn(catalogTable, "CHAR_VALUE_15", 15L);
    }

    @SneakyThrows
    @Test
    public void testCatalogWithQuery() {
        String query =
                String.format("SELECT * FROM %s", buildTableInfoWithSchema(DATABASE, SOURCE_TABLE));

        CatalogTable catalogTable =
                CatalogUtils.getCatalogTable(connection, query, new SapHanaTypeMapper());

        Assertions.assertNotNull(catalogTable.getTableSchema().getPrimaryKey());
        Assertions.assertEquals(
                1, catalogTable.getTableSchema().getPrimaryKey().getColumnNames().size());
        Assertions.assertEquals(27, catalogTable.getTableSchema().getColumns().size());
        assertCharColumn(catalogTable, "CHAR_VALUE", 1L);
        assertCharColumn(catalogTable, "CHAR_VALUE_15", 15L);
    }

    /**
     * Verifies real HANA CHAR metadata from both table and query discovery.
     *
     * <p>Checking the STRING type and declared byte width detects missing CHAR support or
     * accidental Unicode length expansion that a column-count assertion alone would miss.
     */
    private void assertCharColumn(CatalogTable catalogTable, String name, long expectedLength) {
        Column column =
                catalogTable.getTableSchema().getColumns().stream()
                        .filter(candidate -> name.equals(candidate.getName()))
                        .findFirst()
                        .orElseThrow(() -> new AssertionError("Missing HANA CHAR column " + name));
        Assertions.assertEquals(BasicType.STRING_TYPE, column.getDataType());
        Assertions.assertEquals(expectedLength, column.getColumnLength());
    }

    @Test
    void testAliasFreeMergeWithSchemaAndCompositeKey() throws Exception {
        SapHanaDialect dialect = new SapHanaDialect();
        String tableName = "MERGE_ALIAS_PAYLOAD";
        String table = dialect.tableIdentifier(DATABASE, tableName);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "PAYLOAD", BasicType.STRING_TYPE, 20L, true, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "PART", BasicType.INT_TYPE, 0L, false, null, null))
                        .column(PhysicalColumn.of("ID", BasicType.INT_TYPE, 0L, false, null, null))
                        .build();
        try (Statement ddl = connection.createStatement()) {
            ddl.execute(
                    "CREATE TABLE "
                            + table
                            + " (ID INT, PART INT, PAYLOAD NVARCHAR(20), "
                            + "KEEP_VALUE INT DEFAULT 7, PRIMARY KEY (ID, PART))");
            try {
                ddl.execute("INSERT INTO " + table + " VALUES (90, 90, 'keep', 9)");
                String merge =
                        dialect.getUpsertStatement(
                                        DATABASE,
                                        tableName,
                                        schema.getFieldNames(),
                                        new String[] {"ID", "PART"})
                                .get();
                try (PreparedStatement statement =
                        FieldNamedPreparedStatement.prepareStatement(
                                connection, merge, schema.getFieldNames())) {
                    for (String payload : new String[] {"old", "new", null, "", ""}) {
                        dialect.getRowConverter()
                                .toExternal(
                                        schema,
                                        null,
                                        new SeaTunnelRow(new Object[] {payload, 2, 1}),
                                        statement);
                        statement.executeUpdate();
                        try (ResultSet row =
                                ddl.executeQuery(
                                        "SELECT PAYLOAD, KEEP_VALUE FROM "
                                                + table
                                                + " WHERE ID = 1 AND PART = 2")) {
                            Assertions.assertTrue(row.next());
                            Assertions.assertEquals(payload, row.getString(1));
                            Assertions.assertEquals(7, row.getInt(2));
                            Assertions.assertFalse(row.next());
                        }
                    }
                }
                try (ResultSet row =
                        ddl.executeQuery(
                                "SELECT ID, PART, PAYLOAD, KEEP_VALUE FROM "
                                        + table
                                        + " ORDER BY ID")) {
                    Assertions.assertTrue(row.next());
                    Assertions.assertEquals(1, row.getInt(1));
                    Assertions.assertTrue(row.next());
                    Assertions.assertEquals(90, row.getInt(1));
                    Assertions.assertEquals(90, row.getInt(2));
                    Assertions.assertEquals("keep", row.getString(3));
                    Assertions.assertEquals(9, row.getInt(4));
                    Assertions.assertFalse(row.next());
                }
            } finally {
                ddl.execute("DROP TABLE " + table);
                connection.commit();
            }
        }
    }

    @Test
    void testAliasFreeMergeForSingleAndCompositeAllKeyTables() throws Exception {
        SapHanaDialect dialect = new SapHanaDialect();
        for (boolean composite : new boolean[] {false, true}) {
            String tableName = composite ? "MERGE_ALIAS_COMPOSITE" : "MERGE_ALIAS_SINGLE";
            String table = dialect.tableIdentifier(DATABASE, tableName);
            String[] fields = composite ? new String[] {"ID", "PART"} : new String[] {"ID"};
            try (Statement ddl = connection.createStatement()) {
                ddl.execute(
                        "CREATE TABLE "
                                + table
                                + (composite
                                        ? " (ID INT, PART INT, PRIMARY KEY (ID, PART))"
                                        : " (ID INT PRIMARY KEY)"));
                try {
                    String merge =
                            dialect.getUpsertStatement(DATABASE, tableName, fields, fields).get();
                    try (PreparedStatement statement =
                            FieldNamedPreparedStatement.prepareStatement(
                                    connection, merge, fields)) {
                        for (int value : new int[] {1, 2, 1}) {
                            statement.setInt(1, composite ? 1 : value);
                            if (composite) {
                                statement.setInt(2, value);
                            }
                            statement.executeUpdate();
                        }
                    }
                    try (ResultSet rows =
                            ddl.executeQuery(
                                    "SELECT * FROM "
                                            + table
                                            + " ORDER BY "
                                            + (composite ? "PART" : "ID"))) {
                        for (int value : new int[] {1, 2}) {
                            Assertions.assertTrue(rows.next());
                            Assertions.assertEquals(composite ? 1 : value, rows.getInt(1));
                            if (composite) {
                                Assertions.assertEquals(value, rows.getInt(2));
                            }
                        }
                        Assertions.assertFalse(rows.next());
                    }
                } finally {
                    ddl.execute("DROP TABLE " + table);
                    connection.commit();
                }
            }
        }
    }
}
