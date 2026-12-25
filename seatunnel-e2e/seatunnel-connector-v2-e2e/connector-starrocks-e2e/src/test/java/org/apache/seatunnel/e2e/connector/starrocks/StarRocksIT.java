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

package org.apache.seatunnel.e2e.connector.starrocks;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.starrocks.catalog.StarRocksCatalog;
import org.apache.seatunnel.connectors.seatunnel.starrocks.catalog.StarRocksCatalogFactory;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.given;

@Slf4j
public class StarRocksIT extends TestSuiteBase implements TestResource {
    private static final String DOCKER_IMAGE = "seatunnelhub/starrocks-starter:2.2.1";
    private static final String DRIVER_CLASS = "com.mysql.cj.jdbc.Driver";
    private static final String HOST = "starrocks_e2e";
    private static final int SR_DOCKER_PORT = 9030;
    private static final String USERNAME = "root";
    private static final String PASSWORD = "";
    private static final String DATABASE = "test";
    private static final String URL = "jdbc:mysql://%s:%s";
    private static final String SOURCE_TABLE = "e2e_table_source";
    private static final String SOURCE_TABLE_3 = "e2e_table_source_3";
    private static final String SINK_TABLE = "e2e_table_sink";
    private static final String JSON_SINK_TABLE = "json_type_sink";
    private static final String JSON_CATALOG_TABLE = "json_catalog_source";
    private static final String TABLE_OPTIONS_SINK_TABLE = "sink_table_options";
    private static final String TABLE_OPTIONS_CONFIG_FILE =
            "/fake-to-starrocks-with-table-options.conf";
    private static final String COLUMN_STRING =
            "BIGINT_COL, LARGEINT_COL, SMALLINT_COL, TINYINT_COL, BOOLEAN_COL, DECIMAL_COL, DOUBLE_COL, FLOAT_COL, INT_COL, CHAR_COL, VARCHAR_11_COL, STRING_COL, DATETIME_COL, DATE_COL";

    private static final String DDL_SOURCE =
            "create table "
                    + DATABASE
                    + "."
                    + SOURCE_TABLE
                    + " (\n"
                    + "  BIGINT_COL     BIGINT,\n"
                    // add comment for test
                    + "  LARGEINT_COL   LARGEINT COMMENT '''N''-N',\n"
                    + "  SMALLINT_COL   SMALLINT COMMENT '\\N\\-N',\n"
                    + "  TINYINT_COL    TINYINT,\n"
                    + "  BOOLEAN_COL    BOOLEAN,\n"
                    + "  DECIMAL_COL    Decimal(12, 1),\n"
                    + "  DOUBLE_COL     DOUBLE,\n"
                    + "  FLOAT_COL      FLOAT,\n"
                    + "  INT_COL        INT,\n"
                    + "  CHAR_COL       CHAR,\n"
                    + "  VARCHAR_11_COL VARCHAR(11),\n"
                    + "  STRING_COL     STRING,\n"
                    + "  DATETIME_COL   DATETIME,\n"
                    + "  DATE_COL       DATE\n"
                    + ")ENGINE=OLAP\n"
                    + "DUPLICATE KEY(`BIGINT_COL`)\n"
                    + "DISTRIBUTED BY HASH(`BIGINT_COL`) BUCKETS 3\n"
                    + "PROPERTIES (\n"
                    + "\"replication_num\" = \"1\",\n"
                    + "\"in_memory\" = \"false\","
                    + "\"storage_format\" = \"DEFAULT\""
                    + ")";

    private static final String DDL_SOURCE_2 =
            "create table "
                    + DATABASE
                    + "."
                    + SOURCE_TABLE_3
                    + " (\n"
                    + "  BIGINT_COL     BIGINT,\n"
                    + "  LARGEINT_COL   LARGEINT,\n"
                    + "  SMALLINT_COL   SMALLINT,\n"
                    + "  TINYINT_COL    TINYINT,\n"
                    + "  BOOLEAN_COL    BOOLEAN,\n"
                    + "  DECIMAL_COL    Decimal(12, 1),\n"
                    + "  DOUBLE_COL     DOUBLE,\n"
                    + "  FLOAT_COL      FLOAT,\n"
                    + "  INT_COL        INT,\n"
                    + "  CHAR_COL       CHAR,\n"
                    + "  VARCHAR_11_COL VARCHAR(11),\n"
                    + "  STRING_COL     STRING,\n"
                    + "  DATETIME_COL   DATETIME,\n"
                    + "  DATE_COL       DATE\n"
                    + ")ENGINE=OLAP\n"
                    + "DUPLICATE KEY(`BIGINT_COL`)\n"
                    + "DISTRIBUTED BY HASH(`BIGINT_COL`) BUCKETS 3\n"
                    + "PROPERTIES (\n"
                    + "\"replication_num\" = \"1\",\n"
                    + "\"in_memory\" = \"false\","
                    + "\"storage_format\" = \"DEFAULT\""
                    + ")";

    private static final String DDL_FAKE_SINK_TABLE =
            "create table "
                    + DATABASE
                    + "."
                    + "fake_table_sink"
                    + " (\n"
                    + "  id     BIGINT,\n"
                    + "  c_string   STRING,\n"
                    + "  c_boolean    BOOLEAN,\n"
                    + "  c_tinyint    TINYINT,\n"
                    + "  c_int        INT,\n"
                    + "  c_bigint     BIGINT,\n"
                    + "  c_float      FLOAT,\n"
                    + "  c_double     DOUBLE,\n"
                    + "  c_decimal    Decimal(2, 1),\n"
                    + "  c_date       DATE\n"
                    + ")ENGINE=OLAP\n"
                    + "DUPLICATE KEY(`id`)\n"
                    + "DISTRIBUTED BY HASH(`id`) BUCKETS 1\n"
                    + "PROPERTIES (\n"
                    + "\"replication_num\" = \"1\",\n"
                    + "\"in_memory\" = \"false\","
                    + "\"storage_format\" = \"DEFAULT\""
                    + ")";

    private static final String INIT_DATA_SQL =
            "insert into "
                    + DATABASE
                    + "."
                    + SOURCE_TABLE
                    + " (\n"
                    + "  BIGINT_COL,\n"
                    + "  LARGEINT_COL,\n"
                    + "  SMALLINT_COL,\n"
                    + "  TINYINT_COL,\n"
                    + "  BOOLEAN_COL,\n"
                    + "  DECIMAL_COL,\n"
                    + "  DOUBLE_COL,\n"
                    + "  FLOAT_COL,\n"
                    + "  INT_COL,\n"
                    + "  CHAR_COL,\n"
                    + "  VARCHAR_11_COL,\n"
                    + "  STRING_COL,\n"
                    + "  DATETIME_COL,\n"
                    + "  DATE_COL\n"
                    + ")values(\n"
                    + "\t?,?,?,?,?,?,?,?,?,?,?,?,?,?\n"
                    + ")";

    private static final String INIT_DATA_SQL_2 =
            "insert into "
                    + DATABASE
                    + "."
                    + SOURCE_TABLE_3
                    + " (\n"
                    + "  BIGINT_COL,\n"
                    + "  LARGEINT_COL,\n"
                    + "  SMALLINT_COL,\n"
                    + "  TINYINT_COL,\n"
                    + "  BOOLEAN_COL,\n"
                    + "  DECIMAL_COL,\n"
                    + "  DOUBLE_COL,\n"
                    + "  FLOAT_COL,\n"
                    + "  INT_COL,\n"
                    + "  CHAR_COL,\n"
                    + "  VARCHAR_11_COL,\n"
                    + "  STRING_COL,\n"
                    + "  DATETIME_COL,\n"
                    + "  DATE_COL\n"
                    + ")values(\n"
                    + "\t?,?,?,?,?,?,?,?,?,?,?,?,?,?\n"
                    + ")";

    private Connection jdbcConnection;
    private GenericContainer<?> starRocksServer;
    private static final List<SeaTunnelRow> TEST_DATASET = generateTestDataSet();

    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(com.mysql.cj.jdbc.Driver.class)
                            .copyTo(
                                    container,
                                    "/tmp/seatunnel/plugins/Jdbc/lib",
                                    "mysql-connector-java.jar");

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        starRocksServer =
                new GenericContainer<>(DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(SR_DOCKER_PORT)
                        .withLogConsumer(new Slf4jLogConsumer(log));
        Startables.deepStart(Stream.of(starRocksServer)).join();
        log.info("StarRocks container started");
        // wait for starrocks fully start
        given().ignoreExceptions()
                .await()
                .atMost(360, TimeUnit.SECONDS)
                .untilAsserted(this::initializeJdbcConnection);
        initializeJdbcTable();
        batchInsertData(INIT_DATA_SQL);
        batchInsertData(INIT_DATA_SQL_2);
    }

    private static List<SeaTunnelRow> generateTestDataSet() {

        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                Long.valueOf(i),
                                Long.valueOf(1123456),
                                Short.parseShort("1"),
                                Byte.parseByte("1"),
                                Boolean.FALSE,
                                BigDecimal.valueOf(12345, 1),
                                Double.parseDouble("2222243.2222243"),
                                Float.parseFloat("22.17"),
                                Integer.parseInt("1"),
                                "a",
                                "VARCHAR_COL",
                                "STRING_COL",
                                "2022-08-13 17:35:59",
                                "2022-08-13"
                            });
            rows.add(row);
        }
        return rows;
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (jdbcConnection != null) {
            jdbcConnection.close();
        }
        if (starRocksServer != null) {
            starRocksServer.close();
        }
    }

    @TestTemplate
    public void testStarRocksSink(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/starrocks-thrift-to-starrocks-streamload.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
        try {
            assertHasData(SINK_TABLE);

            String sourceSql =
                    String.format(
                            "select * from %s.%s order by BIGINT_COL ", DATABASE, SOURCE_TABLE);
            String sinkSql =
                    String.format("select * from %s.%s order by BIGINT_COL ", DATABASE, SINK_TABLE);
            List<String> columnList =
                    Arrays.stream(COLUMN_STRING.split(","))
                            .map(String::trim)
                            .collect(Collectors.toList());
            Statement sourceStatement = jdbcConnection.createStatement();
            Statement sinkStatement = jdbcConnection.createStatement();
            ResultSet sourceResultSet = sourceStatement.executeQuery(sourceSql);
            ResultSet sinkResultSet = sinkStatement.executeQuery(sinkSql);
            Assertions.assertEquals(
                    sourceResultSet.getMetaData().getColumnCount(),
                    sinkResultSet.getMetaData().getColumnCount());
            log.info(container.getServerLogs());
            while (sourceResultSet.next()) {
                Assertions.assertTrue(
                        sinkResultSet.next(), "Missing sink row for StarRocks source row");
                for (String column : columnList) {
                    Object source = sourceResultSet.getObject(column);
                    Object sink = sinkResultSet.getObject(column);
                    if (!Objects.deepEquals(source, sink)) {
                        Assertions.assertEquals(String.valueOf(source), String.valueOf(sink));
                    }
                }
            }
            Assertions.assertFalse(sinkResultSet.next());
            clearSinkTable();
        } catch (Exception e) {
            throw new RuntimeException("get starRocks connection error", e);
        }
    }

    @TestTemplate
    public void testSinkWithCatalogTableNameOnly(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/fake-to-starrocks.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    /**
     * Verifies native JSON fields fail explicitly when StarRocks Stream Load uses CSV.
     *
     * <p>This protects the format contract from silently writing quoted JSON text. The sink rejects
     * the combination when it is created, so the diagnostic must name the table, the JSON column
     * and the format option instead of coming from the later serializer guard.
     */
    @TestTemplate
    public void testNativeJsonRejectsCsvStreamLoad(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/starrocks-json-csv-streamload-rejected.conf");
        Assertions.assertNotEquals(0, execResult.getExitCode(), execResult.getStderr());
        String failureOutput = execResult.getStderr() + container.getServerLogs();
        Assertions.assertTrue(
                failureOutput.contains(
                        "StarRocks sink table test.json_csv_rejected has native JSON column(s) [payload]"),
                failureOutput);
        Assertions.assertTrue(
                failureOutput.contains("starrocks.config.format = \"JSON\""), failureOutput);
    }

    /**
     * Verifies native JSON values through FakeSource, StarRocks JSON Stream Load, and JDBC reads.
     */
    @TestTemplate
    public void testNativeJsonStreamLoad(TestContainer container)
            throws IOException, InterruptedException, SQLException, JsonProcessingException {
        try {
            Container.ExecResult execResult = container.executeJob("/fake-json-to-starrocks.conf");
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
            assertJsonColumnsRoundTrip();
        } finally {
            dropTableIfExists(JSON_SINK_TABLE);
        }
    }

    @TestTemplate
    public void testTableOptionsSink(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        try {
            dropTableIfExists(TABLE_OPTIONS_SINK_TABLE);
            Container.ExecResult execResult = container.executeJob(TABLE_OPTIONS_CONFIG_FILE);
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
            assertTableOptionsSink();
        } finally {
            dropTableIfExists(TABLE_OPTIONS_SINK_TABLE);
        }
    }

    private void initializeJdbcConnection() throws SQLException, ClassNotFoundException {
        Class.forName(DRIVER_CLASS);
        jdbcConnection =
                DriverManager.getConnection(
                        String.format(
                                URL,
                                starRocksServer.getHost(),
                                starRocksServer.getMappedPort(SR_DOCKER_PORT)),
                        USERNAME,
                        PASSWORD);
    }

    private void initializeJdbcTable() {
        try (Statement statement = jdbcConnection.createStatement()) {
            // create databases
            statement.execute("create database test");
            // create source table
            statement.execute(DDL_SOURCE);
            statement.execute(DDL_SOURCE_2);
            // create sink table
            statement.execute(DDL_FAKE_SINK_TABLE);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing table failed!", e);
        }
    }

    private void batchInsertData(String initDataSQL) {
        List<SeaTunnelRow> rows = TEST_DATASET;
        try {
            jdbcConnection.setAutoCommit(false);
            try (PreparedStatement preparedStatement =
                    jdbcConnection.prepareStatement(initDataSQL)) {
                for (int i = 0; i < rows.size(); i++) {
                    for (int index = 0; index < rows.get(i).getFields().length; index++) {
                        preparedStatement.setObject(index + 1, rows.get(i).getFields()[index]);
                    }
                    preparedStatement.addBatch();
                }
                preparedStatement.executeBatch();
            }
            jdbcConnection.commit();
        } catch (Exception exception) {
            log.error(ExceptionUtils.getMessage(exception));
            throw new RuntimeException("get connection error", exception);
        }
    }

    private void assertHasData(String table) {
        String sql = String.format("select * from %s.%s limit 1", DATABASE, table);
        try (Statement statement = jdbcConnection.createStatement();
                ResultSet source = statement.executeQuery(sql)) {
            Assertions.assertTrue(source.next());
        } catch (Exception e) {
            throw new RuntimeException("test starrocks server image error", e);
        }
    }

    private void clearSinkTable() {
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute(String.format("TRUNCATE TABLE %s.%s", DATABASE, SINK_TABLE));
        } catch (SQLException e) {
            throw new RuntimeException("test starrocks server image error", e);
        }
    }

    private void assertTableOptionsSink() throws SQLException {
        try (Statement statement = jdbcConnection.createStatement()) {
            ResultSet createTableResult =
                    statement.executeQuery(
                            String.format(
                                    "SHOW CREATE TABLE %s.%s", DATABASE, TABLE_OPTIONS_SINK_TABLE));
            Assertions.assertTrue(createTableResult.next());
            String createTableSql = createTableResult.getString(2).toLowerCase();
            Assertions.assertTrue(
                    createTableSql.contains("\"storage_format\" = \"v2\""), createTableSql);

            ResultSet countResult =
                    statement.executeQuery(
                            String.format(
                                    "SELECT COUNT(*) FROM %s.%s",
                                    DATABASE, TABLE_OPTIONS_SINK_TABLE));
            Assertions.assertTrue(countResult.next());
            Assertions.assertEquals(100, countResult.getInt(1));
        }
    }

    private void dropTableIfExists(String table) {
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute(String.format("DROP TABLE IF EXISTS %s.%s", DATABASE, table));
        } catch (SQLException e) {
            throw new RuntimeException("Failed to drop table " + table, e);
        }
    }

    /** Verifies the native JSON value categories representable by StarRocks JSON Stream Load. */
    private void assertJsonColumnsRoundTrip() throws SQLException, JsonProcessingException {
        String sql =
                String.format(
                        "SELECT object_payload, array_payload, scalar_payload, json_null "
                                + "FROM %s.%s WHERE id = 1",
                        DATABASE, JSON_SINK_TABLE);
        try (Statement statement = jdbcConnection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            Assertions.assertTrue(resultSet.next());
            assertJsonEquals(
                    "{\"id\":1,\"nested\":[true,2]}", resultSet.getString("object_payload"));
            assertJsonEquals("[{\"id\":2},\"text\",false]", resultSet.getString("array_payload"));
            assertJsonEquals("7", resultSet.getString("scalar_payload"));
            Assertions.assertNull(resultSet.getString("json_null"));
            Assertions.assertFalse(resultSet.next());
        }
    }

    /**
     * Compares JSON structurally so formatting and object key order do not affect the assertion.
     */
    private void assertJsonEquals(String expected, String actual) throws JsonProcessingException {
        Assertions.assertNotNull(actual);
        JsonNode expectedNode = JsonUtils.stringToJsonNode(expected);
        JsonNode actualNode = JsonUtils.stringToJsonNode(actual);
        Assertions.assertEquals(expectedNode, actualNode);
    }

    /**
     * Verifies StarRocks native JSON metadata mapping without scanning JSON through the legacy
     * Thrift source used by the shared fixture.
     */
    private void assertJsonCatalogMapping(StarRocksCatalog starRocksCatalog) {
        TablePath tablePath = TablePath.of(DATABASE, JSON_CATALOG_TABLE);
        starRocksCatalog.dropTable(tablePath, true);
        try (Statement statement = jdbcConnection.createStatement()) {
            statement.execute(
                    String.format(
                            "CREATE TABLE %s.%s (id BIGINT, payload JSON) "
                                    + "ENGINE=OLAP DUPLICATE KEY(id) "
                                    + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                                    + "PROPERTIES (\"replication_num\" = \"1\")",
                            DATABASE, JSON_CATALOG_TABLE));
            CatalogTable catalogTable = starRocksCatalog.getTable(tablePath);
            Assertions.assertEquals(
                    BasicType.STRING_TYPE,
                    catalogTable.getTableSchema().getColumn("payload").getDataType());

            // The existing constructor above keeps the old mapping. Opt in via catalog options.
            Map<String, Object> options = new HashMap<>();
            options.put("username", USERNAME);
            options.put("password", PASSWORD);
            options.put(
                    "base-url",
                    String.format(
                            URL,
                            starRocksServer.getHost(),
                            starRocksServer.getMappedPort(SR_DOCKER_PORT)));
            options.put("handle_json_as_string", false);
            try (Catalog nativeCatalog =
                    new StarRocksCatalogFactory()
                            .createCatalog("StarRocks", ReadonlyConfig.fromMap(options))) {
                nativeCatalog.open();
                Assertions.assertEquals(
                        BasicType.JSON_TYPE,
                        nativeCatalog
                                .getTable(tablePath)
                                .getTableSchema()
                                .getColumn("payload")
                                .getDataType());
            }
        } catch (SQLException e) {
            throw new RuntimeException("Failed to verify StarRocks JSON catalog mapping", e);
        } finally {
            starRocksCatalog.dropTable(tablePath, true);
        }
    }

    @Test
    public void testCatalog() {
        TablePath tablePathStarRocksSource = TablePath.of("test", "e2e_table_source");
        TablePath tablePathStarRocksSink = TablePath.of("test", "e2e_table_source_2");
        StarRocksCatalog starRocksCatalog =
                new StarRocksCatalog(
                        "StarRocks",
                        "root",
                        PASSWORD,
                        String.format(
                                URL,
                                starRocksServer.getHost(),
                                starRocksServer.getMappedPort(SR_DOCKER_PORT)),
                        "CREATE TABLE IF NOT EXISTS `${database}`.`${table}` (\n ${rowtype_fields}\n ) ENGINE=OLAP \n  DUPLICATE KEY(`BIGINT_COL`) \n COMMENT '${comment}' \n DISTRIBUTED BY HASH (BIGINT_COL) BUCKETS 1 \n PROPERTIES (\n   \"replication_num\" = \"1\", \n  \"in_memory\" = \"false\" , \n  \"storage_format\" = \"DEFAULT\"  \n )");
        starRocksCatalog.open();

        String tmpDB = "test_tmp";
        if (!starRocksCatalog.databaseExists(tmpDB)) {
            starRocksCatalog.createDatabase(TablePath.of(tmpDB, "default"), true);
        }
        Assertions.assertTrue(starRocksCatalog.listDatabases().contains(tmpDB));
        assertJsonCatalogMapping(starRocksCatalog);

        CatalogTable catalogTable = starRocksCatalog.getTable(tablePathStarRocksSource);
        catalogTable =
                CatalogTable.of(
                        catalogTable.getTableId(),
                        catalogTable.getTableSchema(),
                        catalogTable.getOptions(),
                        catalogTable.getPartitionKeys(),
                        "test'1'");
        // sink tableExists ?
        starRocksCatalog.dropTable(tablePathStarRocksSink, true);
        boolean tableExistsBefore = starRocksCatalog.tableExists(tablePathStarRocksSink);
        Assertions.assertFalse(tableExistsBefore);
        // create table
        starRocksCatalog.createTable(tablePathStarRocksSink, catalogTable, true);
        boolean tableExistsAfter = starRocksCatalog.tableExists(tablePathStarRocksSink);
        Assertions.assertTrue(tableExistsAfter);
        // isExistsData ?
        boolean existsDataBefore = starRocksCatalog.isExistsData(tablePathStarRocksSink);
        Assertions.assertFalse(existsDataBefore);
        // insert one data
        String customSql =
                "insert into "
                        + DATABASE
                        + "."
                        + "e2e_table_source_2"
                        + " (\n"
                        + "  BIGINT_COL,\n"
                        + "  LARGEINT_COL,\n"
                        + "  SMALLINT_COL,\n"
                        + "  TINYINT_COL,\n"
                        + "  BOOLEAN_COL,\n"
                        + "  DECIMAL_COL,\n"
                        + "  DOUBLE_COL,\n"
                        + "  FLOAT_COL,\n"
                        + "  INT_COL,\n"
                        + "  CHAR_COL,\n"
                        + "  VARCHAR_11_COL,\n"
                        + "  STRING_COL,\n"
                        + "  DATETIME_COL,\n"
                        + "  DATE_COL\n"
                        + ")values(\n"
                        + "\t 999,12345,1,1,false,1.1,9.9,2.5,3,'A','ADC','ASEDF','2022-08-13 17:35:59','2022-08-13'\n"
                        + ")";
        starRocksCatalog.executeSql(tablePathStarRocksSink, customSql);
        boolean existsDataAfter = starRocksCatalog.isExistsData(tablePathStarRocksSink);
        Assertions.assertTrue(existsDataAfter);
        // truncateTable
        starRocksCatalog.truncateTable(tablePathStarRocksSink, true);
        Assertions.assertFalse(starRocksCatalog.isExistsData(tablePathStarRocksSink));
        // drop table
        starRocksCatalog.dropTable(tablePathStarRocksSink, true);
        Assertions.assertFalse(starRocksCatalog.tableExists(tablePathStarRocksSink));
        starRocksCatalog.close();
    }

    @TestTemplate
    public void testStarRocksReadRowCount(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult = container.executeJob("/starrocks-to-assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode());
    }

    @TestTemplate
    public void testStarRocksBooleanAsTinyInt(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        String sourceTable = DATABASE + ".e2e_boolean_as_tinyint_source";
        String sinkTable = DATABASE + ".e2e_boolean_as_tinyint_sink";
        try (Statement statement = jdbcConnection.createStatement()) {
            try {
                statement.execute(
                        "CREATE TABLE "
                                + sourceTable
                                + " (id INT, flag BOOLEAN) ENGINE=OLAP DUPLICATE KEY(id) "
                                + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                                + "PROPERTIES (\"replication_num\" = \"1\")");
                statement.execute(
                        "CREATE TABLE "
                                + sinkTable
                                + " (id INT, flag TINYINT) ENGINE=OLAP DUPLICATE KEY(id) "
                                + "DISTRIBUTED BY HASH(id) BUCKETS 1 "
                                + "PROPERTIES (\"replication_num\" = \"1\")");
                statement.execute(
                        "INSERT INTO " + sourceTable + " VALUES (1, false), (2, true), (3, null)");

                Container.ExecResult execResult =
                        container.executeJob("/starrocks-boolean-to-jdbc-tinyint.conf");
                Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
                try (ResultSet result =
                        statement.executeQuery(
                                "SELECT id, flag FROM " + sinkTable + " ORDER BY id")) {
                    Byte[] expectedValues = {(byte) 0, (byte) 1, null};
                    for (int i = 0; i < expectedValues.length; i++) {
                        Assertions.assertTrue(result.next());
                        Assertions.assertEquals(i + 1, result.getInt(1));
                        Byte actual = result.getByte(2);
                        if (result.wasNull()) {
                            actual = null;
                        }
                        Assertions.assertEquals(expectedValues[i], actual);
                    }
                    Assertions.assertFalse(result.next());
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + sourceTable);
                statement.execute("DROP TABLE IF EXISTS " + sinkTable);
            }
        }
    }

    @TestTemplate
    public void testStarRocksMultipleRead(TestContainer container)
            throws IOException, InterruptedException {
        Container.ExecResult execResult =
                container.executeJob("/starrocks-to-assert-with-multipletable.conf");
        System.out.println(execResult.getExitCode());
        Assertions.assertEquals(0, execResult.getExitCode());
    }
}
