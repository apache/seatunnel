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
import org.apache.seatunnel.shade.com.zaxxer.hikari.pool.HikariProxyConnection;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.DefaultSinkWriterContext;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.converter.BasicTypeDefine;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.mysql.MySqlCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.mysql.MysqlCreateTableSqlBuilder;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcConnectionConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.exception.JdbcConnectorException;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.JdbcOutputFormat;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.JdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.connection.SimpleJdbcConnectionProvider;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.DatabaseIdentifier;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.duckdb.DuckDBTypeConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql.MySqlTypeConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.mysql.MysqlJdbcRowConverter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.BufferedBatchStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.internal.executor.SimpleBatchStatementExecutor;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcMultiTableResourceManager;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcSink;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.jdbc.sink.JdbcSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.ChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.DynamicChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSource;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceSplitEnumerator;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceTable;
import org.apache.seatunnel.connectors.seatunnel.jdbc.state.JdbcSourceState;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcCatalogUtils;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import com.mysql.cj.jdbc.ConnectionImpl;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.given;

public class JdbcMysqlIT extends AbstractJdbcIT {

    private static final String MYSQL_IMAGE = "mysql:8.0.43";
    private static final String MYSQL_CONTAINER_HOST = "mysql-e2e";
    private static final String MYSQL_DATABASE = "seatunnel";
    private static final String MYSQL_SOURCE = "source";
    private static final String MYSQL_SINK = "sink";
    private static final String CATALOG_DATABASE = "catalog_database";

    private static final String MYSQL_USERNAME = "root";
    private static final String MYSQL_PASSWORD = "Abc!@#135_seatunnel";
    private static final int MYSQL_PORT = 3306;
    private static final String MYSQL_URL = "jdbc:mysql://" + HOST + ":%s/%s?useSSL=false";
    private static final String URL = "jdbc:mysql://%s:%s/seatunnel";

    private static final String SQL = "select * from seatunnel.source";

    private static final String DRIVER_CLASS = "com.mysql.cj.jdbc.Driver";

    private static final List<String> CONFIG_FILE =
            Lists.newArrayList(
                    "/jdbc_mysql_source_and_sink.conf",
                    "/jdbc_goldendb_mysql_protocol_source_and_sink.conf",
                    "/jdbc_mysql_source_and_sink_parallel.conf",
                    "/jdbc_mysql_source_and_sink_parallel_upper_lower.conf",
                    "/jdbc_mysql_source_and_sink.sql",
                    "/jdbc_mysql_source_and_sink_parallel.sql");
    private static final String CANCEL_CONFIG_FILE = "/jdbc_mysql_source_cancel.conf";
    private static final String CANCEL_QUERY_MARKER = "seatunnel-jdbc-cancel-e2e";
    private static final String CREATE_SQL =
            "CREATE TABLE IF NOT EXISTS %s\n"
                    + "(\n"
                    + "    `c-bit_1`                bit(1)                DEFAULT NULL,\n"
                    + "    `c_bit_8`                bit(8)                DEFAULT NULL,\n"
                    + "    `c_bit_16`               bit(16)               DEFAULT NULL,\n"
                    + "    `c_bit_32`               bit(32)               DEFAULT NULL,\n"
                    + "    `c_bit_64`               bit(64)               DEFAULT NULL,\n"
                    + "    `c_tinyint_1`              tinyint(1)            DEFAULT NULL,\n"
                    + "    `c_tinyint`              tinyint(4)            DEFAULT NULL,\n"
                    + "    `c_tinyint_unsigned`     tinyint(3) unsigned   DEFAULT NULL,\n"
                    + "    `c_smallint`             smallint(6)           DEFAULT NULL,\n"
                    + "    `c_smallint_unsigned`    smallint(5) unsigned  DEFAULT NULL,\n"
                    + "    `c_mediumint`            mediumint(9)          DEFAULT NULL,\n"
                    + "    `c_mediumint_unsigned`   mediumint(8) unsigned DEFAULT NULL,\n"
                    + "    `c_int`                  int(11)               DEFAULT NULL,\n"
                    + "    `c_integer`              int(11)               DEFAULT NULL,\n"
                    + "    `c_bigint`               bigint(20)            DEFAULT NULL,\n"
                    + "    `c_bigint_unsigned`      bigint(20) unsigned   DEFAULT NULL,\n"
                    + "    `c_decimal`              decimal(20, 0)        DEFAULT NULL,\n"
                    + "    `c_decimal_unsigned`     decimal(38, 18)       DEFAULT NULL,\n"
                    + "    `c_float`                float                 DEFAULT NULL,\n"
                    + "    `c_float_unsigned`       float unsigned        DEFAULT NULL,\n"
                    + "    `c_double`               double                DEFAULT NULL,\n"
                    + "    `c_double_unsigned`      double unsigned       DEFAULT NULL,\n"
                    + "    `c_char`                 char(1)               DEFAULT NULL,\n"
                    + "    `c_tinytext`             tinytext,\n"
                    + "    `c_mediumtext`           mediumtext,\n"
                    + "    `c_text`                 text,\n"
                    + "    `c_varchar`              varchar(255)          DEFAULT NULL,\n"
                    + "    `c_json`                 json                  DEFAULT NULL,\n"
                    + "    `c_longtext`             longtext,\n"
                    + "    `c_date`                 date                  DEFAULT NULL,\n"
                    + "    `c_datetime`             datetime              DEFAULT NULL,\n"
                    + "    `c_time`                 time                  DEFAULT NULL,\n"
                    + "    `c_timestamp`            timestamp NULL        DEFAULT NULL,\n"
                    + "    `c_tinyblob`             tinyblob,\n"
                    + "    `c_mediumblob`           mediumblob,\n"
                    + "    `c_blob`                 blob,\n"
                    + "    `c_longblob`             longblob,\n"
                    + "    `c_varbinary`            varbinary(255)        DEFAULT NULL,\n"
                    + "    `c_binary`               binary(1)             DEFAULT NULL,\n"
                    + "    `c_year`                 year(4)               DEFAULT NULL,\n"
                    + "    `c_int_unsigned`         int(10) unsigned      DEFAULT NULL,\n"
                    + "    `c_integer_unsigned`     int(10) unsigned      DEFAULT NULL,\n"
                    + "    `c_bigint_30`            BIGINT(40)  unsigned  DEFAULT NULL,\n"
                    + "    `c_decimal_unsigned_30`  DECIMAL(30) unsigned  DEFAULT NULL,\n"
                    + "    `c_decimal_30`           DECIMAL(30)           DEFAULT NULL,\n"
                    + "    UNIQUE (c_bigint_30)\n"
                    + ");";

    @Override
    JdbcCase getJdbcCase() {
        Map<String, String> containerEnv = new HashMap<>();
        String jdbcUrl = String.format(MYSQL_URL, MYSQL_PORT, MYSQL_DATABASE);
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable(MYSQL_DATABASE, MYSQL_SOURCE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(MYSQL_IMAGE)
                .networkAliases(MYSQL_CONTAINER_HOST)
                .containerEnv(containerEnv)
                .driverClass(DRIVER_CLASS)
                .host(HOST)
                .port(MYSQL_PORT)
                .localPort(MYSQL_PORT)
                .jdbcTemplate(MYSQL_URL)
                .jdbcUrl(jdbcUrl)
                .userName(MYSQL_USERNAME)
                .password(MYSQL_PASSWORD)
                .database(MYSQL_DATABASE)
                .sourceTable(MYSQL_SOURCE)
                .sinkTable(MYSQL_SINK)
                .createSql(CREATE_SQL)
                .configFile(CONFIG_FILE)
                .insertSql(insertSql)
                .testData(testDataSet)
                .catalogDatabase(CATALOG_DATABASE)
                .catalogTable(MYSQL_SINK)
                .tablePathFullName(MYSQL_DATABASE + "." + MYSQL_SOURCE)
                .build();
    }

    @Override
    protected void checkResult(
            String executeKey, TestContainer container, Container.ExecResult execResult) {
        String[] fieldNames =
                new String[] {
                    "c-bit_1",
                    "c_bit_8",
                    "c_bit_16",
                    "c_bit_32",
                    "c_bit_64",
                    "c_tinyint_1",
                    "c_tinyint",
                    "c_tinyint_unsigned",
                    "c_smallint",
                    "c_smallint_unsigned",
                    "c_mediumint",
                    "c_mediumint_unsigned",
                    "c_int",
                    "c_integer",
                    "c_year",
                    "c_int_unsigned",
                    "c_integer_unsigned",
                    "c_bigint",
                    "c_bigint_unsigned",
                    "c_decimal",
                    "c_decimal_unsigned",
                    "c_float",
                    "c_float_unsigned",
                    "c_double",
                    "c_double_unsigned",
                    "c_char",
                    "c_tinytext",
                    "c_mediumtext",
                    "c_text",
                    "c_varchar",
                    "c_json",
                    "c_longtext",
                    "c_date",
                    "c_datetime",
                    "c_time",
                    "c_timestamp",
                    "c_tinyblob",
                    "c_mediumblob",
                    "c_blob",
                    "c_longblob",
                    "c_varbinary",
                    "c_binary",
                    "c_bigint_30",
                    "c_decimal_unsigned_30",
                    "c_decimal_30",
                };
        defaultCompare(executeKey, fieldNames, "c_bigint_30");
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames =
                new String[] {
                    "c-bit_1",
                    "c_bit_8",
                    "c_bit_16",
                    "c_bit_32",
                    "c_bit_64",
                    "c_tinyint_1",
                    "c_tinyint",
                    "c_tinyint_unsigned",
                    "c_smallint",
                    "c_smallint_unsigned",
                    "c_mediumint",
                    "c_mediumint_unsigned",
                    "c_int",
                    "c_integer",
                    "c_year",
                    "c_int_unsigned",
                    "c_integer_unsigned",
                    "c_bigint",
                    "c_bigint_unsigned",
                    "c_decimal",
                    "c_decimal_unsigned",
                    "c_float",
                    "c_float_unsigned",
                    "c_double",
                    "c_double_unsigned",
                    "c_char",
                    "c_tinytext",
                    "c_mediumtext",
                    "c_text",
                    "c_varchar",
                    "c_json",
                    "c_longtext",
                    "c_date",
                    "c_datetime",
                    "c_time",
                    "c_timestamp",
                    "c_tinyblob",
                    "c_mediumblob",
                    "c_blob",
                    "c_longblob",
                    "c_varbinary",
                    "c_binary",
                    "c_bigint_30",
                    "c_decimal_unsigned_30",
                    "c_decimal_30",
                };

        List<SeaTunnelRow> rows = new ArrayList<>();
        BigDecimal bigintValue = new BigDecimal("2844674407371055000");
        BigDecimal decimalValue = new BigDecimal("999999999999999999999999999899");
        for (int i = 0; i < 100; i++) {
            byte byteArr = Integer.valueOf(i).byteValue();
            SeaTunnelRow row;
            if (i == 99) {
                row =
                        new SeaTunnelRow(
                                new Object[] {
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    // https://github.com/apache/seatunnel/issues/5559 this value
                                    // cannot set null, this null
                                    // value column's row will be lost in
                                    // jdbc_mysql_source_and_sink_parallel.conf,jdbc_mysql_source_and_sink_parallel_upper_lower.conf.
                                    bigintValue.add(BigDecimal.valueOf(i)),
                                    decimalValue.add(BigDecimal.valueOf(i)),
                                    null,
                                });
            } else {
                row =
                        new SeaTunnelRow(
                                new Object[] {
                                    i % 2 == 0 ? (byte) 1 : (byte) 0,
                                    new byte[] {byteArr},
                                    new byte[] {byteArr, byteArr},
                                    new byte[] {byteArr, byteArr, byteArr, byteArr},
                                    new byte[] {
                                        byteArr, byteArr, byteArr, byteArr, byteArr, byteArr,
                                        byteArr, byteArr
                                    },
                                    i % 2 == 0 ? Boolean.TRUE : Boolean.FALSE,
                                    i,
                                    i,
                                    i,
                                    i,
                                    i,
                                    i,
                                    i,
                                    i,
                                    i,
                                    Long.parseLong("1"),
                                    Long.parseLong("1"),
                                    Long.parseLong("1"),
                                    BigDecimal.valueOf(i, 0),
                                    BigDecimal.valueOf(i, 18),
                                    BigDecimal.valueOf(i, 18),
                                    Float.parseFloat("1.1"),
                                    Float.parseFloat("1.1"),
                                    Double.parseDouble("1.1"),
                                    Double.parseDouble("1.1"),
                                    "f",
                                    String.format("f1_%s", i),
                                    String.format("f1_%s", i),
                                    String.format("f1_%s", i),
                                    String.format("f1_%s", i),
                                    String.format("{\"aa\":\"bb_%s\"}", i),
                                    String.format("f1_%s", i),
                                    Date.valueOf(LocalDate.now()),
                                    Timestamp.valueOf(LocalDateTime.now()),
                                    Time.valueOf(LocalTime.now()),
                                    new Timestamp(System.currentTimeMillis()),
                                    "test".getBytes(),
                                    "test".getBytes(),
                                    "test".getBytes(),
                                    "test".getBytes(),
                                    "test".getBytes(),
                                    "f".getBytes(),
                                    bigintValue.add(BigDecimal.valueOf(i)),
                                    decimalValue.add(BigDecimal.valueOf(i)),
                                    decimalValue.add(BigDecimal.valueOf(i)),
                                });
            }
            rows.add(row);
        }

        return Pair.of(fieldNames, rows);
    }

    @Override
    protected GenericContainer<?> initContainer() {
        DockerImageName imageName = DockerImageName.parse(MYSQL_IMAGE);

        GenericContainer<?> container =
                new MySQLContainer<>(imageName)
                        .withUsername(MYSQL_USERNAME)
                        .withPassword(MYSQL_PASSWORD)
                        .withDatabaseName(MYSQL_DATABASE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(MYSQL_CONTAINER_HOST)
                        .withExposedPorts(MYSQL_PORT)
                        .waitingFor(Wait.forHealthcheck())
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(MYSQL_IMAGE)));

        return container;
    }

    @Override
    protected void initCatalog() {
        catalog =
                new MySqlCatalog(
                        "mysql",
                        jdbcCase.getUserName(),
                        jdbcCase.getPassword(),
                        JdbcUrlUtil.getUrlInfo(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost())),
                        null);
        catalog.open();
    }

    private String getUrl() {
        return String.format(URL, dbServer.getHost(), jdbcCase.getLocalPort());
    }

    @Test
    public void parametersTest() throws Exception {
        defaultSinkParametersTest();
        defaultSourceParametersTest();
        defaultMultiSinkParametersTest();
    }

    @Test
    public void testTinyInt1AsBooleanOrTINYINT() throws SQLException {
        testTinyInt1AsBooleanOrTINYINT(true, BasicType.BOOLEAN_TYPE);
        testTinyInt1AsBooleanOrTINYINT(false, BasicType.BYTE_TYPE);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "TestContainer.executeJob/cancelJob/getJobStatus are only implemented by the "
                            + "Zeta engine, and the tested cancel hook is Zeta only")
    public void testCancelJdbcSourceQuery(TestContainer container) throws Exception {
        // The Zeta client requires --set-job-id to be numeric, and the job status/cancel REST
        // calls address the job by the same id.
        String jobId = String.valueOf(System.nanoTime());
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<Container.ExecResult> jobFuture =
                executor.submit(() -> container.executeJob(CANCEL_CONFIG_FILE, jobId));

        try {
            given().ignoreExceptions()
                    .await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "RUNNING", container.getJobStatus(jobId)));
            given().await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(hasRunningCancelQuery()));

            Container.ExecResult cancelResult = container.cancelJob(jobId);
            Assertions.assertEquals(0, cancelResult.getExitCode(), cancelResult.getStderr());

            given().await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertFalse(hasRunningCancelQuery()));

            given().ignoreExceptions()
                    .await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "CANCELED", container.getJobStatus(jobId)));
            jobFuture.get(30, TimeUnit.SECONDS);
        } finally {
            if (!jobFuture.isDone()) {
                container.cancelJob(jobId);
            }
            executor.shutdownNow();
        }
    }

    /**
     * Checks the MySQL process list for the in-flight source query, identified by the marker
     * comment in {@code jdbc_mysql_source_cancel.conf}. Excludes this control connection itself so
     * the helper cannot match its own {@code PROCESSLIST} statement. Connection errors are
     * propagated so they fail with their message instead of a blind timeout.
     */
    private boolean hasRunningCancelQuery() throws SQLException {
        String processListQuery =
                "SELECT INFO FROM information_schema.PROCESSLIST "
                        + "WHERE ID <> CONNECTION_ID() AND INFO LIKE '%"
                        + CANCEL_QUERY_MARKER
                        + "%'";
        try (Connection controlConnection =
                        DriverManager.getConnection(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost()),
                                jdbcCase.getUserName(),
                                jdbcCase.getPassword());
                Statement statement = controlConnection.createStatement();
                ResultSet resultSet = statement.executeQuery(processListQuery)) {
            return resultSet.next();
        }
    }

    private void testTinyInt1AsBooleanOrTINYINT(boolean intTypeNarrowing, BasicType<?> exceptType)
            throws SQLException {
        try (MySqlCatalog catalogWithIntTypeNarrowing =
                new MySqlCatalog(
                        "mysql",
                        jdbcCase.getUserName(),
                        jdbcCase.getPassword(),
                        JdbcUrlUtil.getUrlInfo(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost())),
                        null,
                        intTypeNarrowing)) {
            catalogWithIntTypeNarrowing.open();
            CatalogTable tableFromPath =
                    catalogWithIntTypeNarrowing.getTable(
                            TablePath.of(MYSQL_DATABASE, MYSQL_SOURCE));
            Assertions.assertEquals(
                    exceptType,
                    tableFromPath.getTableSchema().getColumn("c_tinyint_1").getDataType());
            CatalogTable tableFromSQL =
                    catalogWithIntTypeNarrowing.getTable(
                            "select c_tinyint_1 from " + MYSQL_DATABASE + "." + MYSQL_SOURCE);
            Assertions.assertEquals(
                    exceptType,
                    tableFromSQL.getTableSchema().getColumn("c_tinyint_1").getDataType());
        }
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/10451">#10451</a>.
     *
     * <p>A SET or ENUM value list containing the word "unsigned" - MySQL's own {@code
     * mysql.event.sql_mode} holds {@code NO_UNSIGNED_SUBTRACTION} - used to be read as the UNSIGNED
     * attribute of the column. The type converters then appended a " UNSIGNED" suffix, producing a
     * type that does not exist in MySQL and failing table discovery for the whole job.
     */
    @Test
    public void testSetAndEnumColumnWithUnsignedWordInValueList() throws SQLException {
        String tableName = "set_unsigned_source";
        String createSql =
                "CREATE TABLE IF NOT EXISTS `"
                        + MYSQL_DATABASE
                        + "`.`"
                        + tableName
                        + "` ("
                        + "  `c_int` int DEFAULT NULL,"
                        + "  `c_int_unsigned` int unsigned DEFAULT NULL,"
                        + "  `c_set` set('REAL_AS_FLOAT','NO_UNSIGNED_SUBTRACTION') DEFAULT NULL,"
                        + "  `c_enum` enum('unsigned','other') DEFAULT NULL)";
        try (Statement statement = connection.createStatement()) {
            statement.execute(createSql);
            try {
                TableSchema tableSchema =
                        catalog.getTable(TablePath.of(MYSQL_DATABASE, tableName)).getTableSchema();

                // The synthetic " UNSIGNED" suffix must not be attached to these columns anymore.
                Assertions.assertEquals(
                        BasicType.STRING_TYPE, tableSchema.getColumn("c_set").getDataType());
                Assertions.assertEquals(
                        BasicType.STRING_TYPE, tableSchema.getColumn("c_enum").getDataType());
                // A genuinely unsigned numeric column keeps its attribute: INT UNSIGNED widens to
                // LONG, while a plain INT stays INT.
                Assertions.assertEquals(
                        BasicType.LONG_TYPE, tableSchema.getColumn("c_int_unsigned").getDataType());
                Assertions.assertEquals(
                        BasicType.INT_TYPE, tableSchema.getColumn("c_int").getDataType());
            } finally {
                statement.execute(
                        "DROP TABLE IF EXISTS `" + MYSQL_DATABASE + "`.`" + tableName + "`");
            }
        }
    }

    /**
     * MySQL reports {@code DATA_TYPE} in lower case, for example {@code int} or {@code datetime}.
     * Under {@code tr-TR} and {@code az-AZ}, upper casing it with the default locale gave {@code
     * İNT}, which matched no type, so reading the table from the catalog failed.
     */
    @Test
    public void testCatalogReadsColumnTypesUnderTurkishLocale() throws SQLException {
        String tableName = "locale_type_source";
        String createSql =
                "CREATE TABLE IF NOT EXISTS `"
                        + MYSQL_DATABASE
                        + "`.`"
                        + tableName
                        + "` ("
                        + "  `c_int` int DEFAULT NULL,"
                        + "  `c_int_unsigned` int unsigned DEFAULT NULL,"
                        + "  `c_bigint` bigint DEFAULT NULL,"
                        + "  `c_datetime` datetime DEFAULT NULL)";
        Locale[] saved = {
            Locale.getDefault(),
            Locale.getDefault(Locale.Category.FORMAT),
            Locale.getDefault(Locale.Category.DISPLAY)
        };
        try (Statement statement = connection.createStatement()) {
            statement.execute(createSql);
            try {
                for (Locale locale :
                        new Locale[] {new Locale("tr", "TR"), new Locale("az", "AZ")}) {
                    // Upper casing "i" gives a dotted capital I under these locales.
                    Locale.setDefault(locale);
                    TableSchema tableSchema =
                            catalog.getTable(TablePath.of(MYSQL_DATABASE, tableName))
                                    .getTableSchema();
                    Assertions.assertEquals(
                            BasicType.INT_TYPE,
                            tableSchema.getColumn("c_int").getDataType(),
                            locale.toString());
                    Assertions.assertEquals(
                            BasicType.LONG_TYPE,
                            tableSchema.getColumn("c_int_unsigned").getDataType(),
                            locale.toString());
                    Assertions.assertEquals(
                            BasicType.LONG_TYPE,
                            tableSchema.getColumn("c_bigint").getDataType(),
                            locale.toString());
                    Assertions.assertEquals(
                            LocalTimeType.LOCAL_DATE_TIME_TYPE,
                            tableSchema.getColumn("c_datetime").getDataType(),
                            locale.toString());
                }
            } finally {
                // The base locale first, because setting it overwrites both category defaults.
                Locale.setDefault(saved[0]);
                Locale.setDefault(Locale.Category.FORMAT, saved[1]);
                Locale.setDefault(Locale.Category.DISPLAY, saved[2]);
                statement.execute(
                        "DROP TABLE IF EXISTS `" + MYSQL_DATABASE + "`.`" + tableName + "`");
            }
        }
    }

    void defaultSinkParametersTest() throws SQLException, ClassNotFoundException {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "c_bigint",
                                        BasicType.LONG_TYPE,
                                        22,
                                        false,
                                        null,
                                        "c_bigint"))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", "seatunnel", "source"),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "User table");

        // case1 url not contains parameters and properties not contains parameters
        Map<String, Object> map1 = getDefaultConfigMap();
        map1.put("url", getUrl());
        ReadonlyConfig config1 = ReadonlyConfig.fromMap(map1);
        TableSinkFactoryContext context1 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config1,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink1 = (JdbcSink) new JdbcSinkFactory().createSink(context1).createSink();
        Properties connectionProperties1 = getSinkProperties(jdbcSink1);
        Assertions.assertEquals(connectionProperties1.get("rewriteBatchedStatements"), "true");

        // case2 url contains parameters and properties not contains parameters
        Map<String, Object> map2 = getDefaultConfigMap();
        map2.put("url", getUrl() + "?rewriteBatchedStatements=false");
        ReadonlyConfig config2 = ReadonlyConfig.fromMap(map2);
        TableSinkFactoryContext context2 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config2,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink2 = (JdbcSink) new JdbcSinkFactory().createSink(context2).createSink();
        Properties connectionProperties2 = getSinkProperties(jdbcSink2);
        Assertions.assertEquals(connectionProperties2.get("rewriteBatchedStatements"), "false");

        // case3 url not contains parameters and properties not contains parameters
        Map<String, Object> map3 = getDefaultConfigMap();
        Map<String, String> properties3 = new HashMap<>();
        properties3.put("rewriteBatchedStatements", "false");
        map3.put("properties", properties3);
        map3.put("url", getUrl());
        ReadonlyConfig config3 = ReadonlyConfig.fromMap(map3);
        TableSinkFactoryContext context3 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config3,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink3 = (JdbcSink) new JdbcSinkFactory().createSink(context3).createSink();
        Properties connectionProperties3 = getSinkProperties(jdbcSink3);
        Assertions.assertEquals(connectionProperties3.get("rewriteBatchedStatements"), "false");

        // case4 url contains parameters and properties contains parameters
        Map<String, Object> map4 = getDefaultConfigMap();
        Map<String, String> properties4 = new HashMap<>();
        properties4.put("useSSL", "true");
        properties4.put("rewriteBatchedStatements", "false");
        map4.put("properties", properties4);
        map4.put("url", getUrl() + "?useSSL=false&rewriteBatchedStatements=true");
        ReadonlyConfig config4 = ReadonlyConfig.fromMap(map4);
        TableSinkFactoryContext context4 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config4,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink4 = (JdbcSink) new JdbcSinkFactory().createSink(context4).createSink();
        Properties connectionProperties4 = getSinkProperties(jdbcSink4);
        Assertions.assertEquals(connectionProperties4.get("useSSL"), "true");
        Assertions.assertEquals(connectionProperties4.get("rewriteBatchedStatements"), "false");
    }

    void defaultMultiSinkParametersTest() throws SQLException {
        TableSchema tableSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "c_bigint",
                                        BasicType.LONG_TYPE,
                                        22,
                                        false,
                                        null,
                                        "c_bigint"))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", "seatunnel", "source"),
                        tableSchema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "User table");

        // case1 url not contains parameters and properties not contains parameters
        Map<String, Object> map1 = getDefaultConfigMap();
        map1.put("url", getUrl());
        ReadonlyConfig config1 = ReadonlyConfig.fromMap(map1);
        TableSinkFactoryContext context1 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config1,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink1 = (JdbcSink) new JdbcSinkFactory().createSink(context1).createSink();
        JdbcMultiTableResourceManager multiTableResourceManager1 =
                (JdbcMultiTableResourceManager)
                        jdbcSink1
                                .createWriter(new DefaultSinkWriterContext(0, 1))
                                .initMultiTableResourceManager(1, 1);
        Properties connectionProperties1 = getMultiSinkProperties(multiTableResourceManager1);
        Assertions.assertEquals(connectionProperties1.get("rewriteBatchedStatements"), "true");

        // case2 url contains parameters and properties not contains parameters
        Map<String, Object> map2 = getDefaultConfigMap();
        map2.put("url", getUrl() + "?rewriteBatchedStatements=false");
        ReadonlyConfig config2 = ReadonlyConfig.fromMap(map2);
        TableSinkFactoryContext context2 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config2,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink2 = (JdbcSink) new JdbcSinkFactory().createSink(context2).createSink();
        JdbcMultiTableResourceManager multiTableResourceManager2 =
                (JdbcMultiTableResourceManager)
                        jdbcSink2
                                .createWriter(new DefaultSinkWriterContext(0, 1))
                                .initMultiTableResourceManager(1, 1);
        Properties connectionProperties2 = getMultiSinkProperties(multiTableResourceManager2);
        Assertions.assertEquals(connectionProperties2.get("rewriteBatchedStatements"), "false");

        // case3 url not contains parameters and properties not contains parameters
        Map<String, Object> map3 = getDefaultConfigMap();
        Map<String, String> properties3 = new HashMap<>();
        properties3.put("rewriteBatchedStatements", "false");
        map3.put("properties", properties3);
        map3.put("url", getUrl());
        ReadonlyConfig config3 = ReadonlyConfig.fromMap(map3);
        TableSinkFactoryContext context3 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config3,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink3 = (JdbcSink) new JdbcSinkFactory().createSink(context3).createSink();
        JdbcMultiTableResourceManager multiTableResourceManager3 =
                (JdbcMultiTableResourceManager)
                        jdbcSink3
                                .createWriter(new DefaultSinkWriterContext(0, 1))
                                .initMultiTableResourceManager(1, 1);
        Properties connectionProperties3 = getMultiSinkProperties(multiTableResourceManager3);
        Assertions.assertEquals(connectionProperties3.get("rewriteBatchedStatements"), "false");

        // case4 url contains parameters and properties contains parameters
        Map<String, Object> map4 = getDefaultConfigMap();
        Map<String, String> properties4 = new HashMap<>();
        properties4.put("useSSL", "true");
        properties4.put("rewriteBatchedStatements", "false");
        map4.put("properties", properties4);
        map4.put("url", getUrl() + "?useSSL=false&rewriteBatchedStatements=true");
        ReadonlyConfig config4 = ReadonlyConfig.fromMap(map4);
        TableSinkFactoryContext context4 =
                TableSinkFactoryContext.replacePlaceholderAndCreate(
                        catalogTable,
                        config4,
                        Thread.currentThread().getContextClassLoader(),
                        Collections.emptyList());
        JdbcSink jdbcSink4 = (JdbcSink) new JdbcSinkFactory().createSink(context4).createSink();
        JdbcMultiTableResourceManager multiTableResourceManager4 =
                (JdbcMultiTableResourceManager)
                        jdbcSink4
                                .createWriter(new DefaultSinkWriterContext(0, 1))
                                .initMultiTableResourceManager(1, 1);
        Properties connectionProperties4 = getMultiSinkProperties(multiTableResourceManager4);
        Assertions.assertEquals(connectionProperties4.get("useSSL"), "true");
        Assertions.assertEquals(connectionProperties4.get("rewriteBatchedStatements"), "false");
    }

    private Properties getMultiSinkProperties(
            JdbcMultiTableResourceManager multiTableResourceManager) throws SQLException {
        HikariProxyConnection hikariProxyConnection =
                (HikariProxyConnection)
                        multiTableResourceManager
                                .getSharedResource()
                                .get()
                                .getConnectionPool()
                                .getConnection();

        return ((ConnectionImpl) ReflectionUtils.getField(hikariProxyConnection, "delegate").get())
                .getProperties();
    }

    void defaultSourceParametersTest() throws Exception {
        // case1 url not contains parameters and properties not contains parameters
        Map<String, Object> map1 = getDefaultConfigMap();
        map1.put("url", getUrl());
        map1.put("query", SQL);
        ReadonlyConfig config1 = ReadonlyConfig.fromMap(map1);
        TableSourceFactoryContext context1 =
                new TableSourceFactoryContext(
                        config1, Thread.currentThread().getContextClassLoader());
        JdbcSource jdbcSource1 =
                (JdbcSource)
                        new JdbcSourceFactory()
                                .<SeaTunnelRow, JdbcSourceSplit, JdbcSourceState>createSource(
                                        context1)
                                .createSource();
        Properties connectionProperties1 = getSourceProperties(jdbcSource1);
        Assertions.assertEquals(connectionProperties1.get("rewriteBatchedStatements"), "true");

        // case2 url contains parameters and properties not contains parameters
        Map<String, Object> map2 = getDefaultConfigMap();
        map2.put("url", getUrl() + "?rewriteBatchedStatements=false");
        map2.put("query", SQL);
        ReadonlyConfig config2 = ReadonlyConfig.fromMap(map2);
        TableSourceFactoryContext context2 =
                new TableSourceFactoryContext(
                        config2, Thread.currentThread().getContextClassLoader());
        JdbcSource jdbcSource2 =
                (JdbcSource)
                        new JdbcSourceFactory()
                                .<SeaTunnelRow, JdbcSourceSplit, JdbcSourceState>createSource(
                                        context2)
                                .createSource();
        Properties connectionProperties2 = getSourceProperties(jdbcSource2);
        Assertions.assertEquals(connectionProperties2.get("rewriteBatchedStatements"), "false");

        // case3 url not contains parameters and properties not contains parameters
        Map<String, Object> map3 = getDefaultConfigMap();
        Map<String, String> properties3 = new HashMap<>();
        properties3.put("rewriteBatchedStatements", "false");
        map3.put("properties", properties3);
        map3.put("url", getUrl());
        map3.put("query", SQL);
        ReadonlyConfig config3 = ReadonlyConfig.fromMap(map3);
        TableSourceFactoryContext context3 =
                new TableSourceFactoryContext(
                        config3, Thread.currentThread().getContextClassLoader());
        JdbcSource jdbcSource3 =
                (JdbcSource)
                        new JdbcSourceFactory()
                                .<SeaTunnelRow, JdbcSourceSplit, JdbcSourceState>createSource(
                                        context3)
                                .createSource();
        Properties connectionProperties3 = getSourceProperties(jdbcSource3);
        Assertions.assertEquals(connectionProperties3.get("rewriteBatchedStatements"), "false");

        // case4 url contains parameters and properties contains parameters
        Map<String, Object> map4 = getDefaultConfigMap();
        Map<String, String> properties4 = new HashMap<>();
        properties4.put("useSSL", "true");
        properties4.put("rewriteBatchedStatements", "false");
        map4.put("properties", properties4);
        map4.put("url", getUrl() + "?useSSL=false&rewriteBatchedStatements=true");
        map4.put("query", SQL);
        ReadonlyConfig config4 = ReadonlyConfig.fromMap(map4);
        TableSourceFactoryContext context4 =
                new TableSourceFactoryContext(
                        config4, Thread.currentThread().getContextClassLoader());
        JdbcSource jdbcSource4 =
                (JdbcSource)
                        new JdbcSourceFactory()
                                .<SeaTunnelRow, JdbcSourceSplit, JdbcSourceState>createSource(
                                        context4)
                                .createSource();
        Properties connectionProperties4 = getSourceProperties(jdbcSource4);
        Assertions.assertEquals(connectionProperties4.get("useSSL"), "true");
        Assertions.assertEquals(connectionProperties4.get("rewriteBatchedStatements"), "false");
    }

    /**
     * Exercises the production row buffer and actual MySQL statements across a failed liveness
     * probe. Losing or replaying the pending batch makes the database assertions fail.
     */
    @Test
    public void testPendingBatchSurvivesConnectionValidationFailure() throws Exception {
        assertPendingBatchAfterValidationFailure(1);
    }

    /**
     * A failed liveness probe must not grant an extra attempt when retries are disabled. The failed
     * pending batch must also remain unwritten during writer cleanup.
     */
    @Test
    public void testConnectionValidationFailureHonorsZeroRetries() throws Exception {
        assertPendingBatchAfterValidationFailure(0);
    }

    @NotNull private Map<String, Object> getDefaultConfigMap() {
        Map<String, Object> map = new HashMap<>();
        map.put("driver", "com.mysql.cj.jdbc.Driver");
        map.put("user", MYSQL_USERNAME);
        map.put("password", MYSQL_PASSWORD);
        return map;
    }

    private Properties getSinkProperties(JdbcSink jdbcSink)
            throws SQLException, ClassNotFoundException {
        JdbcSinkWriter jdbcSinkWriter =
                (JdbcSinkWriter) jdbcSink.createWriter(new DefaultSinkWriterContext(0, 1));
        JdbcConnectionProvider connectionProvider =
                (JdbcConnectionProvider)
                        ReflectionUtils.getField(jdbcSinkWriter, "connectionProvider").get();
        ConnectionImpl connection = (ConnectionImpl) connectionProvider.getOrEstablishConnection();
        return connection.getProperties();
    }

    private Properties getSourceProperties(JdbcSource jdbcSource) throws Exception {
        JdbcSourceSplitEnumerator enumerator =
                ((JdbcSourceSplitEnumerator) jdbcSource.createEnumerator(null));
        ChunkSplitter splitter =
                ((ChunkSplitter) ReflectionUtils.getField(enumerator, "splitter").get());
        JdbcConnectionProvider connectionProvider =
                (JdbcConnectionProvider)
                        ReflectionUtils.getField(splitter, "connectionProvider").get();
        ConnectionImpl connection = (ConnectionImpl) connectionProvider.getOrEstablishConnection();
        return connection.getProperties();
    }

    @Test
    public void testDuckDbUnboundedStringAutoDdl() throws Exception {
        String label = String.join("", Collections.nCopies(400, "m"));
        String tableName = "duckdb_string_lengths";
        DuckDBTypeConverter converter = new DuckDBTypeConverter();
        Column bit =
                converter.convert(
                        BasicTypeDefine.builder()
                                .name("bits")
                                .columnType("BIT")
                                .dataType("BIT")
                                .build());
        Column en =
                converter.convert(
                        BasicTypeDefine.builder()
                                .name("en")
                                .columnType("ENUM('" + label + "')")
                                .dataType("ENUM('" + label + "')")
                                .build());
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", MYSQL_DATABASE, "source"),
                        TableSchema.builder().column(bit).column(en).build(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        "");
        String actualDDL =
                MysqlCreateTableSqlBuilder.builder(
                                TablePath.of(MYSQL_DATABASE, tableName),
                                table,
                                MySqlTypeConverter.DEFAULT_INSTANCE,
                                false)
                        .build("mysql");
        Assertions.assertTrue(actualDDL.contains("`bits` LONGTEXT"));
        Assertions.assertTrue(actualDDL.contains("`en` LONGTEXT"));
        boolean created = false;
        try (Connection connection =
                DriverManager.getConnection(getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD)) {
            try (Statement statement = connection.createStatement()) {
                statement.execute(actualDDL);
                created = true;
            }
            try (PreparedStatement insert =
                    connection.prepareStatement("INSERT INTO " + tableName + " VALUES (?, ?)")) {
                insert.setString(1, "10110");
                insert.setString(2, label);
                Assertions.assertEquals(1, insert.executeUpdate());
                insert.setString(1, null);
                insert.setString(2, null);
                Assertions.assertEquals(1, insert.executeUpdate());
            }
            try (PreparedStatement select =
                            connection.prepareStatement(
                                    "SELECT bits, en FROM "
                                            + tableName
                                            + " ORDER BY bits IS NULL");
                    ResultSet rs = select.executeQuery()) {
                Assertions.assertTrue(rs.next());
                Assertions.assertEquals("10110", rs.getString(1));
                Assertions.assertEquals(label, rs.getString(2));
                Assertions.assertTrue(rs.next());
                Assertions.assertNull(rs.getString(1));
                Assertions.assertNull(rs.getString(2));
                Assertions.assertFalse(rs.next());
            }
        } finally {
            if (created) {
                try (Connection dropConnection =
                                DriverManager.getConnection(
                                        getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD);
                        Statement dropStatement = dropConnection.createStatement()) {
                    dropStatement.execute("DROP TABLE IF EXISTS " + tableName);
                }
            }
        }
    }
    /**
     * Forces only the failure signals while keeping buffering, reconnect, SQL binding and database
     * writes on the production path. No connection or statement is replaced with a mock.
     */
    private void assertPendingBatchAfterValidationFailure(int maxRetries) throws Exception {
        String tableName = "jdbc_validation_failure_" + maxRetries;
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 0, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "payload", BasicType.STRING_TYPE, 32, false, null, null))
                        .build();
        JdbcConnectionConfig config =
                JdbcConnectionConfig.builder()
                        .url(getUrl())
                        .driverName(DRIVER_CLASS)
                        .username(MYSQL_USERNAME)
                        .password(MYSQL_PASSWORD)
                        .properties(Collections.emptyMap())
                        .autoCommit(true)
                        .maxRetries(maxRetries)
                        .batchSize(1024)
                        .batchIntervalMs(0)
                        .build();
        ValidationFailureConnectionProvider provider =
                new ValidationFailureConnectionProvider(config);
        try (Connection observer =
                        DriverManager.getConnection(getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD);
                Statement statement = observer.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + tableName
                            + " (id INT PRIMARY KEY, payload VARCHAR(32) NOT NULL)");
            try {
                BufferedBatchStatementExecutor executor =
                        new BufferedBatchStatementExecutor(
                                new FailOnceBatchStatementExecutor(
                                        "INSERT INTO " + tableName + " VALUES (?, ?)", schema),
                                row -> row);
                JdbcOutputFormat<SeaTunnelRow, BufferedBatchStatementExecutor> output =
                        new JdbcOutputFormat<>(provider, config, () -> executor);
                output.open();
                Connection originalConnection = provider.getConnection();
                output.writeRecord(new SeaTunnelRow(new Object[] {1, "first"}));
                output.writeRecord(new SeaTunnelRow(new Object[] {2, "second"}));
                provider.failNextValidation = true;

                if (maxRetries == 0) {
                    Assertions.assertThrows(JdbcConnectorException.class, output::flush);
                    Assertions.assertFalse(provider.failNextValidation);
                    Assertions.assertEquals(0, provider.reconnects);
                    Assertions.assertSame(originalConnection, provider.getConnection());
                    Assertions.assertThrows(JdbcConnectorException.class, output::close);
                } else {
                    output.flush();
                    Assertions.assertEquals(1, provider.reconnects);
                    Assertions.assertNotSame(originalConnection, provider.getConnection());
                    Assertions.assertTrue(originalConnection.isClosed());
                    output.flush();
                    output.close();
                }
                Assertions.assertFalse(provider.failNextValidation);
                try (ResultSet rows =
                        statement.executeQuery(
                                "SELECT id, payload FROM " + tableName + " ORDER BY id")) {
                    if (maxRetries > 0) {
                        Assertions.assertTrue(rows.next());
                        Assertions.assertEquals(1, rows.getInt(1));
                        Assertions.assertEquals("first", rows.getString(2));
                        Assertions.assertTrue(rows.next());
                        Assertions.assertEquals(2, rows.getInt(1));
                        Assertions.assertEquals("second", rows.getString(2));
                    }
                    Assertions.assertFalse(rows.next());
                }
            } finally {
                provider.failNextValidation = false;
                provider.closeConnection();
                statement.execute("DROP TABLE " + tableName);
            }
        }
    }

    /**
     * Uses real MySQL connections and injects a single failed liveness probe after rows have been
     * buffered. Subsequent validation and reconnect use the standard provider implementation.
     */
    private static final class ValidationFailureConnectionProvider
            extends SimpleJdbcConnectionProvider {
        private boolean failNextValidation;
        private int reconnects;

        private ValidationFailureConnectionProvider(JdbcConnectionConfig config) {
            super(config);
        }

        @Override
        public boolean isConnectionValid() throws SQLException {
            if (failNextValidation) {
                failNextValidation = false;
                throw new SQLException("Injected liveness probe failure", "08006");
            }
            return super.isConnectionValid();
        }

        @Override
        public Connection reestablishConnection() throws SQLException, ClassNotFoundException {
            reconnects++;
            return super.reestablishConnection();
        }
    }

    /**
     * Fails the first flush before any wire writes, then binds and executes real MySQL statements.
     * The surrounding production buffer must preserve both rows for the second attempt.
     */
    private static final class FailOnceBatchStatementExecutor extends SimpleBatchStatementExecutor {
        private boolean failed;

        private FailOnceBatchStatementExecutor(String sql, TableSchema schema) {
            super(
                    connection -> connection.prepareStatement(sql),
                    schema,
                    null,
                    new MysqlJdbcRowConverter());
        }

        @Override
        public void executeBatch() throws SQLException {
            if (!failed) {
                failed = true;
                throw new SQLException("Injected batch failure", "HY000");
            }
            super.executeBatch();
        }
    }

    @Test
    public void testDuckDbTimestampPrecisionAutoDdl() throws Exception {
        String tableName = "duckdb_timestamp_precision";
        DuckDBTypeConverter converter = new DuckDBTypeConverter();
        CatalogTable table =
                CatalogTable.of(
                        TableIdentifier.of("test_catalog", MYSQL_DATABASE, "source"),
                        TableSchema.builder()
                                .column(duckdbTimestampColumn(converter, "c_ts", "TIMESTAMP"))
                                .column(duckdbTimestampColumn(converter, "c_ts_s", "TIMESTAMP_S"))
                                .column(duckdbTimestampColumn(converter, "c_ts_ms", "TIMESTAMP_MS"))
                                .column(duckdbTimestampColumn(converter, "c_ts_ns", "TIMESTAMP_NS"))
                                .build(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        "");
        // Cross-dialect DDL: the DuckDB source precision must survive into MySQL. DuckDB stores 6
        // (TIMESTAMP), 0 (TIMESTAMP_S), 3 (TIMESTAMP_MS) and 9 (TIMESTAMP_NS) fractional digits;
        // MySQL DATETIME tops out at 6, so TIMESTAMP_NS is clamped instead of failing or being
        // silently reduced to whole seconds.
        String actualDDL =
                MysqlCreateTableSqlBuilder.builder(
                                TablePath.of(MYSQL_DATABASE, tableName),
                                table,
                                MySqlTypeConverter.DEFAULT_INSTANCE,
                                false)
                        .build(DatabaseIdentifier.DUCKDB);
        Assertions.assertTrue(actualDDL.contains("`c_ts` DATETIME(6) NOT NULL"), actualDDL);
        Assertions.assertTrue(actualDDL.contains("`c_ts_s` DATETIME NOT NULL"), actualDDL);
        Assertions.assertTrue(actualDDL.contains("`c_ts_ms` DATETIME(3) NOT NULL"), actualDDL);
        Assertions.assertTrue(actualDDL.contains("`c_ts_ns` DATETIME(6) NOT NULL"), actualDDL);
        // A catalog literally named "MySQL" makes the builder reuse the source type text; with the
        // scale in place the timestamp branch wins, so no invalid DuckDB alias type is emitted.
        String sourceCatalogNamedDdl =
                MysqlCreateTableSqlBuilder.builder(
                                TablePath.of(MYSQL_DATABASE, tableName),
                                table,
                                MySqlTypeConverter.DEFAULT_INSTANCE,
                                false)
                        .build(DatabaseIdentifier.MYSQL);
        Assertions.assertTrue(
                sourceCatalogNamedDdl.contains("`c_ts_s` DATETIME NOT NULL"),
                sourceCatalogNamedDdl);
        Assertions.assertTrue(
                sourceCatalogNamedDdl.contains("`c_ts_ns` DATETIME(6) NOT NULL"),
                sourceCatalogNamedDdl);
        boolean created = false;
        try (Connection connection =
                DriverManager.getConnection(getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD)) {
            try (Statement statement = connection.createStatement()) {
                statement.execute(actualDDL);
                created = true;
            }
            try (Statement insert = connection.createStatement()) {
                insert.execute(
                        "INSERT INTO "
                                + tableName
                                + " VALUES ('2024-03-10 02:30:00.123456', '2024-03-10 02:30:00',"
                                + " '2024-03-10 02:30:00.123', '2024-03-10 02:30:00.123456000')");
            }
            try (PreparedStatement select =
                            connection.prepareStatement(
                                    "SELECT c_ts, c_ts_s, c_ts_ms, c_ts_ns FROM " + tableName);
                    ResultSet rs = select.executeQuery()) {
                Assertions.assertTrue(rs.next());
                Assertions.assertEquals("2024-03-10 02:30:00.123456", rs.getString(1));
                Assertions.assertEquals("2024-03-10 02:30:00", rs.getString(2));
                Assertions.assertEquals("2024-03-10 02:30:00.123", rs.getString(3));
                Assertions.assertEquals("2024-03-10 02:30:00.123456", rs.getString(4));
                Assertions.assertFalse(rs.next());
            }
        } finally {
            if (created) {
                try (Connection dropConnection =
                                DriverManager.getConnection(
                                        getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD);
                        Statement dropStatement = dropConnection.createStatement()) {
                    dropStatement.execute("DROP TABLE IF EXISTS " + tableName);
                }
            }
        }
    }

    private static Column duckdbTimestampColumn(
            DuckDBTypeConverter converter, String name, String duckdbType) {
        return converter.convert(
                BasicTypeDefine.builder()
                        .name(name)
                        .columnType(duckdbType)
                        .dataType(duckdbType)
                        .nullable(false)
                        .build());
    }

    /**
     * End-to-end regression for an explicitly configured nullable numeric {@code partition_column}
     * with {@code where_condition} across multiple adjacent dynamic splits (first, middle, last).
     * Verifies both the exact per-split ownership (NULL rows only in the first split, boundary keys
     * strictly once in their owning split) and the full SeaTunnel JDBC source-to-sink job output.
     */
    @TestTemplate
    public void testNullableSplitKeyDynamicChunkRead(TestContainer container) throws Exception {
        String sourceTableName = "source_nullable_split";
        String sinkTableName = "sink_nullable_split";
        String sourceFullName = MYSQL_DATABASE + "." + sourceTableName;
        String sinkFullName = MYSQL_DATABASE + "." + sinkTableName;
        List<String> expectedRows =
                Arrays.asList(
                        "1:null:1",
                        "2:null:1",
                        "3:1:1",
                        "4:2:1",
                        "5:3:1",
                        "6:4:1",
                        "7:5:1",
                        "8:6:1",
                        "9:7:1",
                        "10:8:1",
                        "11:9:1");

        try (Connection conn =
                        DriverManager.getConnection(getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD);
                Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS " + sourceFullName);
            stmt.execute("DROP TABLE IF EXISTS " + sinkFullName);
            stmt.execute(
                    "CREATE TABLE "
                            + sourceFullName
                            + " (row_id INT NOT NULL PRIMARY KEY, split_key INT NULL, included INT NOT NULL)");
            // Intentionally no PRIMARY KEY on sink so duplicate rows from overlapping splits fail
            // the multiset comparison instead of being silently overwritten.
            stmt.execute(
                    "CREATE TABLE "
                            + sinkFullName
                            + " (row_id INT NOT NULL, split_key INT NULL, included INT NOT NULL)");
            stmt.execute(
                    "INSERT INTO "
                            + sourceFullName
                            + " VALUES "
                            + "(1, NULL, 1), (2, NULL, 1), "
                            + "(3, 1, 1), (4, 2, 1), (5, 3, 1), (6, 4, 1), "
                            + "(7, 5, 1), (8, 6, 1), (9, 7, 1), (10, 8, 1), (11, 9, 1), "
                            + "(101, NULL, 0), (102, 1, 0), (103, 5, 0), (104, 9, 0)");

            // Confirm the source config actually plans >= 3 adjacent dynamic splits (first, middle,
            // last) and that NULL and boundary rows belong to exactly one split.
            Map<String, Object> sourceOptions = new HashMap<>();
            sourceOptions.put("url", getUrl());
            sourceOptions.put("driver", DRIVER_CLASS);
            sourceOptions.put("user", MYSQL_USERNAME);
            sourceOptions.put("password", MYSQL_PASSWORD);
            sourceOptions.put("table_path", sourceFullName);
            sourceOptions.put("partition_column", "split_key");
            sourceOptions.put("where_condition", "where included = 1");
            sourceOptions.put("split.size", 3);
            JdbcSourceConfig sourceConfig =
                    JdbcSourceConfig.of(ReadonlyConfig.fromMap(sourceOptions));
            Assertions.assertTrue(sourceConfig.isUseDynamicSplitter());

            Map<TablePath, JdbcSourceTable> tables =
                    JdbcCatalogUtils.getTables(
                            sourceConfig.getJdbcConnectionConfig(),
                            sourceConfig.getTableConfigList(),
                            sourceConfig.getMultiTableFailurePolicy());
            JdbcSourceTable sourceTable = tables.get(TablePath.of(MYSQL_DATABASE, sourceTableName));
            Assertions.assertNotNull(sourceTable);

            try (DynamicChunkSplitter splitter = new DynamicChunkSplitter(sourceConfig)) {
                List<JdbcSourceSplit> splits =
                        new ArrayList<>(splitter.generateSplits(sourceTable));
                Assertions.assertTrue(
                        splits.size() >= 3,
                        "Expected at least first, middle, and last splits, got " + splits.size());
                Assertions.assertNull(splits.get(0).getSplitStart());
                Assertions.assertNotNull(splits.get(0).getSplitEnd());
                Assertions.assertNotNull(splits.get(1).getSplitStart());
                Assertions.assertNotNull(splits.get(1).getSplitEnd());
                Assertions.assertNotNull(splits.get(splits.size() - 1).getSplitStart());
                Assertions.assertNull(splits.get(splits.size() - 1).getSplitEnd());

                List<String> splitRows = new ArrayList<>();
                int nullRowsInFirstSplit = 0;
                int nullRowsInOtherSplits = 0;
                for (int i = 0; i < splits.size(); i++) {
                    JdbcSourceSplit split = splits.get(i);
                    try (PreparedStatement ps =
                                    splitter.generateSplitStatement(
                                            split, sourceTable.getCatalogTable().getTableSchema());
                            ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) {
                            int rowId = rs.getInt("row_id");
                            Object splitKey = rs.getObject("split_key");
                            int included = rs.getInt("included");
                            Assertions.assertEquals(1, included);
                            if (splitKey == null) {
                                if (i == 0) {
                                    nullRowsInFirstSplit++;
                                } else {
                                    nullRowsInOtherSplits++;
                                }
                            }
                            splitRows.add(rowId + ":" + splitKey + ":" + included);
                        }
                    }
                }
                Assertions.assertEquals(2, nullRowsInFirstSplit);
                Assertions.assertEquals(0, nullRowsInOtherSplits);
                Collections.sort(splitRows);
                List<String> sortedExpected = new ArrayList<>(expectedRows);
                Collections.sort(sortedExpected);
                Assertions.assertEquals(sortedExpected, splitRows);
            }

            // Execute the full SeaTunnel JDBC source -> sink job on the test container.
            Container.ExecResult execResult =
                    container.executeJob("/jdbc_mysql_nullable_split_key_source_and_sink.conf");
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            List<String> actualSinkRows = new ArrayList<>();
            try (ResultSet rs =
                    stmt.executeQuery("SELECT row_id, split_key, included FROM " + sinkFullName)) {
                while (rs.next()) {
                    actualSinkRows.add(
                            rs.getInt("row_id")
                                    + ":"
                                    + rs.getObject("split_key")
                                    + ":"
                                    + rs.getInt("included"));
                }
            }
            Collections.sort(actualSinkRows);
            List<String> sortedExpected = new ArrayList<>(expectedRows);
            Collections.sort(sortedExpected);
            Assertions.assertEquals(sortedExpected, actualSinkRows);
        } finally {
            try (Connection dropConn =
                            DriverManager.getConnection(getUrl(), MYSQL_USERNAME, MYSQL_PASSWORD);
                    Statement dropStmt = dropConn.createStatement()) {
                dropStmt.execute("DROP TABLE IF EXISTS " + sourceFullName);
                dropStmt.execute("DROP TABLE IF EXISTS " + sinkFullName);
            }
        }
    }
}
