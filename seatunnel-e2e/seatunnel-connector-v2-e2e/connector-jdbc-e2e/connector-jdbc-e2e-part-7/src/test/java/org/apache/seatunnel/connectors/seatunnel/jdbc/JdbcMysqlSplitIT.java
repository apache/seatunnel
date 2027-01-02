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

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.mysql.MySqlCatalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.DynamicChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.FixedChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceTable;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;

import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.PullPolicy;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.DockerLoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.given;

@ResourceLock("java.util.Locale")
public class JdbcMysqlSplitIT extends TestSuiteBase implements TestResource {
    private static final Logger LOG = LoggerFactory.getLogger(JdbcMysqlSplitIT.class);

    private static final String MYSQL_IMAGE = "mysql:8.0.43";
    private static final String MYSQL_CONTAINER_HOST = "mysql-e2e";
    private static final String MYSQL_DATABASE = "auto";
    private static final String MYSQL_TABLE = "split_test";

    private static final String MYSQL_USERNAME = "root";
    private static final String MYSQL_PASSWORD = "Abc!@#135_seatunnel";
    private static final int MYSQL_CONTAINER_PORT = 3306;

    private MySQLContainer<?> mysql_container;

    LocalDate currentDateOld = LocalDate.of(2024, 1, 18);

    private static final String CREATE_SQL =
            "CREATE TABLE IF NOT EXISTS "
                    + MYSQL_TABLE
                    + "\n"
                    + "(\n"
                    + "    `id`                     int                   NOT NULL,\n"
                    + "    `c_bit_1`                bit(1)                DEFAULT NULL,\n"
                    + "    `c_bit_8`                bit(8)                DEFAULT NULL,\n"
                    + "    `c_bit_16`               bit(16)               DEFAULT NULL,\n"
                    + "    `c_bit_32`               bit(32)               DEFAULT NULL,\n"
                    + "    `c_bit_64`               bit(64)               DEFAULT NULL,\n"
                    + "    `c_boolean`              tinyint(1)            DEFAULT NULL,\n"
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
                    + "    `c_decimal_unsigned`     decimal(38, 10)       DEFAULT NULL,\n"
                    + "    `c_float`                float                 DEFAULT NULL,\n"
                    + "    `c_float_unsigned`       float unsigned        DEFAULT NULL,\n"
                    + "    `c_double`               double                DEFAULT NULL,\n"
                    + "    `c_double_unsigned`      double unsigned       DEFAULT NULL,\n"
                    + "    `c_char`                 char(1)               DEFAULT NULL,\n"
                    + "    `c_tinytext`             tinytext,\n"
                    + "    `c_mediumtext`           mediumtext,\n"
                    + "    `c_text`                 text,\n"
                    + "    `c_varchar`              varchar(255)          DEFAULT NULL,\n"
                    + "    `c_varchar_bin`          varchar(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,\n"
                    + "    `c_json`                 json                  DEFAULT NULL,\n"
                    + "    `c_longtext`             longtext,\n"
                    + "    `c_date`                 date                  DEFAULT NULL,\n"
                    + "    `c_datetime`             datetime              DEFAULT NULL,\n"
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
                    + "    PRIMARY KEY (`id`)\n"
                    + ");";

    void initContainer() throws ClassNotFoundException {
        // ============= mysql
        DockerImageName imageName = DockerImageName.parse(MYSQL_IMAGE);
        mysql_container =
                new MySQLContainer<>(imageName)
                        .withImagePullPolicy(PullPolicy.ageBased(Duration.ofDays(7)))
                        .withUsername(MYSQL_USERNAME)
                        .withPassword(MYSQL_PASSWORD)
                        .withDatabaseName(MYSQL_DATABASE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(MYSQL_CONTAINER_HOST)
                        .withExposedPorts(MYSQL_CONTAINER_PORT)
                        .waitingFor(Wait.forHealthcheck())
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(MYSQL_IMAGE)));
        Startables.deepStart(Stream.of(mysql_container)).join();
        mysqlUrlInfo = JdbcUrlUtil.getUrlInfo(mysql_container.getJdbcUrl());
    }

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        initContainer();
        given().await()
                .atLeast(100, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(this::initializeJdbcTable);
    }

    private void initializeJdbcTable() {
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();
        String insertSql = insertTable(MYSQL_DATABASE, MYSQL_TABLE, fieldNames);
        insertTestData(insertSql, testDataSet.getRight());
    }

    public String insertTable(String schema, String table, String... fields) {
        String columns =
                Arrays.stream(fields).map(this::quoteIdentifier).collect(Collectors.joining(", "));
        String placeholders = Arrays.stream(fields).map(f -> "?").collect(Collectors.joining(", "));

        return "INSERT INTO "
                + schema
                + "."
                + table
                + " ("
                + columns
                + " )"
                + " VALUES ("
                + placeholders
                + ")";
    }

    protected void insertTestData(String insertSql, List<SeaTunnelRow> rows) {
        try (Connection connection = getJdbcConnection();
                PreparedStatement preparedStatement = connection.prepareStatement(insertSql)) {

            preparedStatement.execute(CREATE_SQL);
            for (SeaTunnelRow row : rows) {
                for (int index = 0; index < row.getArity(); index++) {
                    preparedStatement.setObject(index + 1, row.getField(index));
                }
                preparedStatement.addBatch();
            }

            preparedStatement.executeBatch();

            // ANALYZE TABLE
            preparedStatement.execute("ANALYZE TABLE " + MYSQL_DATABASE + "." + MYSQL_TABLE);

        } catch (Exception exception) {
            LOG.error(ExceptionUtils.getMessage(exception));
            throw new SeaTunnelRuntimeException(JdbcITErrorCode.INSERT_DATA_FAILED, exception);
        }
    }

    public String quoteIdentifier(String field) {
        return "`" + field + "`";
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                mysql_container.getJdbcUrl(),
                mysql_container.getUsername(),
                mysql_container.getPassword());
    }

    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames =
                new String[] {
                    "id",
                    "c_bit_1",
                    "c_bit_8",
                    "c_bit_16",
                    "c_bit_32",
                    "c_bit_64",
                    "c_boolean",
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
                    "c_varchar_bin",
                    "c_json",
                    "c_longtext",
                    "c_date",
                    "c_datetime",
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
        LocalDate currentDate = LocalDate.of(2024, 1, 17);

        for (int i = 0; i < 100; i++) {
            currentDate = currentDate.plusDays(1);
            byte byteArr = Integer.valueOf(i).byteValue();
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                i,
                                i % 2 == 0 ? (byte) 1 : (byte) 0,
                                new byte[] {byteArr},
                                new byte[] {byteArr, byteArr},
                                new byte[] {byteArr, byteArr, byteArr, byteArr},
                                new byte[] {
                                    byteArr, byteArr, byteArr, byteArr, byteArr, byteArr, byteArr,
                                    byteArr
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
                                Long.parseLong(i + ""),
                                Long.parseLong(i + ""),
                                Long.parseLong(i + ""),
                                BigDecimal.valueOf(i, 0),
                                BigDecimal.valueOf(i, 0),
                                BigDecimal.valueOf(i * 10000000000L, 10),
                                Float.parseFloat(i + ".1"),
                                Float.parseFloat(i + ".1"),
                                Double.parseDouble(i + ".1"),
                                Double.parseDouble(i + ".1"),
                                "f",
                                String.format("f1_%s", i),
                                String.format("f1_%s", i),
                                String.format("f1_%s", i),
                                String.format("f1_%s", i),
                                String.format("key%05d", i),
                                String.format("{\"aa\":\"bb_%s\"}", i),
                                String.format("f1_%s", i),
                                Date.valueOf(currentDate),
                                Timestamp.valueOf(LocalDateTime.now()),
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
            rows.add(row);
        }

        return Pair.of(fieldNames, rows);
    }

    private JdbcUrlUtil.UrlInfo mysqlUrlInfo;

    @Test
    public void testFixedDateSplitsReadEveryRow() throws Exception {
        String tableName = "split_date_review";
        TablePath tablePath = TablePath.of(MYSQL_DATABASE, tableName);
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
        configMap.put("driver", "com.mysql.cj.jdbc.Driver");
        configMap.put("user", MYSQL_USERNAME);
        configMap.put("password", MYSQL_PASSWORD);
        configMap.put("query", "SELECT * FROM " + tableName);
        configMap.put("partition_column", "created_on");
        try (Connection connection =
                        DriverManager.getConnection(
                                mysqlUrlInfo.getUrlWithDatabase().get(),
                                MYSQL_USERNAME,
                                MYSQL_PASSWORD);
                Statement statement = connection.createStatement();
                MySqlCatalog catalog =
                        new MySqlCatalog(
                                "mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null)) {
            statement.execute(
                    "CREATE TABLE " + tableName + " (id INT PRIMARY KEY, created_on DATE)");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO " + tableName + " VALUES (?, ?)")) {
                    for (int id = 0; id <= 11; id++) {
                        insert.setInt(1, id);
                        insert.setDate(2, Date.valueOf(LocalDate.of(2024, 1, 1).plusDays(id - 1)));
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
                catalog.open();
                CatalogTable catalogTable = catalog.getTable(tablePath);
                for (String[] bounds :
                        new String[][] {
                            {null, null}, {"2024-01-01", "2024-01-10"}, {"19723", "19732"}
                        }) {
                    for (int partitions : new int[] {3, 20}) {
                        JdbcSourceTable sourceTable =
                                JdbcSourceTable.builder()
                                        .tablePath(tablePath)
                                        .catalogTable(catalogTable)
                                        .query("SELECT * FROM " + tableName)
                                        .partitionColumn("created_on")
                                        .partitionNumber(partitions)
                                        .partitionStart(bounds[0])
                                        .partitionEnd(bounds[1])
                                        .build();
                        try (FixedChunkSplitter splitter = getFixedChunkSplitter(configMap)) {
                            Collection<JdbcSourceSplit> splits =
                                    splitter.generateSplits(sourceTable);
                            int firstId = bounds[0] == null ? 0 : 1;
                            int lastId = bounds[1] == null ? 11 : 10;
                            Assertions.assertEquals(
                                    Math.min(partitions, lastId - firstId + 1), splits.size());
                            Set<Integer> ids = new HashSet<>();
                            for (JdbcSourceSplit split : splits) {
                                try (PreparedStatement query =
                                                splitter.generateSplitStatement(
                                                        split, catalogTable.getTableSchema());
                                        ResultSet rows = query.executeQuery()) {
                                    while (rows.next()) {
                                        Assertions.assertTrue(
                                                ids.add(rows.getInt("id")), "Split rows overlap");
                                        Assertions.assertEquals(
                                                LocalDate.of(2024, 1, 1)
                                                        .plusDays(rows.getInt("id") - 1),
                                                rows.getDate("created_on").toLocalDate());
                                    }
                                }
                            }
                            Set<Integer> expected = new HashSet<>();
                            for (int id = firstId; id <= lastId; id++) {
                                expected.add(id);
                            }
                            Assertions.assertEquals(expected, ids);
                        }
                    }
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + tableName);
            }
        }
    }

    @Test
    public void testSplit() throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
        configMap.put("driver", "com.mysql.cj.jdbc.Driver");
        configMap.put("user", MYSQL_USERNAME);
        configMap.put("password", MYSQL_PASSWORD);
        configMap.put("table_path", MYSQL_DATABASE + "." + MYSQL_TABLE);
        configMap.put("split.size", "10");
        DynamicChunkSplitter splitter = getDynamicChunkSplitter(configMap);

        TablePath tablePathMySql = TablePath.of(MYSQL_DATABASE, MYSQL_TABLE);
        MySqlCatalog mySqlCatalog =
                new MySqlCatalog("mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null);
        mySqlCatalog.open();
        Assertions.assertTrue(mySqlCatalog.tableExists(tablePathMySql));
        CatalogTable table = mySqlCatalog.getTable(tablePathMySql);

        JdbcSourceTable jdbcSourceTable =
                JdbcSourceTable.builder()
                        .tablePath(TablePath.of(MYSQL_DATABASE, MYSQL_TABLE))
                        .catalogTable(table)
                        .build();
        Collection<JdbcSourceSplit> jdbcSourceSplits = splitter.generateSplits(jdbcSourceTable);
        Assertions.assertEquals(10, jdbcSourceSplits.size());
        JdbcSourceSplit[] splitArray = jdbcSourceSplits.toArray(new JdbcSourceSplit[0]);
        Assertions.assertEquals("id", splitArray[0].getSplitKeyName());
        assertNumSplit(splitArray, "");

        // use tinyint column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_tinyint", 10);
        assertNumSplit(splitArray, "");

        // use tinyint_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_tinyint_unsigned", 10);
        configMap.put("partition_column", "c_tinyint_unsigned");
        assertNumSplit(splitArray, "");

        // use smallint column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_smallint", 10);
        configMap.put("partition_column", "c_smallint");
        assertNumSplit(splitArray, "");

        // use smallint_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_smallint_unsigned", 10);
        configMap.put("partition_column", "c_smallint_unsigned");
        assertNumSplit(splitArray, "");

        // use int column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_int", 10);
        configMap.put("partition_column", "c_int");
        assertNumSplit(splitArray, "");

        // use int column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_integer", 10);
        configMap.put("partition_column", "c_integer");
        assertNumSplit(splitArray, "");

        // use int_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_int_unsigned", 10);
        configMap.put("partition_column", "c_int_unsigned");
        assertNumSplit(splitArray, "");

        // use integer_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_integer_unsigned", 10);
        configMap.put("partition_column", "c_integer_unsigned");
        assertNumSplit(splitArray, "");

        // use int column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_mediumint", 10);
        configMap.put("partition_column", "c_mediumint");
        assertNumSplit(splitArray, "");

        // use int column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_mediumint_unsigned", 10);
        configMap.put("partition_column", "c_mediumint_unsigned");
        assertNumSplit(splitArray, "");

        // use bigint column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_bigint", 10);
        configMap.put("partition_column", "c_bigint");
        assertNumSplit(splitArray, "");

        // use bigint_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_bigint_unsigned", 10);
        configMap.put("partition_column", "c_bigint_unsigned");
        assertNumSplit(splitArray, "");

        // use decimal column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_decimal", 10);
        configMap.put("partition_column", "c_decimal");
        assertNumSplit(splitArray, "");

        // use decimal_unsigned column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_decimal_unsigned", 10);
        configMap.put("partition_column", "c_decimal_unsigned");
        assertNumSplit(splitArray, ".0000000000");

        // use double column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_double", 10);
        configMap.put("partition_column", "c_double");
        assertNumSplit(splitArray, ".1");

        // use unsigned double column to split
        splitArray = getCheckedSplitArray(configMap, table, "c_double_unsigned", 10);
        configMap.put("partition_column", "c_double_unsigned");
        assertNumSplit(splitArray, ".1");

        // use date column to split
        configMap.put("partition_column", "c_date");
        splitArray = getCheckedSplitArray(configMap, table, "c_date", 13);
        configMap.put("partition_column", "c_date");
        assertDateSplit(splitArray);

        configMap.put("split.string-strategy", "none");
        splitArray = getCheckedSplitArray(configMap, table, "c_varchar", 1);
        assertStringSingleSplit(splitArray);

        configMap.put("split.string-strategy", "hash");
        splitArray = getCheckedSplitArray(configMap, table, "c_varchar", 11);
        assertStringHashSplit(splitArray);

        configMap.put("split.string-strategy", "range");
        splitArray = getCheckedSplitArray(configMap, table, "c_varchar_bin", 11);
        assertStringRangeSplit(splitArray);

        configMap.put("split.string-strategy", "auto");
        splitArray = getCheckedSplitArray(configMap, table, "c_varchar_bin", 11);
        assertStringRangeSplit(splitArray);

        mySqlCatalog.close();
    }

    private JdbcSourceSplit[] getCheckedSplitArray(
            Map<String, Object> configMap, CatalogTable table, String splitKey, int splitNum)
            throws Exception {
        configMap.put("partition_column", splitKey);
        DynamicChunkSplitter splitter = getDynamicChunkSplitter(configMap);

        JdbcSourceTable jdbcSourceTable =
                JdbcSourceTable.builder()
                        .tablePath(TablePath.of(MYSQL_DATABASE, MYSQL_TABLE))
                        .catalogTable(table)
                        .partitionColumn(splitKey)
                        .build();
        Collection<JdbcSourceSplit> jdbcSourceSplits = splitter.generateSplits(jdbcSourceTable);
        Assertions.assertEquals(splitNum, jdbcSourceSplits.size());
        JdbcSourceSplit[] splitArray = jdbcSourceSplits.toArray(new JdbcSourceSplit[0]);
        Assertions.assertEquals(splitKey, splitArray[0].getSplitKeyName());
        return splitArray;
    }

    private void assertNumSplit(JdbcSourceSplit[] splitArray, String info) {
        for (int i = 0; i < splitArray.length; i++) {
            if (i == 0) {
                Assertions.assertNull(splitArray[i].getSplitStart());
                Assertions.assertEquals("10" + info, splitArray[i].getSplitEnd().toString());
                continue;
            }

            if (i == splitArray.length - 1 && i != 0) {
                Assertions.assertEquals(10 * i + info, splitArray[i].getSplitStart().toString());
                Assertions.assertNull(splitArray[i].getSplitEnd());
                continue;
            }

            Assertions.assertEquals(10 * i + info, splitArray[i].getSplitStart().toString());
            Assertions.assertEquals(10 * (i + 1) + info, splitArray[i].getSplitEnd().toString());
        }
    }

    private void assertDateSplit(JdbcSourceSplit[] splitArray) {
        for (int i = 0; i < splitArray.length; i++) {
            if (i == 0) {
                Assertions.assertNull(splitArray[i].getSplitStart());
                Assertions.assertEquals(
                        currentDateOld.plusDays(i * 9).toString(),
                        splitArray[i].getSplitEnd().toString());
                continue;
            }

            if (i == splitArray.length - 1 && i != 0) {
                Assertions.assertEquals(
                        currentDateOld.plusDays((i - 1) * 9).toString(),
                        splitArray[i].getSplitStart().toString());
                Assertions.assertNull(splitArray[i].getSplitEnd());
                continue;
            }

            Assertions.assertEquals(
                    currentDateOld.plusDays((i - 1) * 9).toString(),
                    splitArray[i].getSplitStart().toString());
            Assertions.assertEquals(
                    currentDateOld.plusDays(i * 9).toString(),
                    splitArray[i].getSplitEnd().toString());
        }
    }

    private void assertStringSingleSplit(JdbcSourceSplit[] splitArray) {
        Assertions.assertEquals(1, splitArray.length);
        Assertions.assertNull(splitArray[0].getSplitStart());
        Assertions.assertNull(splitArray[0].getSplitEnd());
    }

    private void assertStringHashSplit(JdbcSourceSplit[] splitArray) {
        Assertions.assertTrue(splitArray.length > 1);
        for (JdbcSourceSplit split : splitArray) {
            Assertions.assertTrue(split.getSplitStart() instanceof Integer);
            Assertions.assertNull(split.getSplitEnd());
        }
    }

    private void assertStringRangeSplit(JdbcSourceSplit[] splitArray) {
        Assertions.assertTrue(splitArray.length > 1);
        Assertions.assertNull(splitArray[0].getSplitStart());
        for (int i = 0; i < splitArray.length; i++) {
            if (i == splitArray.length - 1) {
                Assertions.assertNull(splitArray[i].getSplitEnd());
                continue;
            }
            Assertions.assertTrue(splitArray[i].getSplitEnd() instanceof String);
        }
    }

    @NotNull private DynamicChunkSplitter getDynamicChunkSplitter(Map<String, Object> configMap) {
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(configMap);
        JdbcSourceConfig sourceConfig = JdbcSourceConfig.of(readonlyConfig);
        DynamicChunkSplitter splitter = new DynamicChunkSplitter(sourceConfig);
        return splitter;
    }

    @NotNull private FixedChunkSplitter getFixedChunkSplitter(Map<String, Object> configMap) {
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(configMap);
        JdbcSourceConfig sourceConfig = JdbcSourceConfig.of(readonlyConfig);
        FixedChunkSplitter splitter = new FixedChunkSplitter(sourceConfig);
        return splitter;
    }

    @Override
    @AfterAll
    public void tearDown() throws Exception {
        if (mysql_container != null) {
            mysql_container.close();
        }
    }

    @Test
    public void testDynamicCharSplit() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
        configMap.put("driver", "com.mysql.cj.jdbc.Driver");
        configMap.put("user", MYSQL_USERNAME);
        configMap.put("password", MYSQL_PASSWORD);
        configMap.put("table_path", MYSQL_DATABASE + "." + MYSQL_TABLE);
        configMap.put("split.size", "10");
        configMap.put("split.string_split_mode", "charset_based");

        TablePath tablePathMySql = TablePath.of(MYSQL_DATABASE, MYSQL_TABLE);
        MySqlCatalog mySqlCatalog =
                new MySqlCatalog("mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null);
        mySqlCatalog.open();
        Assertions.assertTrue(mySqlCatalog.tableExists(tablePathMySql));
        CatalogTable table = mySqlCatalog.getTable(tablePathMySql);

        String[] charColumns = {
            "c_char", "c_varchar", "c_tinytext", "c_text", "c_mediumtext", "c_longtext"
        };

        for (String charColumn : charColumns) {
            try {
                LOG.info("Testing split on character column: {}", charColumn);
                configMap.put("partition_column", charColumn);
                DynamicChunkSplitter splitter = getDynamicChunkSplitter(configMap);

                JdbcSourceTable jdbcSourceTable =
                        JdbcSourceTable.builder()
                                .tablePath(TablePath.of(MYSQL_DATABASE, MYSQL_TABLE))
                                .catalogTable(table)
                                .partitionColumn(charColumn)
                                .build();

                Collection<JdbcSourceSplit> jdbcSourceSplits =
                        splitter.generateSplits(jdbcSourceTable);

                LOG.info(
                        "Split results for column {}: {} splits",
                        charColumn,
                        jdbcSourceSplits.size());
                int splitIndex = 0;
                for (JdbcSourceSplit split : jdbcSourceSplits) {
                    LOG.info(
                            "Split {}: key={}, start={}, end={}",
                            splitIndex++,
                            split.getSplitKeyName(),
                            split.getSplitStart(),
                            split.getSplitEnd());
                }

                if (!jdbcSourceSplits.isEmpty()) {
                    JdbcSourceSplit[] splitArray = jdbcSourceSplits.toArray(new JdbcSourceSplit[0]);
                    Assertions.assertEquals(charColumn, splitArray[0].getSplitKeyName());
                    printCharSplitBoundaries(splitArray);
                }
            } catch (Exception e) {
                LOG.error("Error splitting on column {}: {}", charColumn, e.getMessage(), e);
                Assertions.fail("Error splitting on column " + charColumn, e);
            }
        }

        mySqlCatalog.close();
    }

    @Test
    public void testFixedCharSplit() {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
        configMap.put("driver", "com.mysql.cj.jdbc.Driver");
        configMap.put("user", MYSQL_USERNAME);
        configMap.put("password", MYSQL_PASSWORD);
        configMap.put("table_path", MYSQL_DATABASE + "." + MYSQL_TABLE);
        configMap.put("split.string_split_mode", "charset_based");

        TablePath tablePathMySql = TablePath.of(MYSQL_DATABASE, MYSQL_TABLE);
        MySqlCatalog mySqlCatalog =
                new MySqlCatalog("mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null);
        mySqlCatalog.open();
        Assertions.assertTrue(mySqlCatalog.tableExists(tablePathMySql));
        CatalogTable table = mySqlCatalog.getTable(tablePathMySql);

        String[] charColumns = {
            "c_bigint", "c_varchar", "c_tinytext", "c_text", "c_mediumtext", "c_longtext", "c_char"
        };

        for (String charColumn : charColumns) {
            try {
                LOG.info("Testing split on character column: {}", charColumn);
                configMap.put("partition_column", charColumn);
                FixedChunkSplitter splitter = getFixedChunkSplitter(configMap);

                JdbcSourceTable jdbcSourceTable =
                        JdbcSourceTable.builder()
                                .tablePath(TablePath.of(MYSQL_DATABASE, MYSQL_TABLE))
                                .catalogTable(table)
                                .partitionColumn(charColumn)
                                .partitionNumber(10)
                                .build();

                Collection<JdbcSourceSplit> jdbcSourceSplits =
                        splitter.generateSplits(jdbcSourceTable);

                LOG.info(
                        "Split results for column {}: {} splits",
                        charColumn,
                        jdbcSourceSplits.size());
                int splitIndex = 0;
                for (JdbcSourceSplit split : jdbcSourceSplits) {
                    LOG.info(
                            "Split {}: key={}, start={}, end={}",
                            splitIndex++,
                            split.getSplitKeyName(),
                            split.getSplitStart(),
                            split.getSplitEnd());
                }
            } catch (Exception e) {
                LOG.error("Error splitting on column {}: {}", charColumn, e.getMessage(), e);
                Assertions.fail("Error splitting on column " + charColumn, e);
            }
        }

        mySqlCatalog.close();
    }

    @Test
    public void testSampleShardingAllowSwitch() throws Exception {
        Map<String, Object> baseConfig = new HashMap<>();
        baseConfig.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
        baseConfig.put("driver", "com.mysql.cj.jdbc.Driver");
        baseConfig.put("username", MYSQL_USERNAME);
        baseConfig.put("password", MYSQL_PASSWORD);
        baseConfig.put("table_path", MYSQL_DATABASE + "." + MYSQL_TABLE);
        baseConfig.put("split.size", "3");
        baseConfig.put("split.even-distribution.factor.upper-bound", 0.5d); // Forced uneven
        baseConfig.put("split.sample-sharding.threshold", 10);
        TablePath tablePathMySql = TablePath.of(MYSQL_DATABASE, MYSQL_TABLE);
        MySqlCatalog mySqlCatalog =
                new MySqlCatalog("mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null);
        mySqlCatalog.open();
        CatalogTable table = mySqlCatalog.getTable(tablePathMySql);
        JdbcSourceTable jdbcSourceTable =
                JdbcSourceTable.builder().tablePath(tablePathMySql).catalogTable(table).build();

        // enable default true
        Map<String, Object> enabledConfig = new HashMap<>(baseConfig);
        Collection<JdbcSourceSplit> enabledSplits =
                getDynamicChunkSplitter(enabledConfig).generateSplits(jdbcSourceTable);

        // enable set is false
        Map<String, Object> disabledConfig = new HashMap<>(baseConfig);
        disabledConfig.put("split.allow-sampling", false);
        Collection<JdbcSourceSplit> disabledSplits =
                getDynamicChunkSplitter(disabledConfig).generateSplits(jdbcSourceTable);

        Assertions.assertFalse(enabledSplits.isEmpty(), "Enabled splits should not be empty");
        Assertions.assertFalse(disabledSplits.isEmpty(), "Disabled splits should not be empty");
        LOG.info("Sample sharding enabled: {} splits", enabledSplits.size());
        LOG.info("Sample sharding disabled: {} splits", disabledSplits.size());

        Assertions.assertNotEquals(
                enabledSplits.size(),
                disabledSplits.size(),
                "Enable and disable should produce different split counts");
        mySqlCatalog.close();
    }

    private void printCharSplitBoundaries(JdbcSourceSplit[] splitArray) {
        LOG.info("Character column split boundaries:");
        for (int i = 0; i < splitArray.length; i++) {
            Object start = splitArray[i].getSplitStart();
            Object end = splitArray[i].getSplitEnd();

            LOG.info(
                    "Split {}: start={}, end={}",
                    i,
                    start == null ? "NULL" : "'" + start.toString() + "'",
                    end == null ? "NULL" : "'" + end.toString() + "'");

            if (i == 0) {
                Assertions.assertNull(start, "First split should start with NULL");
            }

            if (i == splitArray.length - 1) {
                Assertions.assertNull(end, "Last split should end with NULL");
            }

            if (i > 0 && i < splitArray.length - 1) {
                Assertions.assertNotNull(start, "Middle split should have non-null start");
                Assertions.assertNotNull(end, "Middle split should have non-null end");
            }
        }
    }

    @Test
    public void testFixedNumericSplitsReadAllRows() throws Exception {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + MYSQL_DATABASE
                            + ".fixed_numeric_uneven (id BIGINT PRIMARY KEY)");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO "
                                        + MYSQL_DATABASE
                                        + ".fixed_numeric_uneven (id) VALUES (?)")) {
                    for (int id = 0; id <= 2002; id++) {
                        insert.setLong(1, id);
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }

                Map<String, Object> configMap = new HashMap<>();
                configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
                configMap.put("driver", "com.mysql.cj.jdbc.Driver");
                configMap.put("username", MYSQL_USERNAME);
                configMap.put("password", MYSQL_PASSWORD);
                configMap.put(
                        "query", "SELECT id FROM " + MYSQL_DATABASE + ".fixed_numeric_uneven");
                configMap.put("partition_column", "id");

                TablePath tablePath = TablePath.of(MYSQL_DATABASE, "fixed_numeric_uneven");
                try (MySqlCatalog mySqlCatalog =
                                new MySqlCatalog(
                                        "mysql",
                                        MYSQL_USERNAME,
                                        MYSQL_PASSWORD,
                                        mysqlUrlInfo,
                                        null);
                        FixedChunkSplitter splitter = getFixedChunkSplitter(configMap)) {
                    mySqlCatalog.open();
                    CatalogTable table = mySqlCatalog.getTable(tablePath);
                    JdbcSourceTable jdbcSourceTable =
                            JdbcSourceTable.builder()
                                    .tablePath(tablePath)
                                    .catalogTable(table)
                                    .query(
                                            "SELECT id FROM "
                                                    + MYSQL_DATABASE
                                                    + ".fixed_numeric_uneven")
                                    .partitionColumn("id")
                                    .partitionNumber(1000)
                                    .partitionStart("1")
                                    .partitionEnd("2001")
                                    .build();

                    Set<Long> uniqueIds = new HashSet<>();
                    for (JdbcSourceSplit split : splitter.generateSplits(jdbcSourceTable)) {
                        try (PreparedStatement splitStatement =
                                        splitter.generateSplitStatement(
                                                split, table.getTableSchema());
                                ResultSet resultSet = splitStatement.executeQuery()) {
                            while (resultSet.next()) {
                                long id = resultSet.getLong(1);
                                Assertions.assertTrue(
                                        id >= 1 && id <= 2001, "id out of range: " + id);
                                Assertions.assertTrue(uniqueIds.add(id), "duplicated id: " + id);
                            }
                        }
                    }
                    Assertions.assertEquals(2001, uniqueIds.size());
                }
            } finally {
                statement.execute(
                        "DROP TABLE IF EXISTS " + MYSQL_DATABASE + ".fixed_numeric_uneven");
            }
        }
    }

    /**
     * Range split queries never match NULL, so the automatic selection must not split by a nullable
     * unique key: a table with only such a key is read as one split, and a table that also has a
     * NOT NULL unique key is split by that one. Every row is read once in both cases.
     */
    @Test
    public void testNullableUniqueKeyIsNotChosenAsSplitKey() throws Exception {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            String nullableOnly = "nullable_unique_key_only";
            String withNotNull = "nullable_and_not_null_unique_keys";
            try {
                // No primary key; the unique key code is nullable and holds 10 NULL values.
                statement.execute(
                        "CREATE TABLE "
                                + MYSQL_DATABASE
                                + "."
                                + nullableOnly
                                + " (id INT NOT NULL, code INT NULL, UNIQUE KEY uk_code (code))");
                statement.execute(
                        "CREATE TABLE "
                                + MYSQL_DATABASE
                                + "."
                                + withNotNull
                                + " (id INT NOT NULL, code INT NULL, no INT NOT NULL,"
                                + " UNIQUE KEY uk_code (code), UNIQUE KEY uk_no (no))");
                insertRowsWithNullCodes(connection, nullableOnly, false);
                insertRowsWithNullCodes(connection, withNotNull, true);

                Map<String, Object> configMap = new HashMap<>();
                configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
                configMap.put("driver", "com.mysql.cj.jdbc.Driver");
                configMap.put("username", MYSQL_USERNAME);
                configMap.put("password", MYSQL_PASSWORD);
                configMap.put("split.size", "10");

                try (MySqlCatalog mySqlCatalog =
                                new MySqlCatalog(
                                        "mysql",
                                        MYSQL_USERNAME,
                                        MYSQL_PASSWORD,
                                        mysqlUrlInfo,
                                        null);
                        DynamicChunkSplitter splitter = getDynamicChunkSplitter(configMap)) {
                    mySqlCatalog.open();

                    Collection<JdbcSourceSplit> splits =
                            readEveryIdOnce(splitter, mySqlCatalog, nullableOnly);
                    Assertions.assertEquals(1, splits.size());
                    Assertions.assertNull(splits.iterator().next().getSplitKeyName());

                    splits = readEveryIdOnce(splitter, mySqlCatalog, withNotNull);
                    Assertions.assertTrue(splits.size() > 1, "splits: " + splits.size());
                    for (JdbcSourceSplit split : splits) {
                        Assertions.assertEquals("no", split.getSplitKeyName());
                    }
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + nullableOnly);
                statement.execute("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + withNotNull);
            }
        }
    }

    /**
     * The default-on hash chunk cap must not change which rows a String-split source reads. With
     * {@code split.size = 10} and 100 rows MySQL plans 11 hash chunks; an explicit plugin {@code
     * parallelism = 4} caps them at 4 chunks with residues 0..3, while the opt-out and the absent
     * plugin parallelism keep the 11 chunks. Every id is read exactly once in all three plans.
     */
    @Test
    public void testStringHashSplitsCapAtExplicitPluginParallelism() throws Exception {
        String tableName = "hash_shard_cap_string";
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + MYSQL_DATABASE
                            + "."
                            + tableName
                            + " (id INT NOT NULL, code VARCHAR(32) NOT NULL, PRIMARY KEY (id))");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO "
                                        + MYSQL_DATABASE
                                        + "."
                                        + tableName
                                        + " VALUES (?, ?)")) {
                    for (int id = 1; id <= 100; id++) {
                        insert.setInt(1, id);
                        insert.setString(2, String.format("code%05d", id));
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }
                statement.execute("ANALYZE TABLE " + MYSQL_DATABASE + "." + tableName);

                Map<String, Object> configMap = new HashMap<>();
                configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
                configMap.put("driver", "com.mysql.cj.jdbc.Driver");
                configMap.put("user", MYSQL_USERNAME);
                configMap.put("password", MYSQL_PASSWORD);
                configMap.put("table_path", MYSQL_DATABASE + "." + tableName);
                configMap.put("partition_column", "code");
                configMap.put("split.string-strategy", "hash");
                configMap.put("split.size", "10");

                TablePath tablePath = TablePath.of(MYSQL_DATABASE, tableName);
                try (MySqlCatalog mySqlCatalog =
                        new MySqlCatalog(
                                "mysql", MYSQL_USERNAME, MYSQL_PASSWORD, mysqlUrlInfo, null)) {
                    mySqlCatalog.open();
                    CatalogTable table = mySqlCatalog.getTable(tablePath);

                    configMap.put("parallelism", 4);
                    Collection<JdbcSourceSplit> cappedSplits =
                            readEveryIdOnceByStringKey(configMap, table, tablePath, 100);
                    Assertions.assertEquals(4, cappedSplits.size());
                    Assertions.assertEquals(
                            new HashSet<>(Arrays.asList(0, 1, 2, 3)), splitResidues(cappedSplits));

                    configMap.put("split.hash-shard-parallelism-cap", false);
                    Collection<JdbcSourceSplit> optedOutSplits =
                            readEveryIdOnceByStringKey(configMap, table, tablePath, 100);
                    Assertions.assertTrue(
                            optedOutSplits.size() > cappedSplits.size(),
                            "the opt-out must keep the uncapped chunk count, but planned "
                                    + optedOutSplits.size());
                    Assertions.assertEquals(
                            11,
                            optedOutSplits.size(),
                            "split.size 10 over 100 rows must keep the prior 11 hash chunks");

                    configMap.remove("split.hash-shard-parallelism-cap");
                    configMap.remove("parallelism");
                    Collection<JdbcSourceSplit> envParallelismOnlySplits =
                            readEveryIdOnceByStringKey(configMap, table, tablePath, 100);
                    Assertions.assertEquals(
                            optedOutSplits.size(),
                            envParallelismOnlySplits.size(),
                            "an env-only parallelism must not change the planned chunk count");
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + tableName);
            }
        }
    }

    /**
     * Plans the hash chunks of a String partition column from real MySQL metadata, runs every
     * split, and asserts each expected id is read exactly once: a duplicate fails at once, a row
     * that no split reads fails the final count.
     */
    private Collection<JdbcSourceSplit> readEveryIdOnceByStringKey(
            Map<String, Object> configMap, CatalogTable table, TablePath tablePath, int rowCount)
            throws Exception {
        try (DynamicChunkSplitter splitter = getDynamicChunkSplitter(configMap)) {
            Collection<JdbcSourceSplit> splits =
                    splitter.generateSplits(
                            JdbcSourceTable.builder()
                                    .tablePath(tablePath)
                                    .catalogTable(table)
                                    .partitionColumn("code")
                                    .build());
            Set<Integer> ids = new HashSet<>();
            for (JdbcSourceSplit split : splits) {
                Assertions.assertEquals("code", split.getSplitKeyName());
                try (PreparedStatement splitStatement =
                                splitter.generateSplitStatement(split, table.getTableSchema());
                        ResultSet resultSet = splitStatement.executeQuery()) {
                    while (resultSet.next()) {
                        int id = resultSet.getInt("id");
                        Assertions.assertTrue(ids.add(id), "duplicated id: " + id);
                    }
                }
            }
            Assertions.assertEquals(rowCount, ids.size(), "every row must be read exactly once");
            return splits;
        }
    }

    private Set<Integer> splitResidues(Collection<JdbcSourceSplit> splits) {
        Set<Integer> residues = new HashSet<>();
        for (JdbcSourceSplit split : splits) {
            Assertions.assertTrue(
                    split.getSplitStart() instanceof Integer,
                    "a hash chunk must carry its residue as an Integer");
            Assertions.assertTrue(residues.add((Integer) split.getSplitStart()));
        }
        return residues;
    }

    /** Inserts ids 1 to 100; every tenth row has a NULL code. */
    private void insertRowsWithNullCodes(Connection connection, String table, boolean withNo)
            throws SQLException {
        String sql =
                "INSERT INTO "
                        + MYSQL_DATABASE
                        + "."
                        + table
                        + (withNo ? " VALUES (?, ?, ?)" : " VALUES (?, ?)");
        try (PreparedStatement insert = connection.prepareStatement(sql)) {
            for (int id = 1; id <= 100; id++) {
                insert.setInt(1, id);
                insert.setObject(2, id % 10 == 0 ? null : id);
                if (withNo) {
                    insert.setInt(3, id);
                }
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    /**
     * Plans the splits of a table filled by {@link #insertRowsWithNullCodes} from its real MySQL
     * catalog metadata, runs the query of every split, and asserts that each of the 100 ids is read
     * exactly once: a duplicate fails at once, a row that no split reads fails the final count.
     *
     * @return the planned splits, so the caller can check which split key was chosen
     */
    private Collection<JdbcSourceSplit> readEveryIdOnce(
            DynamicChunkSplitter splitter, MySqlCatalog catalog, String tableName)
            throws Exception {
        TablePath tablePath = TablePath.of(MYSQL_DATABASE, tableName);
        CatalogTable table = catalog.getTable(tablePath);
        Collection<JdbcSourceSplit> splits =
                splitter.generateSplits(
                        JdbcSourceTable.builder().tablePath(tablePath).catalogTable(table).build());
        Set<Integer> ids = new HashSet<>();
        for (JdbcSourceSplit split : splits) {
            try (PreparedStatement splitStatement =
                            splitter.generateSplitStatement(split, table.getTableSchema());
                    ResultSet resultSet = splitStatement.executeQuery()) {
                while (resultSet.next()) {
                    int id = resultSet.getInt("id");
                    Assertions.assertTrue(ids.add(id), "duplicated id: " + id);
                }
            }
        }
        Assertions.assertEquals(100, ids.size(), tableName);
        return splits;
    }

    // The charset_based string splitter encodes MIN/MAX of the partition column into a number and
    // decodes the interior boundaries back to strings. Under tr-TR a bare toLowerCase() turns the
    // I of "I1" into a dotless i (U+0131), and CollationBasedSplitter#charToIndex maps any
    // character outside the collation sequence to index 0 - the same index as the padding
    // character - so the encoded range collapses and every interior bound decodes to a string that
    // starts with the U+0001 placeholder instead of "i".
    //
    // Asserting on the rows read cannot see that: the first split still starts at the literal MIN
    // and the last still ends at the literal MAX, so every row is read exactly once and only the
    // boundaries move. This test therefore compares the generated boundaries under Locale.ROOT and
    // under tr-TR, and keeps the row identity check as an extra guard.
    @Test
    public void testFixedStringSplitBoundsAreLocaleIndependent() throws Exception {
        String tableName = "fixed_string_locale";
        String qualifiedTable = MYSQL_DATABASE + "." + tableName;
        List<String> ids =
                Arrays.asList(
                        "I1", "i2", "I3", "i4", "I5", "i6", "I7", "i8", "I9", "i10", "I11", "i12",
                        "i13", "i14", "I15", "i16", "I17", "i18", "I19", "i20");
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + qualifiedTable
                            + " (id VARCHAR(32) PRIMARY KEY) COLLATE utf8mb4_general_ci");
            try {
                try (PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO " + qualifiedTable + " (id) VALUES (?)")) {
                    for (String id : ids) {
                        insert.setString(1, id);
                        insert.addBatch();
                    }
                    insert.executeBatch();
                }

                String query = "SELECT id FROM " + qualifiedTable;
                Map<String, Object> configMap = new HashMap<>();
                configMap.put("url", mysqlUrlInfo.getUrlWithDatabase().get());
                configMap.put("driver", "com.mysql.cj.jdbc.Driver");
                configMap.put("username", MYSQL_USERNAME);
                configMap.put("password", MYSQL_PASSWORD);
                configMap.put("query", query);
                configMap.put("partition_column", "id");
                configMap.put("split.string_split_mode", "charset_based");
                // isCaseInsensitive is not read from the table collation: FixedChunkSplitter asks
                // JdbcDialect#getCollationSequence for the ASCII order of the connection and treats
                // a sequence that contains an "aa"-like pair as case insensitive. Pinning the
                // collation here keeps that decision deterministic (the server default may not tie
                // A with a) and documents which collation the fixture actually exercises. The
                // table collation above still drives the MIN/MAX ordering the fixture relies on.
                configMap.put("split.string_split_mode_collate", "utf8mb4_general_ci");

                TablePath tablePath = TablePath.of(MYSQL_DATABASE, tableName);
                try (MySqlCatalog mySqlCatalog =
                                new MySqlCatalog(
                                        "mysql",
                                        MYSQL_USERNAME,
                                        MYSQL_PASSWORD,
                                        mysqlUrlInfo,
                                        null);
                        FixedChunkSplitter splitter = getFixedChunkSplitter(configMap)) {
                    // MySqlCatalog is fixed in the sibling PR, so read the catalog table before the
                    // default locale is switched: only the split generation below has to run under
                    // tr-TR.
                    mySqlCatalog.open();
                    CatalogTable table = mySqlCatalog.getTable(tablePath);
                    JdbcSourceTable jdbcSourceTable =
                            JdbcSourceTable.builder()
                                    .tablePath(tablePath)
                                    .catalogTable(table)
                                    .query(query)
                                    .partitionColumn("id")
                                    .partitionNumber(4)
                                    .build();

                    List<JdbcSourceSplit> rootSplits;
                    List<String> rootBounds;
                    List<String> turkishBounds;
                    Map<String, Integer> readCounts = new HashMap<>();
                    int splitCount = 0;
                    Locale base = Locale.getDefault();
                    Locale display = Locale.getDefault(Locale.Category.DISPLAY);
                    Locale format = Locale.getDefault(Locale.Category.FORMAT);
                    try {
                        Locale.setDefault(Locale.ROOT);
                        rootSplits = new ArrayList<>(splitter.generateSplits(jdbcSourceTable));
                        rootBounds = splitBounds(rootSplits);

                        Locale.setDefault(new Locale("tr", "TR"));
                        Collection<JdbcSourceSplit> turkishSplits =
                                splitter.generateSplits(jdbcSourceTable);
                        turkishBounds = splitBounds(turkishSplits);
                        for (JdbcSourceSplit split : turkishSplits) {
                            splitCount++;
                            try (PreparedStatement splitStatement =
                                            splitter.generateSplitStatement(
                                                    split, table.getTableSchema());
                                    ResultSet resultSet = splitStatement.executeQuery()) {
                                while (resultSet.next()) {
                                    readCounts.merge(resultSet.getString(1), 1, Integer::sum);
                                }
                            }
                        }
                    } finally {
                        Locale.setDefault(base);
                        Locale.setDefault(Locale.Category.DISPLAY, display);
                        Locale.setDefault(Locale.Category.FORMAT, format);
                    }

                    Assertions.assertEquals(
                            rootBounds,
                            turkishBounds,
                            "split bounds depend on the JVM default locale");
                    for (int i = 0; i < rootSplits.size(); i++) {
                        if (i > 0) {
                            assertFoldedBound(rootSplits.get(i).getSplitStart());
                        }
                        if (i < rootSplits.size() - 1) {
                            assertFoldedBound(rootSplits.get(i).getSplitEnd());
                        }
                    }
                    Assertions.assertTrue(
                            splitCount > 1, "expected more than one split, got " + splitCount);
                    Assertions.assertEquals(
                            ids.size(),
                            readCounts.size(),
                            "row identities read across splits differ: " + readCounts.keySet());
                    for (String id : ids) {
                        Assertions.assertEquals(
                                1,
                                readCounts.getOrDefault(id, 0),
                                "row " + id + " was not read exactly once");
                    }
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + qualifiedTable);
            }
        }
    }

    private static List<String> splitBounds(FixedChunkSplitter splitter, JdbcSourceTable table)
            throws Exception {
        return splitBounds(splitter.generateSplits(table));
    }

    private static List<String> splitBounds(Collection<JdbcSourceSplit> splits) {
        List<String> bounds = new ArrayList<>();
        for (JdbcSourceSplit split : splits) {
            bounds.add(split.getSplitStart() + ".." + split.getSplitEnd());
        }
        return bounds;
    }

    private static void assertFoldedBound(Object bound) {
        Assertions.assertNotNull(bound, "generated interior bound must not be null");
        String text = bound.toString();
        Assertions.assertEquals(
                text.toLowerCase(Locale.ROOT),
                text,
                "interior bound " + text + " is not folded to the case insensitive sequence");
    }
}
