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

package org.apache.seatunnel.connectors.seatunnel.jdbc;

import org.apache.seatunnel.shade.com.google.common.collect.Lists;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.oceanbase.OceanBaseMySqlCatalog;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.PullPolicy;
import org.testcontainers.oceanbase.OceanBaseCEContainer;
import org.testcontainers.utility.DockerLoggerFactory;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public class JdbcOceanBaseMysqlIT extends JdbcOceanBaseITBase {

    private static final String IMAGE = "oceanbase/oceanbase-ce:latest";

    private static final String HOSTNAME = "e2e_oceanbase_mysql";
    private static final int PORT = 2881;
    private static final String USERNAME = "root@test";
    private static final String PASSWORD = "";
    private static final String OCEANBASE_DATABASE = "seatunnel";
    private static final String OCEANBASE_CATALOG_DATABASE = "seatunnel_catalog";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName(OCEANBASE_DRIVER_CLASS)
                            .copyTo(container, "/tmp/seatunnel/plugins/Jdbc/lib");

    @Override
    List<String> configFile() {
        return Lists.newArrayList("/jdbc_oceanbase_mysql_source_and_sink.conf");
    }

    @Override
    JdbcCase getJdbcCase() {
        Map<String, String> containerEnv = new HashMap<>();
        String jdbcUrl =
                String.format(OCEANBASE_JDBC_TEMPLATE, dbServer.getMappedPort(PORT), "test");
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable(OCEANBASE_DATABASE, OCEANBASE_SOURCE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(IMAGE)
                .networkAliases(HOSTNAME)
                .containerEnv(containerEnv)
                .driverClass(OCEANBASE_DRIVER_CLASS)
                .host(HOST)
                .port(PORT)
                .localPort(dbServer.getMappedPort(PORT))
                .jdbcTemplate(OCEANBASE_JDBC_TEMPLATE)
                .jdbcUrl(jdbcUrl)
                .userName(USERNAME)
                .password(PASSWORD)
                .database(OCEANBASE_DATABASE)
                .sourceTable(OCEANBASE_SOURCE)
                .sinkTable(OCEANBASE_SINK)
                .catalogDatabase(OCEANBASE_CATALOG_DATABASE)
                .catalogTable(OCEANBASE_CATALOG_TABLE)
                .createSql(createSqlTemplate())
                .configFile(configFile())
                .insertSql(insertSql)
                .testData(testDataSet)
                .build();
    }

    @Override
    protected void createSchemaIfNeeded() {
        String sql = "CREATE DATABASE IF NOT EXISTS " + OCEANBASE_DATABASE;
        try {
            connection.prepareStatement(sql).executeUpdate();
        } catch (Exception e) {
            throw new SeaTunnelRuntimeException(
                    JdbcITErrorCode.CREATE_TABLE_FAILED, "Fail to execute sql " + sql, e);
        }
    }

    @Override
    String createSqlTemplate() {
        return "CREATE TABLE IF NOT EXISTS %s\n"
                + "(\n"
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
                + "    UNIQUE KEY (c_int)\n"
                + ");";
    }

    @Override
    String[] getFieldNames() {
        return new String[] {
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
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames = getFieldNames();

        List<SeaTunnelRow> rows = new ArrayList<>();
        BigDecimal bigintValue = new BigDecimal("2844674407371055000");
        BigDecimal decimalValue = new BigDecimal("999999999999999999999999999899");
        for (int i = 0; i < 100; i++) {
            byte byteArr = Integer.valueOf(i).byteValue();
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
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

    @Override
    String getFullTableName(String tableName) {
        return buildTableInfoWithSchema(OCEANBASE_DATABASE, tableName);
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/10451">#10451</a>.
     *
     * <p>An ENUM value list containing the word "unsigned" used to be read as the UNSIGNED
     * attribute of the column. The catalog then handed {@code ENUM UNSIGNED} to the type converter,
     * which has no mapping for it, so discovery of the whole table failed.
     *
     * <p>The MySQL variant of this test also covers a SET column. {@code
     * OceanBaseMySqlTypeConverter} has no SET mapping at all, so a SET column cannot be discovered
     * on OceanBase either way and only the ENUM shape is exercised here.
     */
    @Test
    public void testEnumColumnWithUnsignedWordInValueList() throws SQLException {
        String tableName = "enum_unsigned_source";
        String createSql =
                "CREATE TABLE IF NOT EXISTS `"
                        + OCEANBASE_DATABASE
                        + "`.`"
                        + tableName
                        + "` ("
                        + "  `c_int` int DEFAULT NULL,"
                        + "  `c_int_unsigned` int unsigned DEFAULT NULL,"
                        + "  `c_enum` enum('unsigned','other') DEFAULT NULL)";
        try (Statement statement = connection.createStatement()) {
            statement.execute(createSql);
            try {
                TableSchema tableSchema =
                        catalog.getTable(TablePath.of(OCEANBASE_DATABASE, tableName))
                                .getTableSchema();

                // The synthetic " UNSIGNED" suffix must not be attached to the ENUM column anymore.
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
                        "DROP TABLE IF EXISTS `" + OCEANBASE_DATABASE + "`.`" + tableName + "`");
            }
        }
    }

    /**
     * OceanBase reports {@code DATA_TYPE} in lower case, for example {@code int} or {@code
     * datetime}. Under {@code tr-TR} and {@code az-AZ}, upper casing it with the default locale
     * gave {@code İNT}, which matched no type, so reading the table from the catalog failed.
     */
    @Test
    public void testCatalogReadsColumnTypesUnderTurkishLocale() throws SQLException {
        String tableName = "locale_type_source";
        String createSql =
                "CREATE TABLE IF NOT EXISTS `"
                        + OCEANBASE_DATABASE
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
                            catalog.getTable(TablePath.of(OCEANBASE_DATABASE, tableName))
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
                        "DROP TABLE IF EXISTS `" + OCEANBASE_DATABASE + "`.`" + tableName + "`");
            }
        }
    }

    /**
     * A table created from another MySQL mode table must keep its column types. They used to be
     * converted, for example {@code varchar(64)} to {@code TEXT}, which cannot be a primary key
     * without a length.
     */
    @Test
    public void testCreateTableKeepsSourceColumnTypes() throws SQLException {
        TablePath source = TablePath.of(OCEANBASE_DATABASE, "column_type_source");
        TablePath sink = TablePath.of(OCEANBASE_DATABASE, "column_type_sink");
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + source.getFullName()
                            + " (`c_code` varchar(64) NOT NULL,"
                            + " `c_json` json DEFAULT NULL,"
                            + " `c_int_unsigned` int(10) unsigned DEFAULT NULL,"
                            + " `c_char` char(10) DEFAULT NULL,"
                            + " `c_enum` enum('a','b') DEFAULT NULL,"
                            + " `c_text` text,"
                            + " PRIMARY KEY (`c_code`),"
                            + " KEY `idx_text` (`c_text`(100)))");
            try {
                CatalogTable sourceTable = catalog.getTable(source);
                catalog.createTable(sink, sourceTable, false, true);

                TableSchema expected = sourceTable.getTableSchema();
                TableSchema actual = catalog.getTable(sink).getTableSchema();
                Assertions.assertEquals(
                        expected.getPrimaryKey().getColumnNames(),
                        actual.getPrimaryKey().getColumnNames());
                Assertions.assertEquals(
                        expected.getConstraintKeys().size(), actual.getConstraintKeys().size());
                for (Column column : expected.getColumns()) {
                    Assertions.assertEquals(
                            column.getSourceType(),
                            actual.getColumn(column.getName()).getSourceType(),
                            column.getName());
                }
            } finally {
                statement.execute("DROP TABLE IF EXISTS " + sink.getFullName());
                statement.execute("DROP TABLE IF EXISTS " + source.getFullName());
            }
        }
    }

    @Override
    OceanBaseCEContainer initContainer() {
        return new OceanBaseCEContainer(IMAGE)
                .withEnv("MODE", "slim")
                .withEnv("OB_DATAFILE_SIZE", "2G")
                .withNetwork(NETWORK)
                .withNetworkAliases(HOSTNAME)
                .withExposedPorts(PORT)
                .withImagePullPolicy(PullPolicy.alwaysPull())
                .waitingFor(Wait.forLogMessage(".*boot success!.*", 1))
                .withStartupTimeout(Duration.ofMinutes(5))
                .withLogConsumer(new Slf4jLogConsumer(DockerLoggerFactory.getLogger(IMAGE)));
    }

    @Override
    protected void initCatalog() {
        catalog =
                new OceanBaseMySqlCatalog(
                        "oceanbase",
                        USERNAME,
                        PASSWORD,
                        JdbcUrlUtil.getUrlInfo(
                                jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost())),
                        null);
        catalog.open();
    }
}
