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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.common.utils.JdbcUrlUtil;
import org.apache.seatunnel.connectors.seatunnel.jdbc.catalog.db2.DB2Catalog;
import org.apache.seatunnel.connectors.seatunnel.jdbc.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.ChunkSplitter;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.jdbc.source.JdbcSourceTable;
import org.apache.seatunnel.connectors.seatunnel.jdbc.utils.JdbcCatalogUtils;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Db2Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.LogMessageWaitStrategy;
import org.testcontainers.utility.DockerLoggerFactory;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class JdbcDb2IT extends AbstractJdbcIT {

    private static final String DB2_CONTAINER_HOST = "db2-e2e";

    protected static final String DB2_DATABASE = "E2E";
    protected static final String DB2_SOURCE = "SOURCE";
    protected static final String DB2_SINK = "SINK";
    private static final String VIEW_SOURCE = "E2E_VIEW_SOURCE";
    private static final String VIEW_SINK = "E2E_VIEW_SINK";
    private static final List<String> VIEW_COLUMNS = Arrays.asList("C_INT", "C_VARCHAR", "C_DATE");

    private static final String DB2_URL = "jdbc:db2://" + HOST + ":%s/%s";

    private static final String DRIVER_CLASS = "com.ibm.db2.jcc.DB2Driver";

    private static final List<String> CONFIG_FILE =
            Lists.newArrayList("/jdbc_db2_source_and_sink.conf");

    /**
     * Keep the tag aligned with Testcontainers' validated default instead of relying on {@code
     * latest}, whose startup behavior is not stable enough for CI.
     */
    private static final String DB2_IMAGE = "ibmcom/db2:11.5.0.0a";

    private static final int PORT = 50000;
    private static final int LOCAL_PORT = 50000;
    private static final String DB2_USER = "db2inst1";
    private static final String DB2_PASSWORD = "123456";

    private static final String CREATE_SQL =
            "create table %s\n"
                    + "(\n"
                    + "    C_BOOLEAN          BOOLEAN,\n"
                    + "    C_SMALLINT         SMALLINT,\n"
                    + "    C_INT              INTEGER,\n"
                    + "    C_INTEGER          INTEGER,\n"
                    + "    C_BIGINT           BIGINT,\n"
                    + "    C_DECIMAL          DECIMAL(5),\n"
                    + "    C_DEC              DECIMAL(5),\n"
                    + "    C_NUMERIC          DECIMAL(5),\n"
                    + "    C_NUM              DECIMAL(5),\n"
                    + "    C_REAL             REAL,\n"
                    + "    C_FLOAT            DOUBLE,\n"
                    + "    C_DOUBLE           DOUBLE,\n"
                    + "    C_DOUBLE_PRECISION DOUBLE,\n"
                    + "    C_CHAR             CHARACTER(1),\n"
                    + "    C_VARCHAR          VARCHAR(255),\n"
                    + "    C_BINARY           BINARY(1),\n"
                    + "    C_VARBINARY        VARBINARY(2048),\n"
                    + "    C_DATE             DATE,\n"
                    + "    \"c_int_2\"             INTEGER\n"
                    + ");\n";

    /** A source {@code table_path} may name a view, not only a table. */
    @TestTemplate
    public void testViewAsSourceTablePath(TestContainer container) throws Exception {
        assertViewReadThroughTablePath(
                container,
                "/jdbc_db2_view_source_to_sink.conf",
                createViewSql(),
                buildTableInfoWithSchema(DB2_DATABASE, VIEW_SOURCE),
                buildTableInfoWithSchema(DB2_DATABASE, VIEW_SINK));
    }

    @Test
    public void testCatalogResolvesView() throws Exception {
        String jdbcUrl = jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost());
        assertCatalogResolvesView(
                new DB2Catalog(
                        "db2",
                        jdbcCase.getUserName(),
                        jdbcCase.getPassword(),
                        JdbcUrlUtil.getUrlInfo(jdbcUrl),
                        DB2_DATABASE,
                        null),
                createViewSql(),
                buildTableInfoWithSchema(DB2_DATABASE, VIEW_SOURCE),
                TablePath.of(DB2_DATABASE, DB2_DATABASE, VIEW_SOURCE),
                VIEW_COLUMNS);
    }

    /** DECFLOAT is mapped to DOUBLE, but a DECFLOAT value can be larger than any double. */
    @Test
    public void testDecfloatPartitionColumnReadsEveryRow() throws Exception {
        String table = buildTableInfoWithSchema(DB2_DATABASE, "DECFLOAT_SPLIT");
        Map<Integer, BigDecimal> expected = new HashMap<>();
        expected.put(1, new BigDecimal("-2.5"));
        expected.put(2, new BigDecimal("0.1"));
        expected.put(3, new BigDecimal("7.25"));
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (ID INTEGER, PRICE DECFLOAT(34))");
            for (Map.Entry<Integer, BigDecimal> row : expected.entrySet()) {
                insertDecfloat(statement, table, row.getKey(), row.getValue());
            }
            connection.commit();
        }
        try {
            Assertions.assertEquals(3, assertDecfloatSplits(table, expected));

            BigDecimal aboveDouble = new BigDecimal("1E+400");
            expected.put(4, aboveDouble);
            try (Statement statement = connection.createStatement()) {
                insertDecfloat(statement, table, 4, aboveDouble);
                connection.commit();
            }
            Assertions.assertEquals(1, assertDecfloatSplits(table, expected));
        } finally {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE " + table);
                connection.commit();
            }
        }
    }

    private static void insertDecfloat(Statement statement, String table, int id, BigDecimal value)
            throws SQLException {
        statement.execute(
                String.format("INSERT INTO %s VALUES (%d, DECFLOAT('%s'))", table, id, value));
    }

    /** Reads the table through the splits of the source and returns their number. */
    private int assertDecfloatSplits(String table, Map<Integer, BigDecimal> expected)
            throws Exception {
        Map<String, Object> options = new HashMap<>();
        options.put("url", jdbcCase.getJdbcUrl().replace(HOST, dbServer.getHost()));
        options.put("driver", DRIVER_CLASS);
        options.put("username", DB2_USER);
        options.put("password", DB2_PASSWORD);
        options.put("query", "SELECT ID, PRICE FROM " + table);
        options.put("partition_column", "PRICE");
        options.put("partition_num", 3);
        JdbcSourceConfig config = JdbcSourceConfig.of(ReadonlyConfig.fromMap(options));
        JdbcSourceTable sourceTable =
                JdbcCatalogUtils.getTables(
                                config.getJdbcConnectionConfig(),
                                config.getTableConfigList(),
                                config.getMultiTableFailurePolicy())
                        .values()
                        .iterator()
                        .next();
        TableSchema schema = sourceTable.getCatalogTable().getTableSchema();
        Assertions.assertEquals(
                BasicType.DOUBLE_TYPE, schema.toPhysicalRowDataType().getFieldType(1));

        try (ChunkSplitter splitter = ChunkSplitter.create(config)) {
            Collection<JdbcSourceSplit> splits = splitter.generateSplits(sourceTable);
            Map<Integer, BigDecimal> actual = new HashMap<>();
            for (JdbcSourceSplit split : splits) {
                try (PreparedStatement statement = splitter.generateSplitStatement(split, schema);
                        ResultSet resultSet = statement.executeQuery()) {
                    while (resultSet.next()) {
                        int id = resultSet.getInt(1);
                        Assertions.assertNull(
                                actual.put(id, resultSet.getBigDecimal(2)),
                                "Row " + id + " was read twice");
                    }
                }
            }
            Assertions.assertEquals(expected.keySet(), actual.keySet());
            expected.forEach(
                    (id, value) -> Assertions.assertEquals(0, value.compareTo(actual.get(id))));
            return splits.size();
        }
    }

    private String createViewSql() {
        return "CREATE OR REPLACE VIEW "
                + buildTableInfoWithSchema(DB2_DATABASE, VIEW_SOURCE)
                + " AS SELECT "
                + String.join(", ", VIEW_COLUMNS)
                + " FROM "
                + buildTableInfoWithSchema(DB2_DATABASE, DB2_SOURCE);
    }

    @Override
    JdbcCase getJdbcCase() {
        Map<String, String> containerEnv = new HashMap<>();
        String jdbcUrl = String.format(DB2_URL, PORT, DB2_DATABASE);
        Pair<String[], List<SeaTunnelRow>> testDataSet = initTestData();
        String[] fieldNames = testDataSet.getKey();

        String insertSql = insertTable(DB2_DATABASE, DB2_SOURCE, fieldNames);

        return JdbcCase.builder()
                .dockerImage(DB2_IMAGE)
                .networkAliases(DB2_CONTAINER_HOST)
                .containerEnv(containerEnv)
                .driverClass(DRIVER_CLASS)
                .host(HOST)
                .port(PORT)
                .localPort(PORT)
                .jdbcTemplate(DB2_URL)
                .jdbcUrl(jdbcUrl)
                .userName(DB2_USER)
                .password(DB2_PASSWORD)
                .database(DB2_DATABASE)
                .sourceTable(DB2_SOURCE)
                .sinkTable(DB2_SINK)
                .createSql(CREATE_SQL)
                .sinkCreateSql(CREATE_SQL)
                .configFile(CONFIG_FILE)
                .insertSql(insertSql)
                .testData(testDataSet)
                .build();
    }

    @Override
    Pair<String[], List<SeaTunnelRow>> initTestData() {
        String[] fieldNames = {
            "C_BOOLEAN",
            "C_SMALLINT",
            "C_INT",
            "C_INTEGER",
            "C_BIGINT",
            "C_DECIMAL",
            "C_DEC",
            "C_NUMERIC",
            "C_NUM",
            "C_REAL",
            "C_FLOAT",
            "C_DOUBLE",
            "C_DOUBLE_PRECISION",
            "C_CHAR",
            "C_VARCHAR",
            "C_BINARY",
            "C_VARBINARY",
            "C_DATE",
            "c_int_2"
        };

        List<SeaTunnelRow> rows = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            SeaTunnelRow row =
                    new SeaTunnelRow(
                            new Object[] {
                                i % 2 == 0 ? Boolean.TRUE : Boolean.FALSE,
                                Short.valueOf("1"),
                                i,
                                i,
                                Long.parseLong("1"),
                                BigDecimal.valueOf(i, 0),
                                BigDecimal.valueOf(i, 18),
                                BigDecimal.valueOf(i, 18),
                                BigDecimal.valueOf(i, 18),
                                Float.parseFloat("1.1"),
                                Double.parseDouble("1.1"),
                                Double.parseDouble("1.1"),
                                Double.parseDouble("1.1"),
                                "f",
                                String.format("f1_%s", i),
                                "f".getBytes(),
                                "test".getBytes(),
                                Date.valueOf(LocalDate.now()),
                                i,
                            });
            rows.add(row);
        }
        return Pair.of(fieldNames, rows);
    }

    @Override
    protected GenericContainer<?> initContainer() {
        // The DB2 port becomes reachable before the instance can accept JDBC logins, and the
        // first-time initialization regularly exceeds the default 10 minute wait on slow runners.
        GenericContainer<?> container =
                new Db2Container(DB2_IMAGE)
                        .withExposedPorts(PORT)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(DB2_CONTAINER_HOST)
                        .withDatabaseName(DB2_DATABASE)
                        .withUsername(DB2_USER)
                        .withPassword(DB2_PASSWORD)
                        .waitingFor(
                                new LogMessageWaitStrategy()
                                        .withRegEx(".*Setup has completed\\..*")
                                        .withStartupTimeout(Duration.ofMinutes(20)))
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(DB2_IMAGE)))
                        .acceptLicense();
        return container;
    }

    @Override
    public String quoteIdentifier(String field) {
        return "\"" + field + "\"";
    }

    @Override
    public void clearTable(String schema, String table) {
        try (Statement statement = connection.createStatement()) {
            String truncate =
                    String.format(
                            "delete from %s where 1=1;", buildTableInfoWithSchema(schema, table));
            statement.execute(truncate);
            connection.commit();
        } catch (SQLException e) {
            try {
                connection.rollback();
            } catch (SQLException exception) {
                throw new SeaTunnelRuntimeException(JdbcITErrorCode.CLEAR_TABLE_FAILED, exception);
            }
            throw new SeaTunnelRuntimeException(JdbcITErrorCode.CLEAR_TABLE_FAILED, e);
        }
    }
}
