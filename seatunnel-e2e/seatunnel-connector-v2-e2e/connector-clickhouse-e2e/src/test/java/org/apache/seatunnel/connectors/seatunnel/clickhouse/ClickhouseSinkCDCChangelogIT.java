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

package org.apache.seatunnel.connectors.seatunnel.clickhouse;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.ClickHouseContainer;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class ClickhouseSinkCDCChangelogIT extends TestSuiteBase implements TestResource {
    private static final String CLICKHOUSE_DOCKER_IMAGE = "clickhouse/clickhouse-server:23.3.13.6";
    private static final String HOST = "clickhouse";
    private static final String DRIVER_CLASS = "com.clickhouse.jdbc.ClickHouseDriver";
    private static final String DATABASE = "default";
    private static final String SINK_TABLE = "sink_table";
    private ClickHouseContainer container;
    private Connection connection;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        this.container =
                new ClickHouseContainer(CLICKHOUSE_DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(8123)
                        .withLogConsumer(
                                new Slf4jLogConsumer(
                                        DockerLoggerFactory.getLogger(CLICKHOUSE_DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(this.container)).join();
        log.info("Clickhouse container started");
        Awaitility.given()
                .ignoreExceptions()
                .await()
                .atMost(360L, TimeUnit.SECONDS)
                .untilAsserted(this::initConnection);
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (this.connection != null) {
            this.connection.close();
        }
        if (this.container != null) {
            this.container.stop();
        }
    }

    @TestTemplate
    public void testClickhouseMergeTreeTable(TestContainer container) throws Exception {
        initializeClickhouseMergeTreeTable();

        Container.ExecResult execResult =
                container.executeJob("/clickhouse_sink_cdc_changelog_case1.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        checkSinkTableRows();
        dropSinkTable();
    }

    @TestTemplate
    public void testClickhouseMergeTreeTableWithEnableDelete(TestContainer container)
            throws Exception {
        initializeClickhouseMergeTreeTable();
        long startMicros = serverTimeMicros();

        Container.ExecResult execResult =
                container.executeJob("/clickhouse_sink_cdc_changelog_case2.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        Awaitility.given()
                .ignoreExceptions()
                .await()
                .atLeast(100L, TimeUnit.MILLISECONDS)
                .atMost(20L, TimeUnit.SECONDS)
                .untilAsserted(this::checkSinkTableRows);
        checkLightweightDelete(startMicros);
        dropSinkTable();
    }

    @TestTemplate
    public void testClickhouseReplacingMergeTreeTable(TestContainer container) throws Exception {
        initializeClickhouseReplacingMergeTreeTable();

        Container.ExecResult execResult =
                container.executeJob("/clickhouse_sink_cdc_changelog_case1.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        checkSinkTableRows();
        dropSinkTable();
    }

    @TestTemplate
    public void testClickhouseReplacingMergeTreeTableWithEnableDelete(TestContainer container)
            throws Exception {
        initializeClickhouseReplacingMergeTreeTable();
        long startMicros = serverTimeMicros();

        Container.ExecResult execResult =
                container.executeJob("/clickhouse_sink_cdc_changelog_case2.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        checkSinkTableRows();
        checkLightweightDelete(startMicros);
        dropSinkTable();
    }

    @TestTemplate
    public void testClickhouseCompositePrimary(TestContainer container) throws Exception {
        initializeClickhouseCompositePrimary();

        Container.ExecResult execResult = container.executeJob("/fake_to_clickhouse.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        checkSinkTableRows();
        dropSinkTable();
    }

    @TestTemplate
    public void testNullableKeyRowsAreNotReduced(TestContainer container) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE default.sink_nullable_key (code Nullable(Int32), marker String)"
                            + " ENGINE = MergeTree ORDER BY code SETTINGS allow_nullable_key = 1");
            try {
                Container.ExecResult result =
                        container.executeJob("/fake_to_clickhouse_nullable_key.conf");
                Assertions.assertEquals(0, result.getExitCode());

                Set<String> markers = new HashSet<>();
                int rowCount = 0;
                try (ResultSet rows =
                        statement.executeQuery("SELECT marker FROM default.sink_nullable_key")) {
                    while (rows.next()) {
                        markers.add(rows.getString(1));
                        rowCount++;
                    }
                }
                Assertions.assertEquals(3, rowCount);
                Assertions.assertEquals(
                        new HashSet<>(Arrays.asList("first", "second", "new")), markers);
            } finally {
                statement.execute("DROP TABLE default.sink_nullable_key");
            }
        }
    }

    @TestTemplate
    public void testNullableCompositeKeyRowsAreNotReduced(TestContainer container)
            throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE default.sink_nullable_composite_key"
                            + " (code Nullable(Int32), region String, marker String)"
                            + " ENGINE = MergeTree ORDER BY (code, region)"
                            + " SETTINGS allow_nullable_key = 1");
            try {
                Container.ExecResult result =
                        container.executeJob("/fake_to_clickhouse_nullable_composite_key.conf");
                Assertions.assertEquals(0, result.getExitCode());

                Set<String> markers = new HashSet<>();
                int rowCount = 0;
                try (ResultSet rows =
                        statement.executeQuery(
                                "SELECT marker FROM default.sink_nullable_composite_key")) {
                    while (rows.next()) {
                        markers.add(rows.getString(1));
                        rowCount++;
                    }
                }
                Assertions.assertEquals(2, rowCount);
                Assertions.assertEquals(new HashSet<>(Arrays.asList("first", "second")), markers);
            } finally {
                statement.execute("DROP TABLE default.sink_nullable_composite_key");
            }
        }
    }

    @TestTemplate
    public void testNullableKeyUpdateAfterRowsAreNotReduced(TestContainer container)
            throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE default.sink_nullable_update_key"
                            + " (code Nullable(Int32), marker String)"
                            + " ENGINE = MergeTree ORDER BY code SETTINGS allow_nullable_key = 1");
            try {
                Container.ExecResult result =
                        container.executeJob("/fake_to_clickhouse_nullable_update_key.conf");
                Assertions.assertEquals(0, result.getExitCode());

                Set<String> markers = new HashSet<>();
                int rowCount = 0;
                try (ResultSet rows =
                        statement.executeQuery(
                                "SELECT marker FROM default.sink_nullable_update_key")) {
                    while (rows.next()) {
                        markers.add(rows.getString(1));
                        rowCount++;
                    }
                }
                Assertions.assertEquals(2, rowCount);
                Assertions.assertEquals(new HashSet<>(Arrays.asList("first", "second")), markers);
            } finally {
                statement.execute("DROP TABLE default.sink_nullable_update_key");
            }
        }
    }

    @TestTemplate
    public void testClickhouseLogEngineTable(TestContainer container) throws Exception {
        initializeClickhouseLogEngineTable();

        Container.ExecResult execResult =
                container.executeJob("/clickhouse_sink_cdc_changelog_log_engine.conf");
        Assertions.assertEquals(0, execResult.getExitCode());

        checkLogEngineTableRows();
        dropSinkTable();
    }

    private void initConnection() throws Exception {
        final Properties info = new Properties();
        info.put("user", this.container.getUsername());
        info.put("password", this.container.getPassword());
        this.connection =
                ((Driver) Class.forName(DRIVER_CLASS).newInstance())
                        .connect(this.container.getJdbcUrl(), info);
    }

    private void initializeClickhouseMergeTreeTable() {
        try {
            Statement statement = this.connection.createStatement();
            String sql =
                    String.format(
                            "create table if not exists %s.%s(\n"
                                    + "    `pk_id`         Int64,\n"
                                    + "    `name`          String,\n"
                                    + "    `score`         Int32\n"
                                    + ")engine=MergeTree ORDER BY(pk_id) PRIMARY KEY(pk_id)",
                            DATABASE, SINK_TABLE);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing Clickhouse table failed!", e);
        }
    }

    private void initializeClickhouseCompositePrimary() {
        try {
            Statement statement = this.connection.createStatement();
            String sql =
                    String.format(
                            "create table if not exists %s.%s(\n"
                                    + "    `pk_id`         Int64,\n"
                                    + "    `name`          String,\n"
                                    + "    `score`         Int32\n"
                                    + ")engine=MergeTree ORDER BY(pk_id, name) PRIMARY KEY(pk_id, name)",
                            DATABASE, SINK_TABLE);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing Clickhouse table failed!", e);
        }
    }

    private void initializeClickhouseReplacingMergeTreeTable() {
        try {
            Statement statement = this.connection.createStatement();
            String sql =
                    String.format(
                            "create table if not exists %s.%s(\n"
                                    + "    `pk_id`         Int64,\n"
                                    + "    `name`          String,\n"
                                    + "    `score`         Int32\n"
                                    + ")engine=ReplacingMergeTree ORDER BY(pk_id) PRIMARY KEY(pk_id)",
                            DATABASE, SINK_TABLE);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing Clickhouse table failed!", e);
        }
    }

    private void initializeClickhouseLogEngineTable() {
        try {
            Statement statement = this.connection.createStatement();
            String sql =
                    String.format(
                            "create table if not exists %s.%s(\n"
                                    + "    `pk_id`         Int64,\n"
                                    + "    `name`          String,\n"
                                    + "    `score`         Int32\n"
                                    + ")engine=Log",
                            DATABASE, SINK_TABLE);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing Clickhouse Log table failed!", e);
        }
    }

    private long serverTimeMicros() throws SQLException {
        try (Statement statement = connection.createStatement();
                ResultSet rows =
                        statement.executeQuery("SELECT toUnixTimestamp64Micro(now64(6))")) {
            Assertions.assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    // Both delete forms remove the row. Check the SQL received by ClickHouse for this job.
    private void checkLightweightDelete(long startMicros) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("SYSTEM FLUSH LOGS");
            String sql =
                    "SELECT countIf(query LIKE 'DELETE FROM %sink_table% WHERE %'), "
                            + "countIf(query LIKE 'ALTER TABLE %sink_table% DELETE WHERE %') "
                            + "FROM system.query_log WHERE type = 'QueryFinish' AND is_initial_query = 1 "
                            + "AND toUnixTimestamp64Micro(query_start_time_microseconds) >= "
                            + startMicros;
            try (ResultSet rows = statement.executeQuery(sql)) {
                Assertions.assertTrue(rows.next());
                Assertions.assertTrue(rows.getLong(1) > 0, "Expected a lightweight DELETE FROM");
                Assertions.assertEquals(0, rows.getLong(2), "Unexpected ALTER TABLE DELETE");
            }
        }
    }

    private void checkSinkTableRows() throws SQLException {
        Set<List<Object>> actual = new HashSet<>();
        try (Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                String.format("select * from %s.%s", DATABASE, SINK_TABLE))) {
            while (resultSet.next()) {
                List<Object> row =
                        Arrays.asList(
                                resultSet.getLong("pk_id"),
                                resultSet.getString("name"),
                                resultSet.getInt("score"));
                actual.add(row);
            }
        }
        Set<List<Object>> expected =
                Stream.<List<Object>>of(Arrays.asList(1L, "A_1", 100), Arrays.asList(3L, "C", 100))
                        .collect(Collectors.toSet());
        if (!Arrays.equals(actual.toArray(), expected.toArray())) {
            throw new IllegalStateException(
                    String.format(
                            "Actual results %s not equal expected results %s",
                            Arrays.toString(actual.toArray()),
                            Arrays.toString(expected.toArray())));
        }
    }

    private void checkLogEngineTableRows() throws SQLException {
        int actualCount = 0;
        try (Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                String.format(
                                        "select count(*) as cnt from %s.%s",
                                        DATABASE, SINK_TABLE))) {
            if (resultSet.next()) {
                actualCount = resultSet.getInt("cnt");
            }
        }
        // Expected: 3 initial  + 3 duplicate  + 1 UPDATE_BEFORE + 1 UPDATE_AFTER + 1 DELETE = 9
        // records
        int expectedCount = 9;
        Assertions.assertEquals(
                expectedCount,
                actualCount,
                String.format(
                        "Expected %d records in Log engine table, but got %d",
                        expectedCount, actualCount));

        Set<List<Object>> actual = new HashSet<>();
        try (Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                String.format("select * from %s.%s", DATABASE, SINK_TABLE))) {
            while (resultSet.next()) {
                List<Object> row =
                        Arrays.asList(
                                resultSet.getLong("pk_id"),
                                resultSet.getString("name"),
                                resultSet.getInt("score"));
                actual.add(row);
            }
        }

        Set<List<Object>> expectedUniqueRows =
                Stream.<List<Object>>of(
                                Arrays.asList(1L, "A", 100),
                                Arrays.asList(1L, "A_1", 100),
                                Arrays.asList(2L, "B", 100),
                                Arrays.asList(3L, "C", 100))
                        .collect(Collectors.toSet());

        for (List<Object> expectedRow : expectedUniqueRows) {
            if (!actual.contains(expectedRow)) {
                throw new IllegalStateException(
                        String.format(
                                "Expected row %s not found in actual results %s",
                                expectedRow, Arrays.toString(actual.toArray())));
            }
        }
    }

    private void dropSinkTable() {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    String.format("drop table if exists %s.%s sync", DATABASE, SINK_TABLE));
        } catch (SQLException e) {
            throw new RuntimeException("Test clickhouse server image error", e);
        }
    }
}
