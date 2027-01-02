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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.function.Executable;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.PullPolicy;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
public class JdbcMysqlMultipleTablesIT extends TestSuiteBase implements TestResource {
    private static final String MYSQL_IMAGE = "mysql:8.0.43";
    private static final String MYSQL_CONTAINER_HOST = "mysql-e2e";
    private static final String MYSQL_DATABASE = "seatunnel";
    private static final String MYSQL_USERNAME = "root";
    private static final String MYSQL_PASSWORD = "Abc!@#135_seatunnel";
    private static final int MYSQL_PORT = 3306;
    private static final Pair<String[], List<SeaTunnelRow>> TEST_DATASET = generateTestDataset();
    private static final String SOURCE_DATABASE = "source";
    private static final String SINK_DATABASE = "sink";
    private static final List<String> TABLES = Arrays.asList("table1", "table2");
    private static final List<String> SOURCE_TABLES =
            TABLES.stream()
                    .map(table -> SOURCE_DATABASE + "." + table)
                    .collect(Collectors.toList());

    private static final List<String> MANUAL_COMMIT_TABLES =
            Arrays.asList("manual_commit_table1", "manual_commit_table2");
    private static final int MANUAL_COMMIT_ROWS_PER_TABLE = 100;

    private static final List<String> SINK_TABLES =
            TABLES.stream().map(table -> SINK_DATABASE + "." + table).collect(Collectors.toList());
    // Dedicated fixture for the multi_table_config phase. Its key columns are NOT NULL because
    // MySQL rejects a column that is explicitly declared NULL and is part of a PRIMARY KEY; the
    // shared source.table1/source.table2 fixture used by the other tests is left untouched.
    private static final List<String> MULTI_TABLE_CONFIG_TABLES =
            Arrays.asList("mtc_table1", "mtc_table2");
    private static final List<String> MULTI_TABLE_CONFIG_SOURCE_TABLES =
            MULTI_TABLE_CONFIG_TABLES.stream()
                    .map(table -> SOURCE_DATABASE + "." + table)
                    .collect(Collectors.toList());
    private static final int MULTI_TABLE_CONFIG_ROW_COUNT = 3;
    private static final String CREATE_MULTI_TABLE_CONFIG_TABLE_SQL =
            "CREATE TABLE IF NOT EXISTS %s\n"
                    + "(\n"
                    + "    `id`          bigint(20)   NOT NULL,\n"
                    + "    `c_int`       int(11)      NOT NULL,\n"
                    + "    `c_integer`   int(11)      NOT NULL,\n"
                    + "    `c_mediumint` mediumint(9) NOT NULL,\n"
                    + "    `c_varchar`   varchar(64)  DEFAULT NULL\n"
                    + ");";
    // Dedicated fixture for the narrower source unique-key reproduction: two source databases each
    // hold a table with the same name and a single-column UNIQUE key on id_txn_ctrl. The mapped
    // composite primary key (id_txn_ctrl, DATA_SOURCE) must not keep that narrower unique key on
    // the auto-created target table, otherwise an upsert from one source overwrites the other.
    private static final String UPSERT_SOURCE_DATABASE_A = "source_upsert_a";
    private static final String UPSERT_SOURCE_DATABASE_B = "source_upsert_b";
    private static final String UPSERT_SOURCE_TABLE = "mtc_upsert_src";
    // Dedicated fixture for the legacy path: a table whose source UNIQUE(id_txn_ctrl) must still be
    // copied when only the top-level primary_keys option is used (no multi_table_config match).
    private static final String LEGACY_UNIQUE_KEY_TABLE = "mtc_legacy_src";
    private static final int UPSERT_ROWS_PER_SOURCE = 2;
    private static final String CREATE_UPSERT_SOURCE_TABLE_SQL =
            "CREATE TABLE IF NOT EXISTS %s\n"
                    + "(\n"
                    + "    `id`          bigint(20)  NOT NULL,\n"
                    + "    `id_txn_ctrl` int(11)     NOT NULL,\n"
                    + "    `DATA_SOURCE` int(11)     NOT NULL,\n"
                    + "    `c_varchar`   varchar(64) DEFAULT NULL,\n"
                    + "    PRIMARY KEY (`id`),\n"
                    + "    UNIQUE KEY `uk_id_txn_ctrl` (`id_txn_ctrl`)\n"
                    + ");";
    private static final String CREATE_TABLE_SQL =
            "CREATE TABLE IF NOT EXISTS %s\n"
                    + "(\n"
                    + "    `c_bit_1`                bit(1)                DEFAULT NULL,\n"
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
                    + "    `c_decimal_30`           DECIMAL(30)           DEFAULT NULL\n"
                    + ");";

    private static final String UNICODE_TABLE = "unicode_column_table";
    private static final String CREATE_UNICODE_TABLE_SQL =
            "CREATE TABLE IF NOT EXISTS %s\n"
                    + "(\n"
                    + "    `c_id`       int(11)     NOT NULL,\n"
                    + "    `c_varchar`  varchar(64) DEFAULT NULL,\n"
                    + "    `straße`     varchar(64) DEFAULT NULL,\n"
                    + "    `c_int`      int(11)     DEFAULT NULL\n"
                    + ");";

    private MySQLContainer mysqlContainer;
    private Connection connection;

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/Jdbc/lib");

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        mysqlContainer = startMySqlContainer();
        connection = mysqlContainer.createConnection("");
        createTables(SOURCE_DATABASE, TABLES);
        createTables(SINK_DATABASE, TABLES);
        initSourceTablesData();
        createUnicodeTables();
        initUnicodeTableData();
        createMultiTableConfigSourceTables();
        initMultiTableConfigSourceTablesData();
        createMultiTableUpsertSourceTables();
    }

    @TestTemplate
    public void testMysqlJdbcSingleTableE2e(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        clearSinkTables();

        Container.ExecResult execResult =
                container.executeJob("/jdbc_mysql_source_using_table_path.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        Assertions.assertIterableEquals(
                query(String.format("SELECT * FROM %s.%s", SOURCE_DATABASE, "table1")),
                query(String.format("SELECT * FROM %s.%s", SINK_DATABASE, "table1")));
    }

    @TestTemplate
    public void testMysqlJdbcMultipleTableE2e(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        clearSinkTables();

        Container.ExecResult execResult =
                container.executeJob("/jdbc_mysql_source_and_sink_with_multiple_tables.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        // The job reads both tables with their full projection, so this regression keeps the
        // complete column coverage, including the binary, decimal and date values of table2.
        List<Executable> asserts =
                TABLES.stream()
                        .map(
                                (Function<String, Executable>)
                                        table ->
                                                () ->
                                                        assertSameRows(
                                                                String.format(
                                                                        "SELECT * FROM %s.%s",
                                                                        SOURCE_DATABASE, table),
                                                                String.format(
                                                                        "SELECT * FROM %s.%s",
                                                                        SINK_DATABASE, table)))
                        .collect(Collectors.toList());
        Assertions.assertAll(asserts);

        clearSinkTables();

        Container.ExecResult sqlConfEexecResult =
                container.executeJob("/jdbc_mysql_source_and_sink_with_multiple_tables.sql");
        Assertions.assertEquals(
                0, sqlConfEexecResult.getExitCode(), sqlConfEexecResult.getStderr());

        // The dedicated sink tables are dropped so that the job creates them itself: only then the
        // primary keys resolved from multi_table_config.primary_keys end up in the generated
        // create-table DDL and can be asserted below.
        dropMultiTableConfigSinkTables();
        try {
            Container.ExecResult multiTableConfigExecResult =
                    container.executeJob(
                            "/jdbc_mysql_source_and_sink_with_multi_table_config.conf");
            Assertions.assertEquals(
                    0,
                    multiTableConfigExecResult.getExitCode(),
                    multiTableConfigExecResult.getStderr());

            // The catch-all pattern is declared last on purpose, so first-match-wins gives
            // mtc_table1 a composite key and mtc_table2 a single key instead of the catch-all or
            // the fallback key.
            Assertions.assertAll(
                    () ->
                            Assertions.assertIterableEquals(
                                    Arrays.asList("c_int", "c_integer"),
                                    queryPrimaryKeyColumns(SINK_DATABASE, "mtc_table1")),
                    () ->
                            Assertions.assertIterableEquals(
                                    Arrays.asList("c_mediumint"),
                                    queryPrimaryKeyColumns(SINK_DATABASE, "mtc_table2")),
                    () ->
                            Assertions.assertEquals(
                                    MULTI_TABLE_CONFIG_ROW_COUNT,
                                    queryRowCount(SINK_DATABASE, "mtc_table1")),
                    () ->
                            Assertions.assertEquals(
                                    MULTI_TABLE_CONFIG_ROW_COUNT,
                                    queryRowCount(SINK_DATABASE, "mtc_table2")));
        } finally {
            dropMultiTableConfigSinkTables();
        }
    }

    /**
     * Full reproduction of the narrower source unique-key data loss: two source databases each hold
     * a table with the same name whose rows share {@code id_txn_ctrl} but differ in {@code
     * DATA_SOURCE}. The sink maps the primary key of the auto-created target table to {@code
     * (id_txn_ctrl, DATA_SOURCE)}. The copied source {@code UNIQUE(id_txn_ctrl)} must not survive
     * on the target, otherwise the second source's upsert collides on it and overwrites the first
     * source's row; with the narrower unique key dropped, all rows are kept.
     */
    @TestTemplate
    public void testMysqlJdbcMultiTableConfigDropsNarrowerSourceUniqueKeyE2e(
            TestContainer container) throws IOException, InterruptedException, SQLException {
        dropTable(SINK_DATABASE, UPSERT_SOURCE_TABLE);
        try {
            Container.ExecResult execResult =
                    container.executeJob(
                            "/jdbc_mysql_source_and_sink_multi_table_config_upsert_unique_key.conf");
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            Assertions.assertAll(
                    () ->
                            Assertions.assertIterableEquals(
                                    Arrays.asList("id_txn_ctrl", "DATA_SOURCE"),
                                    queryPrimaryKeyColumns(SINK_DATABASE, UPSERT_SOURCE_TABLE)),
                    () ->
                            Assertions.assertEquals(
                                    UPSERT_ROWS_PER_SOURCE * 2,
                                    queryRowCount(SINK_DATABASE, UPSERT_SOURCE_TABLE)),
                    () ->
                            Assertions.assertTrue(
                                    queryUniqueIndexes(SINK_DATABASE, UPSERT_SOURCE_TABLE)
                                            .isEmpty(),
                                    "The narrower source UNIQUE(id_txn_ctrl) must not be copied to"
                                            + " the target table"));
        } finally {
            dropTable(SINK_DATABASE, UPSERT_SOURCE_TABLE);
        }
    }

    /**
     * The legacy top-level {@code primary_keys} path keeps the original DDL behaviour: when the
     * sink auto-creates the target table, the source {@code UNIQUE(id_txn_ctrl)} is still copied
     * even though the new primary key {@code (id_txn_ctrl, DATA_SOURCE)} covers it. Only a
     * multi_table_config mapping hit drops the narrower unique key.
     */
    @TestTemplate
    public void testMysqlJdbcLegacyPrimaryKeysKeepsSourceUniqueKeyE2e(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        dropTable(SINK_DATABASE, LEGACY_UNIQUE_KEY_TABLE);
        try {
            Container.ExecResult execResult =
                    container.executeJob(
                            "/jdbc_mysql_source_and_sink_legacy_primary_keys_unique_key.conf");
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            Assertions.assertAll(
                    () ->
                            Assertions.assertIterableEquals(
                                    Arrays.asList("id_txn_ctrl", "DATA_SOURCE"),
                                    queryPrimaryKeyColumns(SINK_DATABASE, LEGACY_UNIQUE_KEY_TABLE)),
                    () ->
                            Assertions.assertEquals(
                                    2, queryRowCount(SINK_DATABASE, LEGACY_UNIQUE_KEY_TABLE)),
                    () ->
                            Assertions.assertIterableEquals(
                                    Collections.singletonList("uk_id_txn_ctrl"),
                                    queryUniqueIndexes(SINK_DATABASE, LEGACY_UNIQUE_KEY_TABLE),
                                    "The legacy fallback must keep copying the source unique key"));
        } finally {
            dropTable(SINK_DATABASE, LEGACY_UNIQUE_KEY_TABLE);
        }
    }

    @TestTemplate
    public void testMysqlJdbcMultipleTableMixedProjectionE2e(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        clearSinkTables();

        Container.ExecResult execResult =
                container.executeJob(
                        "/jdbc_mysql_source_and_sink_with_multiple_tables_projection.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        // table1 keeps its full row layout while table2 is read with a narrower projection, so the
        // same reader handles two row layouts and the sink receives only the projected columns.
        assertSameRows(
                String.format("SELECT * FROM %s.table1", SOURCE_DATABASE),
                String.format("SELECT * FROM %s.table1", SINK_DATABASE));
        String projected = "c_varchar, c_int, c_bigint, c_datetime";
        assertSameRows(
                String.format("SELECT %s FROM %s.table2", projected, SOURCE_DATABASE),
                String.format("SELECT %s FROM %s.table2", projected, SINK_DATABASE));
    }

    @TestTemplate
    public void testMysqlJdbcRegexPatternE2e(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        clearSinkTables();

        Container.ExecResult execResult =
                container.executeJob("/jdbc_mysql_source_and_sink_with_pattern_tables.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        List<Executable> asserts =
                TABLES.stream()
                        .map(
                                (Function<String, Executable>)
                                        table ->
                                                () ->
                                                        Assertions.assertIterableEquals(
                                                                query(
                                                                        String.format(
                                                                                "SELECT * FROM %s.%s",
                                                                                SOURCE_DATABASE,
                                                                                table)),
                                                                query(
                                                                        String.format(
                                                                                "SELECT * FROM %s.%s",
                                                                                SINK_DATABASE,
                                                                                table))))
                        .collect(Collectors.toList());
        Assertions.assertAll(asserts);
    }

    @TestTemplate
    public void testMysqlJdbcContinueOtherTablesWhenSinkSchemaMissing(TestContainer container)
            throws IOException, InterruptedException, SQLException {
        clearSinkTables();
        dropTable(SINK_DATABASE, "table2");

        try {
            Container.ExecResult execResult =
                    container.executeJob(
                            "/jdbc_mysql_source_and_sink_with_missing_sink_table_continue_other_tables.conf");

            String errorOutput =
                    String.valueOf(execResult.getStderr())
                            + String.valueOf(execResult.getStdout())
                            + container.getServerLogs();
            Assertions.assertTrue(
                    errorOutput.contains("sink.table2") || errorOutput.contains("table2"),
                    "job output should contain the failed sink table, but was: " + errorOutput);
            Assertions.assertTrue(
                    errorOutput.contains("phase=save_mode")
                            || errorOutput.contains("save_mode")
                            || errorOutput.contains("The sink table not exist"),
                    "job output should contain the save-mode failure detail, but was: "
                            + errorOutput);

            Assertions.assertIterableEquals(
                    query(String.format("SELECT * FROM %s.%s", SOURCE_DATABASE, "table1")),
                    query(String.format("SELECT * FROM %s.%s", SINK_DATABASE, "table1")));
        } finally {
            createTables(SINK_DATABASE, Arrays.asList("table2"));
            clearSinkTables();
        }
    }

    /**
     * Healthy path for the shared manual-commit transaction state (#12624). Both tables of the
     * multi-table sink land on one queue, so they share one pooled connection and one open
     * transaction. With {@code auto_commit = false}, batch-size flushes stay uncommitted until the
     * next checkpoint, and the slowed-down source makes several checkpoints happen while both
     * tables have pending batches. Every row must arrive and the sink must never report lost
     * batches, so the state cannot fail a healthy job.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "The shared multi-table queue connection is a Zeta engine path")
    public void testMysqlMultipleTablesManualCommitAcrossCheckpoints(TestContainer container)
            throws IOException, InterruptedException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        Container.ExecResult execResult =
                container.executeJob("/jdbc_mysql_fake_multiple_tables_manual_commit.conf", jobId);
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        String serverLogs = container.getServerLogs();
        Matcher completedCheckpoint =
                Pattern.compile(
                                "pending checkpoint notify finished, job id: "
                                        + Pattern.quote(jobId)
                                        + ", pipeline id: \\d+, checkpoint id: (\\d+)!")
                        .matcher(serverLogs);
        Set<String> completedCheckpointIds = new HashSet<>();
        while (completedCheckpoint.find()) {
            String checkpointId = completedCheckpoint.group(1);
            // The batch job's terminal checkpoint uses PREPARE_CLOSE_BARRIER_ID (Long.MAX_VALUE).
            if (!String.valueOf(Long.MAX_VALUE).equals(checkpointId)) {
                completedCheckpointIds.add(checkpointId);
            }
        }
        Assertions.assertTrue(
                completedCheckpointIds.size() >= 2,
                "expected at least two completed non-terminal checkpoints for job "
                        + jobId
                        + ", but observed "
                        + completedCheckpointIds);

        String expected = String.valueOf(MANUAL_COMMIT_ROWS_PER_TABLE);
        for (String table : MANUAL_COMMIT_TABLES) {
            Assertions.assertEquals(
                    Arrays.asList(Arrays.asList(expected, expected)),
                    query(
                            String.format(
                                    "SELECT COUNT(*), COUNT(DISTINCT id) FROM %s.%s",
                                    SINK_DATABASE, table)),
                    "rows in " + SINK_DATABASE + "." + table);
        }
        Assertions.assertFalse(
                serverLogs.contains("Flushed but uncommitted JDBC batches"),
                "a healthy job must not report lost batches");
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        if (connection != null) {
            connection.close();
        }
        if (mysqlContainer != null) {
            mysqlContainer.close();
        }
    }

    private MySQLContainer startMySqlContainer() {
        MySQLContainer container =
                new MySQLContainer<>(MYSQL_IMAGE)
                        .withUsername(MYSQL_USERNAME)
                        .withPassword(MYSQL_PASSWORD)
                        .withDatabaseName(MYSQL_DATABASE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(MYSQL_CONTAINER_HOST)
                        .withExposedPorts(MYSQL_PORT)
                        .waitingFor(Wait.forHealthcheck())
                        .withImagePullPolicy(PullPolicy.alwaysPull())
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(MYSQL_IMAGE)));

        Startables.deepStart(Stream.of(container)).join();
        return container;
    }

    private void createTables(String database, List<String> tables) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("create database if not exists " + database);
            tables.forEach(
                    tableName -> {
                        try {
                            statement.execute(
                                    String.format(CREATE_TABLE_SQL, database + "." + tableName));
                        } catch (SQLException e) {
                            throw new RuntimeException(e);
                        }
                    });
        }
    }

    private void initSourceTablesData() throws SQLException {
        String columns = Arrays.stream(TEST_DATASET.getLeft()).collect(Collectors.joining(", "));
        String placeholders =
                Arrays.stream(TEST_DATASET.getLeft())
                        .map(f -> "?")
                        .collect(Collectors.joining(", "));
        for (String table : SOURCE_TABLES) {
            String sql =
                    "INSERT INTO " + table + " (" + columns + " ) VALUES (" + placeholders + ")";
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (SeaTunnelRow row : TEST_DATASET.getRight()) {
                    for (int i = 0; i < row.getArity(); i++) {
                        statement.setObject(i + 1, row.getField(i));
                    }
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }
    }

    private void createUnicodeTables() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    String.format(CREATE_UNICODE_TABLE_SQL, SOURCE_DATABASE + "." + UNICODE_TABLE));
            statement.execute(
                    String.format(CREATE_UNICODE_TABLE_SQL, SINK_DATABASE + "." + UNICODE_TABLE));
        }
    }

    private void initUnicodeTableData() throws SQLException {
        String sql =
                "INSERT INTO "
                        + SOURCE_DATABASE
                        + "."
                        + UNICODE_TABLE
                        + " (c_id, c_varchar, `straße`, c_int) VALUES (?, ?, ?, ?)";
        Object[][] rows = {
            {1, "alpha", "süd", 5},
            {2, "beta", "nord", -1},
            {3, "gamma", "ost", 0},
        };
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            for (Object[] row : rows) {
                for (int i = 0; i < row.length; i++) {
                    statement.setObject(i + 1, row[i]);
                }
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private void clearUnicodeSinkTable() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("truncate table " + SINK_DATABASE + "." + UNICODE_TABLE);
        }
    }

    private void assertUnicodeTableProjection() {
        // The filter column is appended to the inner SELECT only so the outer WHERE can
        // reference it. The sink schema still comes from the query projection, so compare
        // the projected columns and assert the filter column is not carried into the sink.
        String projection = "c_id, c_varchar, `straße`";
        List<List<Object>> expected =
                query(
                        String.format(
                                "SELECT %s FROM %s WHERE c_int >= 0 ORDER BY c_id",
                                projection, SOURCE_DATABASE + "." + UNICODE_TABLE));
        List<List<Object>> actual =
                query(
                        String.format(
                                "SELECT %s FROM %s ORDER BY c_id",
                                projection, SINK_DATABASE + "." + UNICODE_TABLE));
        Assertions.assertEquals(
                2, expected.size(), "fixture should keep exactly the two non-negative rows");
        Assertions.assertEquals(expected.size(), actual.size());
        Assertions.assertIterableEquals(expected, actual);
        List<List<Object>> sinkRowsWithFilterColumn =
                query(
                        String.format(
                                "SELECT c_id FROM %s WHERE c_int IS NOT NULL",
                                SINK_DATABASE + "." + UNICODE_TABLE));
        Assertions.assertTrue(
                sinkRowsWithFilterColumn.isEmpty(),
                "the where_condition column must not be projected into the sink");
    }

    @TestTemplate
    public void testMysqlJdbcWhereConditionInsertsMissingColumnBeforeMainFrom(
            TestContainer container) throws IOException, InterruptedException, SQLException {
        clearUnicodeSinkTable();

        Container.ExecResult insertedResult =
                container.executeJob("/jdbc_mysql_where_condition_inserted_column.conf");
        Assertions.assertEquals(0, insertedResult.getExitCode(), insertedResult.getStderr());
        assertUnicodeTableProjection();
    }

    /**
     * Asserts that two queries return the same rows. Neither the source projection nor the sink
     * writer guarantees a row order, so the rows are compared as a multiset of their values instead
     * of by access order. The values keep their JDBC types, so a SQL NULL never equals the literal
     * text {@code null}, and binary columns are compared by content.
     */
    private void assertSameRows(String sourceSql, String sinkSql) {
        Assertions.assertEquals(rowCounts(queryValues(sourceSql)), rowCounts(queryValues(sinkSql)));
    }

    private static Map<List<Object>, Integer> rowCounts(List<List<Object>> rows) {
        Map<List<Object>, Integer> counts = new HashMap<>();
        for (List<Object> row : rows) {
            counts.merge(comparableRow(row), 1, Integer::sum);
        }
        return counts;
    }

    private static List<Object> comparableRow(List<Object> row) {
        List<Object> values = new ArrayList<>(row.size());
        for (Object value : row) {
            // ByteBuffer compares byte content and never equals a String, so a binary column stays
            // usable as a map key without changing its type.
            values.add(value instanceof byte[] ? ByteBuffer.wrap((byte[]) value) : value);
        }
        return values;
    }

    /**
     * Reads the rows of a query with their JDBC types so the comparison can distinguish a SQL NULL
     * from a string value and keep numeric and temporal values strongly typed.
     */
    private List<List<Object>> queryValues(String sql) {
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                List<Object> values = new ArrayList<>(columnCount);
                for (int i = 1; i <= columnCount; i++) {
                    values.add(resultSet.getObject(i));
                }
                result.add(values);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void createMultiTableConfigSourceTables() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("create database if not exists " + SOURCE_DATABASE);
            for (String table : MULTI_TABLE_CONFIG_TABLES) {
                statement.execute(
                        String.format(
                                CREATE_MULTI_TABLE_CONFIG_TABLE_SQL,
                                SOURCE_DATABASE + "." + table));
            }
        }
    }

    private void initMultiTableConfigSourceTablesData() throws SQLException {
        String sql =
                "INSERT INTO %s (`id`, `c_int`, `c_integer`, `c_mediumint`, `c_varchar`)"
                        + " VALUES (?, ?, ?, ?, ?)";
        for (String table : MULTI_TABLE_CONFIG_SOURCE_TABLES) {
            try (PreparedStatement statement =
                    connection.prepareStatement(String.format(sql, table))) {
                for (int i = 0; i < MULTI_TABLE_CONFIG_ROW_COUNT; i++) {
                    statement.setLong(1, i + 1);
                    statement.setInt(2, 100 + i);
                    statement.setInt(3, 200 + i);
                    statement.setInt(4, 300 + i);
                    statement.setString(5, "row_" + i);
                    statement.addBatch();
                }
                statement.executeBatch();
            }
        }
    }

    private void dropMultiTableConfigSinkTables() throws SQLException {
        for (String table : MULTI_TABLE_CONFIG_TABLES) {
            dropTable(SINK_DATABASE, table);
        }
    }

    private void createMultiTableUpsertSourceTables() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("create database if not exists " + UPSERT_SOURCE_DATABASE_A);
            statement.execute("create database if not exists " + UPSERT_SOURCE_DATABASE_B);
            statement.execute(
                    String.format(
                            CREATE_UPSERT_SOURCE_TABLE_SQL,
                            UPSERT_SOURCE_DATABASE_A + "." + UPSERT_SOURCE_TABLE));
            statement.execute(
                    String.format(
                            CREATE_UPSERT_SOURCE_TABLE_SQL,
                            UPSERT_SOURCE_DATABASE_B + "." + UPSERT_SOURCE_TABLE));
            statement.execute(
                    String.format(
                            "INSERT INTO %s.%s (`id`, `id_txn_ctrl`, `DATA_SOURCE`, `c_varchar`)"
                                    + " VALUES (1, 7, 1, 'source_a_7'), (2, 8, 1, 'source_a_8')",
                            UPSERT_SOURCE_DATABASE_A, UPSERT_SOURCE_TABLE));
            statement.execute(
                    String.format(
                            "INSERT INTO %s.%s (`id`, `id_txn_ctrl`, `DATA_SOURCE`, `c_varchar`)"
                                    + " VALUES (3, 7, 2, 'source_b_7'), (4, 8, 2, 'source_b_8')",
                            UPSERT_SOURCE_DATABASE_B, UPSERT_SOURCE_TABLE));
            statement.execute(
                    String.format(
                            CREATE_UPSERT_SOURCE_TABLE_SQL,
                            SOURCE_DATABASE + "." + LEGACY_UNIQUE_KEY_TABLE));
            statement.execute(
                    String.format(
                            "INSERT INTO %s.%s (`id`, `id_txn_ctrl`, `DATA_SOURCE`, `c_varchar`)"
                                    + " VALUES (1, 7, 1, 'legacy_7_1'), (2, 8, 1, 'legacy_8_1')",
                            SOURCE_DATABASE, LEGACY_UNIQUE_KEY_TABLE));
        }
    }

    private List<String> queryUniqueIndexes(String database, String table) {
        return query(
                        String.format(
                                "SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS"
                                        + " WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'"
                                        + " AND NON_UNIQUE = 0 AND INDEX_NAME <> 'PRIMARY'",
                                database, table))
                .stream()
                .map(row -> String.valueOf(row.get(0)))
                .collect(Collectors.toList());
    }

    private List<List<Object>> query(String sql) {
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    objects.add(resultSet.getString(i));
                }
                result.add(objects);
                log.debug(String.format("Print query, sql: %s, data: %s", sql, objects));
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private List<String> queryPrimaryKeyColumns(String database, String table) {
        return query(
                        String.format(
                                "SELECT COLUMN_NAME FROM information_schema.STATISTICS"
                                        + " WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'"
                                        + " AND INDEX_NAME = 'PRIMARY' ORDER BY SEQ_IN_INDEX",
                                database, table))
                .stream()
                .map(row -> String.valueOf(row.get(0)))
                .collect(Collectors.toList());
    }

    private int queryRowCount(String database, String table) {
        List<List<Object>> result =
                query(String.format("SELECT COUNT(*) FROM %s.%s", database, table));
        return Integer.parseInt(String.valueOf(result.get(0).get(0)));
    }

    private void clearSinkTables() throws SQLException {
        for (String table : SINK_TABLES) {
            String sql = "truncate table " + table;
            try (Statement statement = connection.createStatement()) {
                statement.execute(sql);
            }
        }
    }

    private void dropTable(String database, String table) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(String.format("drop table if exists %s.%s", database, table));
        }
    }

    private static Pair<String[], List<SeaTunnelRow>> generateTestDataset() {
        String[] fieldNames =
                new String[] {
                    "c_bit_1",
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
}
