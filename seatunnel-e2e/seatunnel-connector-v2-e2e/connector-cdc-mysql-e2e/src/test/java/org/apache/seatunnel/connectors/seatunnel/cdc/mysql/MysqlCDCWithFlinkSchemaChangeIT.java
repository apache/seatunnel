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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql;

import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.flink.AbstractTestFlinkContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

@Slf4j
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.SEATUNNEL},
        disabledReason =
                "Currently SPARK do not support cdc, only test the change process related to Flink.")
public class MysqlCDCWithFlinkSchemaChangeIT extends TestSuiteBase implements TestResource {
    /**
     * Flink schema evolution can restart after XA recover/rollback on loaded CI runners, so these
     * assertions need enough time for the job to recover and replay the schema-change event. The
     * long bound is a failure deadline, not the expected recovery duration.
     */
    private static final long SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS = 600_000L;

    private static final long STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS = 300_000L;
    /**
     * The timestamp default is evaluated by different MySQL statements during CDC replay, so this
     * tolerance allows loaded CI scheduling jitter without hiding minute-level CDC lag.
     */
    private static final int MAX_TIMESTAMP_DRIFT_SECONDS = 45;

    private static final String MYSQL_DATABASE = "shop";
    private static final String SOURCE_TABLE = "products";
    private static final String SINK_TABLE = "mysql_cdc_e2e_sink_table_with_schema_change";
    private static final String SINK_TABLE2 =
            "mysql_cdc_e2e_sink_table_with_schema_change_exactly_once";
    private static final String RECOVERY_JOB_CONFIG =
            "/mysqlcdc_to_mysql_with_flink_schema_change_recovery.conf";
    private static final String SQL_PROJECTION_RECOVERY_JOB_CONFIG =
            "/mysqlcdc_to_mysql_with_flink_sql_projection_schema_change.conf";
    private static final String SQL_PROJECTION_SOURCE_TABLE = "flink_sql_projection_source";
    private static final String SQL_PROJECTION_SINK_TABLE = "flink_sql_projection_sink";
    private static final List<String> SQL_PROJECTION_SINK_COLUMNS =
            Arrays.asList("id", "name", "weight", "double_weight", "c_table");
    private static final String SQL_PROJECTION_SINK_QUERY =
            "select id, name, cast(weight as decimal(12,3)), cast(double_weight as decimal(12,3)), c_table"
                    + " from shop."
                    + SQL_PROJECTION_SINK_TABLE
                    + " order by id";
    private static final Pattern FLINK_CANCELED_STATE_PATTERN =
            Pattern.compile("\"state\"\\s*:\\s*\"CANCELED\"");
    private static final HttpClient FLINK_REST_CLIENT =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static final String SINK_TABLE_IGNORE =
            "mysql_cdc_e2e_sink_table_with_schema_change_ignore";
    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";
    private static final String MYSQL_SOURCE_USER_NAME = "st_user_source";

    private static final String DESC = "desc %s.%s";
    private static final String QUERY = "select * from %s.%s";
    private static final String PROJECTION_QUERY =
            "select id,name,description,weight,add_column1,add_column2,add_column3 from %s.%s order by id;";
    private static final String RECOVERY_COLUMN = "recovery_column";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase shopDatabase =
            new UniqueDatabase(
                    MYSQL_CONTAINER, MYSQL_DATABASE, "mysqluser", "mysqlpw", MYSQL_DATABASE);

    private static MySqlContainer createMySqlContainer(MySqlVersion version) {
        return new MySqlContainer(version)
                .withConfigurationOverride("docker/server-gtids/my.cnf")
                .withSetupSQL("docker/setup.sql")
                .withNetwork(NETWORK)
                .withNetworkAliases(MYSQL_HOST)
                .withDatabaseName(MYSQL_DATABASE)
                .withUsername(MYSQL_USER_NAME)
                .withPassword(MYSQL_USER_PASSWORD)
                .withLogConsumer(
                        new Slf4jLogConsumer(DockerLoggerFactory.getLogger("mysql-docker-image")));
    }

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

    @Order(1)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionCase(TestContainer container) {
        // Reset database to initial state to avoid issues from previous test runs
        resetDatabaseToInitialState();

        String jobConfigFile = "/mysqlcdc_to_mysql_with_flink_schema_change.conf";
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // waiting for case1 completed
        assertSchemaEvolutionForAddColumns(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // case2 drop columns with cdc data at same time
        shopDatabase.setTemplateName("drop_columns").createAndInitialize();

        // waiting for case2 completed
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // case3 change column name with cdc data at same time
        shopDatabase.setTemplateName("change_columns").createAndInitialize();

        // case4 modify column data type with cdc data at same time
        shopDatabase.setTemplateName("modify_columns").createAndInitialize();

        // waiting for case3/case4 completed
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // case5 comment changes with cdc data at same time
        shopDatabase.setTemplateName("comment_changes").createAndInitialize();

        // waiting for case5 completed – data must continue flowing after comment DDL
        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        // verify the final source table comment was applied (tests comment update idempotency)
        assertSourceTableComment(
                MYSQL_DATABASE, SOURCE_TABLE, "Updated product catalog with sports equipment");
    }

    @Order(2)
    @TestTemplate
    public void testMysqlCdcWithSchemaEvolutionCaseExactlyOnce(TestContainer container) {

        shopDatabase.setTemplateName("shop").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_mysql_with_flink_schema_change_exactly_once.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        assertSchemaEvolution(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
    }

    @Order(3)
    @TestTemplate
    public void testSchemaEvolutionRecoversAfterTaskManagerFailureBeforeNextCheckpoint(
            TestContainer container) throws Exception {
        resetDatabaseToInitialState();
        AbstractTestFlinkContainer flinkContainer = asFlinkContainer(container);
        String jobId =
                flinkContainer.submitDetachedJob(
                        RECOVERY_JOB_CONFIG, recoveryVariables(5, 5, 30_000L, true));
        try {
            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);

            // Let a checkpoint persist the incremental split before entering the schema recovery
            // window. Otherwise this test can fail in the independent snapshot-to-incremental
            // split-assignment window instead of exercising the schema protocol.
            applyRecoverySchemaChange();
            await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            getColumnNames(MYSQL_DATABASE, SINK_TABLE2)
                                                    .contains(RECOVERY_COLUMN)));

            // Submit with only the primary TaskManager first so the running tasks are guaranteed
            // to be located on the TaskManager that will fail. Start a second TaskManager as
            // standby only after the external DDL is visible, then fail the primary before the
            // following checkpoint can persist the gate's applied sequence.
            flinkContainer.startAdditionalTaskManager();
            await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, flinkContainer.getRegisteredTaskManagerCount()));

            // The DDL is emitted from notifyCheckpointComplete, so with a 30-second interval the
            // next checkpoint cannot yet contain the gate's applied sequence. Stop only the
            // primary TaskManager here and let the second TaskManager recover the job across that
            // external-DDL/checkpoint gap. The recovery config deliberately enables JDBC XA, so
            // this also exercises writer rollback/recovery and global-committer restoration.
            flinkContainer.stopTaskManager();
            await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1, flinkContainer.getRegisteredTaskManagerCount()));

            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
            applyRecoveryDropColumn();
            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
        } finally {
            try {
                cancelFlinkJobIgnoringAlreadyTerminated(flinkContainer, jobId);
            } finally {
                flinkContainer.stopAdditionalTaskManagers();
            }
        }
    }

    @Order(4)
    @TestTemplate
    public void testPendingSchemaEvolutionStateRestoresAfterRescale(TestContainer container)
            throws Exception {
        resetDatabaseToInitialState();
        AbstractTestFlinkContainer flinkContainer = asFlinkContainer(container);
        String jobId =
                flinkContainer.submitDetachedJob(
                        RECOVERY_JOB_CONFIG, recoveryVariables(5, 5, 30_000L, false));
        String activeJobId = jobId;
        try {
            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
            int logOffset = container.getServerLogs().length();

            // The initial assertion returns immediately after a periodic checkpoint makes the
            // snapshot visible. Inject the DDL next, then capture its pending queue in a savepoint
            // well before the following 30-second periodic checkpoint can release it.
            applyRecoverySchemaChange();
            awaitSchemaChangeDetected(container, logOffset);
            String savepointPath = flinkContainer.triggerSavepoint(jobId);
            flinkContainer.cancelFlinkJob(jobId);

            activeJobId =
                    flinkContainer.submitDetachedJob(
                            RECOVERY_JOB_CONFIG,
                            recoveryVariables(3, 3, 5_000L, false),
                            savepointPath);

            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
            applyRecoveryDropColumn();
            assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE2);
        } finally {
            cancelFlinkJobIgnoringAlreadyTerminated(flinkContainer, activeJobId);
        }
    }

    private List<String> recoveryVariables(
            int parallelism,
            int sinkParallelism,
            long checkpointInterval,
            boolean unalignedCheckpoint) {
        return Arrays.asList(
                "test_parallelism=" + parallelism,
                "test_sink_parallelism=" + sinkParallelism,
                "test_checkpoint_interval=" + checkpointInterval,
                "test_unaligned_checkpoint=" + unalignedCheckpoint);
    }

    private void awaitSchemaChangeDetected(TestContainer container, int logOffset) {
        awaitSchemaChangeDetected(container, logOffset, ".shop.products");
    }

    private void awaitSchemaChangeDetected(
            TestContainer container, int logOffset, String tableIdentifier) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .until(
                        () -> {
                            String logs = container.getServerLogs();
                            return logs.length() > logOffset
                                    && logs.substring(logOffset)
                                            .contains(
                                                    "Schema change detected for table "
                                                            + tableIdentifier);
                        });
    }

    private AbstractTestFlinkContainer asFlinkContainer(TestContainer container) {
        Assertions.assertInstanceOf(AbstractTestFlinkContainer.class, container);
        return (AbstractTestFlinkContainer) container;
    }

    private void cancelFlinkJobIgnoringAlreadyTerminated(
            AbstractTestFlinkContainer container, String jobId) {
        if (jobId == null) {
            return;
        }
        try {
            container.cancelFlinkJob(jobId);
        } catch (Exception e) {
            log.info("Flink job {} was already terminated: {}", jobId, e.getMessage());
        }
    }

    @Order(5)
    @TestTemplate
    public void testStrictSchemaChangeBehaviorFailsOnSchemaChange(TestContainer container) {
        resetDatabaseToInitialState();
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () ->
                                executeJob(
                                        container,
                                        "/mysqlcdc_to_mysql_with_flink_schema_change_strict.conf"));

        awaitBinlogReaderStarted(jobFuture);
        if (!jobFuture.isDone()) {
            shopDatabase.setTemplateName("add_columns").createAndInitialize();
        }

        Container.ExecResult result = awaitJobFinished(jobFuture);
        Assertions.assertNotEquals(
                0,
                result.getExitCode(),
                "strict schema change behavior should fail when a schema change event is observed");
        Assertions.assertTrue(
                result.getStderr().contains("Schema change behavior is STRICT")
                        || result.getStdout().contains("Schema change behavior is STRICT"),
                "strict failure should report the schema change behavior contract");
    }

    @Order(6)
    @TestTemplate
    public void testIgnoreSchemaChangeBehaviorDropsCommentOnlySchemaChange(
            TestContainer container) {
        resetDatabaseToInitialState();
        CompletableFuture.runAsync(
                () ->
                        executeJob(
                                container,
                                "/mysqlcdc_to_mysql_with_flink_schema_change_ignore.conf"));

        awaitInitialSnapshot(SINK_TABLE_IGNORE);
        awaitIncrementalStreamingReady(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_IGNORE);
        shopDatabase.setTemplateName("comment_only_changes").createAndInitialize();

        assertTableStructureAndData(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE_IGNORE);
        assertSourceTableComment(
                MYSQL_DATABASE, SOURCE_TABLE, "Ignored product catalog comment updated");
        // Rows inserted after the final comment DDL must arrive before checking the unchanged sink.
        Assertions.assertFalse(
                query(
                                "select id from "
                                        + MYSQL_DATABASE
                                        + "."
                                        + SINK_TABLE_IGNORE
                                        + " where id = 114")
                        .isEmpty());
        assertSourceTableComment(MYSQL_DATABASE, SINK_TABLE_IGNORE, "");
    }

    /**
     * Verifies a real Flink {@code MySQL-CDC -> Metadata -> Sql -> JDBC (XA)} job across:
     *
     * <ol>
     *   <li>a first pending composite {@code ADD COLUMN} captured in a savepoint before release and
     *       restored after rescaling against an already-mutated startup catalog, with distinct
     *       projected and unprojected values;
     *   <li>a live {@code ADD COLUMN} committed across a Flink checkpoint followed by a second
     *       savepoint, a {@code DROP COLUMN} applied while stopped, and another rescaled restore;
     *   <li>a post-restore {@code MODIFY COLUMN} on a projected operand column that evolves both
     *       the projected column and the derived SQL expression column in the target sink table.
     * </ol>
     */
    @Order(7)
    @TestTemplate
    public void testChainedMetadataAndSqlProjectionSchemaEvolutionAcrossSavepointAndRescale(
            TestContainer container) throws Exception {
        prepareSqlProjectionTables();
        AbstractTestFlinkContainer flinkContainer = asFlinkContainer(container);
        String activeJobId =
                flinkContainer.submitDetachedJob(
                        SQL_PROJECTION_RECOVERY_JOB_CONFIG,
                        recoveryVariables(4, 4, 20_000L, false));
        try {
            assertSqlProjectionSinkRows(
                    Arrays.asList(
                            sqlProjectionRow(1, "snapshot-one", "1.500", "3.000"),
                            sqlProjectionRow(2, "snapshot-two", "2.250", "4.500")));
            await().atMost(180_000L, TimeUnit.MILLISECONDS).until(this::binlogReaderStarted);
            assertSqlProjectionSinkColumnType("weight", "float");
            assertSqlProjectionSinkColumnType("double_weight", "double");

            // Buffer the first composite ADD COLUMN (both mid-row and tail positions) inside
            // SchemaOperator before the 20-second periodic checkpoint cycle can release it, then
            // take a savepoint and rescale so restore must recover the pre-DDL baseline against
            // the already-mutated 6-column external MySQL table.
            int logOffset = container.getServerLogs().length();
            executeSourceStatement(
                    "ALTER TABLE shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " ADD COLUMN middle_note VARCHAR(64) NOT NULL DEFAULT 'mid-default' AFTER id,"
                            + " ADD COLUMN tail_note VARCHAR(64) NOT NULL DEFAULT 'tail-default'");
            executeSourceStatement(
                    "INSERT INTO shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " (id, middle_note, name, description, weight, tail_note)"
                            + " VALUES (3, 'unprojected-mid-3', 'projected-pending-3', 'unprojected-desc-3', 3.5, 'unprojected-tail-3')");
            awaitSchemaChangeDetected(container, logOffset, ".shop." + SQL_PROJECTION_SOURCE_TABLE);

            String firstSavepoint = flinkContainer.triggerSavepoint(activeJobId);
            cancelAndAwaitFlinkJobCanceled(flinkContainer, activeJobId);

            activeJobId =
                    flinkContainer.submitDetachedJob(
                            SQL_PROJECTION_RECOVERY_JOB_CONFIG,
                            recoveryVariables(2, 2, 5_000L, false),
                            firstSavepoint);

            assertSqlProjectionSinkRows(
                    Arrays.asList(
                            sqlProjectionRow(1, "snapshot-one", "1.500", "3.000"),
                            sqlProjectionRow(2, "snapshot-two", "2.250", "4.500"),
                            sqlProjectionRow(3, "projected-pending-3", "3.500", "7.000")));

            // Apply a live ADD COLUMN immediately before Metadata's appended c_table column and
            // wait for XA visibility so a completed checkpoint persists the evolved transform
            // keyed state.
            executeSourceStatement(
                    "ALTER TABLE shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " ADD COLUMN extra_note VARCHAR(64) NOT NULL DEFAULT 'extra-default'");
            executeSourceStatement(
                    "INSERT INTO shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " (id, middle_note, name, description, weight, tail_note, extra_note)"
                            + " VALUES (4, 'unprojected-mid-4', 'projected-live-4', 'unprojected-desc-4', 4.25, 'unprojected-tail-4', 'unprojected-extra-4')");

            assertSqlProjectionSinkRows(
                    Arrays.asList(
                            sqlProjectionRow(1, "snapshot-one", "1.500", "3.000"),
                            sqlProjectionRow(2, "snapshot-two", "2.250", "4.500"),
                            sqlProjectionRow(3, "projected-pending-3", "3.500", "7.000"),
                            sqlProjectionRow(4, "projected-live-4", "4.250", "8.500")));

            // Take a second savepoint after committed ADD progress, drop tail_note while stopped so
            // the resubmitted startup catalog already lacks it, and rescale again.
            String secondSavepoint = flinkContainer.triggerSavepoint(activeJobId);
            cancelAndAwaitFlinkJobCanceled(flinkContainer, activeJobId);

            executeSourceStatement(
                    "ALTER TABLE shop." + SQL_PROJECTION_SOURCE_TABLE + " DROP COLUMN tail_note");
            executeSourceStatement(
                    "INSERT INTO shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " (id, middle_note, name, description, weight, extra_note)"
                            + " VALUES (5, 'unprojected-mid-5', 'projected-stopped-5', 'unprojected-desc-5', 5.5, 'unprojected-extra-5')");

            activeJobId =
                    flinkContainer.submitDetachedJob(
                            SQL_PROJECTION_RECOVERY_JOB_CONFIG,
                            recoveryVariables(3, 3, 5_000L, false),
                            secondSavepoint);

            assertSqlProjectionSinkRows(
                    Arrays.asList(
                            sqlProjectionRow(1, "snapshot-one", "1.500", "3.000"),
                            sqlProjectionRow(2, "snapshot-two", "2.250", "4.500"),
                            sqlProjectionRow(3, "projected-pending-3", "3.500", "7.000"),
                            sqlProjectionRow(4, "projected-live-4", "4.250", "8.500"),
                            sqlProjectionRow(5, "projected-stopped-5", "5.500", "11.000")));

            // Subsequent projected-column DDL after restore: changing weight from FLOAT to
            // DECIMAL(12,3) must evolve both weight and the derived double_weight column in MySQL.
            executeSourceStatement(
                    "ALTER TABLE shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " MODIFY COLUMN weight DECIMAL(12,3)");
            executeSourceStatement(
                    "INSERT INTO shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " (id, middle_note, name, description, weight, extra_note)"
                            + " VALUES (6, 'unprojected-mid-6', 'projected-modified-6', 'unprojected-desc-6', 6.125, 'unprojected-extra-6')");
            executeSourceStatement(
                    "UPDATE shop."
                            + SQL_PROJECTION_SOURCE_TABLE
                            + " SET middle_note = 'updated-unprojected-mid-3', name = 'updated-projected-3', weight = 7.250"
                            + " WHERE id = 3");

            assertSqlProjectionSinkColumnType("weight", "decimal(12,3)");
            assertSqlProjectionSinkColumnType("double_weight", "decimal(12,3)");
            assertSqlProjectionSinkRows(
                    Arrays.asList(
                            sqlProjectionRow(1, "snapshot-one", "1.500", "3.000"),
                            sqlProjectionRow(2, "snapshot-two", "2.250", "4.500"),
                            sqlProjectionRow(3, "updated-projected-3", "7.250", "14.500"),
                            sqlProjectionRow(4, "projected-live-4", "4.250", "8.500"),
                            sqlProjectionRow(5, "projected-stopped-5", "5.500", "11.000"),
                            sqlProjectionRow(6, "projected-modified-6", "6.125", "12.250")));
        } finally {
            cancelFlinkJobIgnoringAlreadyTerminated(flinkContainer, activeJobId);
        }
    }

    private void prepareSqlProjectionTables() throws SQLException {
        executeSourceStatement("DROP TABLE IF EXISTS shop." + SQL_PROJECTION_SOURCE_TABLE);
        executeSourceStatement("DROP TABLE IF EXISTS shop." + SQL_PROJECTION_SINK_TABLE);
        executeSourceStatement(
                "CREATE TABLE shop."
                        + SQL_PROJECTION_SOURCE_TABLE
                        + " (id INT NOT NULL PRIMARY KEY,"
                        + " name VARCHAR(64) NOT NULL,"
                        + " description VARCHAR(128),"
                        + " weight FLOAT)");
        executeSourceStatement(
                "CREATE TABLE shop."
                        + SQL_PROJECTION_SINK_TABLE
                        + " (id INT NOT NULL PRIMARY KEY,"
                        + " name VARCHAR(64) NOT NULL,"
                        + " weight FLOAT,"
                        + " double_weight DOUBLE,"
                        + " c_table VARCHAR(64))");
        executeSourceStatement(
                "INSERT INTO shop."
                        + SQL_PROJECTION_SOURCE_TABLE
                        + " (id, name, description, weight) VALUES"
                        + " (1, 'snapshot-one', 'unprojected-desc-1', 1.5),"
                        + " (2, 'snapshot-two', 'unprojected-desc-2', 2.25)");
    }

    private List<Object> sqlProjectionRow(
            int id, String name, String expectedWeight, String expectedDoubleWeight) {
        return Arrays.asList(
                id,
                name,
                new BigDecimal(expectedWeight),
                new BigDecimal(expectedDoubleWeight),
                SQL_PROJECTION_SOURCE_TABLE);
    }

    private void assertSqlProjectionSinkRows(List<List<Object>> expectedRows) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<String> actualColumns =
                                    getColumnNames(MYSQL_DATABASE, SQL_PROJECTION_SINK_TABLE)
                                            .stream()
                                            .map(col -> col.toLowerCase(Locale.ROOT))
                                            .collect(Collectors.toList());
                            Assertions.assertEquals(SQL_PROJECTION_SINK_COLUMNS, actualColumns);
                            Assertions.assertEquals(expectedRows, query(SQL_PROJECTION_SINK_QUERY));
                        });
    }

    private void assertSqlProjectionSinkColumnType(String columnName, String expectedType) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedType,
                                        query(
                                                        String.format(
                                                                DESC,
                                                                MYSQL_DATABASE,
                                                                SQL_PROJECTION_SINK_TABLE))
                                                .stream()
                                                .filter(
                                                        row ->
                                                                columnName.equalsIgnoreCase(
                                                                        String.valueOf(row.get(0))))
                                                .map(
                                                        row ->
                                                                String.valueOf(row.get(1))
                                                                        .toLowerCase(Locale.ROOT))
                                                .findFirst()
                                                .orElse(null)));
    }

    private void cancelAndAwaitFlinkJobCanceled(
            AbstractTestFlinkContainer flinkContainer, String jobId) throws Exception {
        flinkContainer.cancelFlinkJob(jobId);
        URI jobStatusUri =
                URI.create(
                        "http://"
                                + flinkContainer.getJobManagerHost()
                                + ":"
                                + flinkContainer.getJobManagerRestPort()
                                + "/jobs/"
                                + jobId);
        await().atMost(60_000L, TimeUnit.MILLISECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(
                        () -> {
                            HttpRequest request =
                                    HttpRequest.newBuilder(jobStatusUri)
                                            .timeout(Duration.ofSeconds(5))
                                            .GET()
                                            .build();
                            HttpResponse<String> response =
                                    FLINK_REST_CLIENT.send(
                                            request, HttpResponse.BodyHandlers.ofString());
                            return response.statusCode() == 200
                                    && FLINK_CANCELED_STATE_PATTERN.matcher(response.body()).find();
                        });
    }

    private void assertSchemaEvolution(String database, String sourceTable, String sinkTable) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));

        awaitIncrementalStreamingReady(database, sourceTable, sinkTable);

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertTableDataEqualsBySourceColumnOrder(
                                    database, sourceTable, sinkTable, "id >= 128");

                            Assertions.assertIterableEquals(
                                    query(String.format(PROJECTION_QUERY, database, sourceTable)),
                                    query(String.format(PROJECTION_QUERY, database, sinkTable)));

                            // The default value of add_column4 is current_timestamp(), so the
                            // history data of the sink table can lag briefly behind the source
                            // table while the schema-change event is still propagating.
                            String query =
                                    String.format(
                                            "SELECT t1.id AS table1_id, t1.add_column4 AS table1_timestamp, "
                                                    + "t2.id AS table2_id, t2.add_column4 AS table2_timestamp, "
                                                    + "ABS(TIMESTAMPDIFF(SECOND, t1.add_column4, t2.add_column4)) AS time_diff "
                                                    + "FROM %s.%s t1 "
                                                    + "INNER JOIN %s.%s t2 ON t1.id = t2.id",
                                            database, sourceTable, database, sinkTable);
                            try (Connection jdbcConnection = getJdbcConnection();
                                    Statement statement = jdbcConnection.createStatement();
                                    ResultSet resultSet = statement.executeQuery(query); ) {
                                while (resultSet.next()) {
                                    int timeDiff = resultSet.getInt("time_diff");
                                    Assertions.assertTrue(
                                            timeDiff <= MAX_TIMESTAMP_DRIFT_SECONDS,
                                            "Time difference exceeds "
                                                    + MAX_TIMESTAMP_DRIFT_SECONDS
                                                    + " seconds: "
                                                    + timeDiff
                                                    + " seconds");
                                }
                            }
                        });

        // case2 drop columns with cdc data at same time
        assertCaseByDdlName("drop_columns", database, sourceTable, sinkTable);

        // case3 change column name with cdc data at same time
        assertCaseByDdlName("change_columns", database, sourceTable, sinkTable);

        // case4 modify column data type with cdc data at same time
        assertCaseByDdlName("modify_columns", database, sourceTable, sinkTable);

        // case5 comment changes with cdc data at same time
        assertCaseByDdlName("comment_changes", database, sourceTable, sinkTable);
        assertSourceTableComment(
                database, sourceTable, "Updated product catalog with sports equipment");
    }

    private void assertCaseByDdlName(
            String drop_columns, String database, String sourceTable, String sinkTable) {
        shopDatabase.setTemplateName(drop_columns).createAndInitialize();
        assertTableStructureAndData(database, sourceTable, sinkTable);
    }

    /**
     * Flink JDBC schema evolution can materialize columns in a different physical order even when
     * the effective schema matches, so normalize DESCRIBE output by column name before asserting.
     */
    private void assertSchemaDescriptionEqualsIgnoringColumnOrder(
            String database, String sourceTable, String sinkTable) {
        Assertions.assertIterableEquals(
                normalizeDescRows(query(String.format(DESC, database, sourceTable))),
                normalizeDescRows(query(String.format(DESC, database, sinkTable))));
    }

    private void assertSchemaEvolutionForAddColumns(
            String database, String sourceTable, String sinkTable) {
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));

        awaitIncrementalStreamingReady(database, sourceTable, sinkTable);

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().pollInterval(5, TimeUnit.SECONDS)
                .atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().pollInterval(5, TimeUnit.SECONDS)
                .atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            assertTableDataEqualsBySourceColumnOrder(
                                    database, sourceTable, sinkTable, "id >= 128");

                            Assertions.assertIterableEquals(
                                    query(String.format(PROJECTION_QUERY, database, sourceTable)),
                                    query(String.format(PROJECTION_QUERY, database, sinkTable)));

                            // The default value of add_column4 is current_timestamp(), so the
                            // history data of the sink table can lag briefly behind the source
                            // table while the schema-change event is still propagating.
                            String query =
                                    String.format(
                                            "SELECT t1.id AS table1_id, t1.add_column4 AS table1_timestamp, "
                                                    + "t2.id AS table2_id, t2.add_column4 AS table2_timestamp, "
                                                    + "ABS(TIMESTAMPDIFF(SECOND, t1.add_column4, t2.add_column4)) AS time_diff "
                                                    + "FROM %s.%s t1 "
                                                    + "INNER JOIN %s.%s t2 ON t1.id = t2.id",
                                            database, sourceTable, database, sinkTable);
                            try (Connection jdbcConnection = getJdbcConnection();
                                    Statement statement = jdbcConnection.createStatement();
                                    ResultSet resultSet = statement.executeQuery(query); ) {
                                while (resultSet.next()) {
                                    int timeDiff = resultSet.getInt("time_diff");
                                    Assertions.assertTrue(
                                            timeDiff <= MAX_TIMESTAMP_DRIFT_SECONDS,
                                            "Time difference exceeds "
                                                    + MAX_TIMESTAMP_DRIFT_SECONDS
                                                    + " seconds: "
                                                    + timeDiff
                                                    + " seconds");
                                }
                            }
                        });
    }

    private void assertTableStructureAndData(
            String database, String sourceTable, String sinkTable) {
        await().atMost(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertSchemaDescriptionEqualsIgnoringColumnOrder(
                                        database, sourceTable, sinkTable));
        await().atMost(STRUCTURE_AND_DATA_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, null));
    }

    private void awaitInitialSnapshot(String sinkTable) {
        await().atMost(180000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(String.format(QUERY, MYSQL_DATABASE, SOURCE_TABLE)),
                                        query(String.format(QUERY, MYSQL_DATABASE, sinkTable))));
    }

    private void awaitBinlogReaderStarted(CompletableFuture<Container.ExecResult> jobFuture) {
        await().atMost(180000, TimeUnit.MILLISECONDS)
                .until(() -> jobFuture.isDone() || binlogReaderStarted());
    }

    private boolean binlogReaderStarted() {
        try {
            return query(
                            "select COMMAND from information_schema.processlist where USER = '"
                                    + MYSQL_SOURCE_USER_NAME
                                    + "'")
                    .stream()
                    .flatMap(List::stream)
                    .filter(command -> command != null)
                    .map(command -> command.toString().toLowerCase(Locale.ROOT))
                    .anyMatch(command -> command.contains("binlog dump"));
        } catch (RuntimeException e) {
            return false;
        }
    }

    private Container.ExecResult executeJob(TestContainer container, String jobConfigFile) {
        try {
            return container.executeJob(jobConfigFile);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private Container.ExecResult awaitJobFinished(
            CompletableFuture<Container.ExecResult> jobFuture) {
        try {
            return jobFuture.get(180, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        } catch (ExecutionException e) {
            throw new RuntimeException(e);
        } catch (TimeoutException e) {
            throw new RuntimeException(
                    "Timed out waiting for schema change policy job to finish", e);
        }
    }

    /**
     * Waits until the incremental binlog reader is active before issuing schema changes.
     *
     * <p>Snapshot rows can reach the sink before the binlog reader connects. If DDL is issued in
     * that gap, Debezium can initialize from the post-DDL table schema and then replay pre-DDL row
     * events with fewer columns.
     */
    private void awaitIncrementalStreamingReady(
            String database, String sourceTable, String sinkTable) {
        String source = quoteIdentifier(database) + "." + quoteIdentifier(sourceTable);
        executeUpdate(
                "insert into "
                        + source
                        + " (id, name, description, weight)"
                        + " values (100, 'streaming-ready', 'streaming-ready', 0)");

        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, "id = 100"));

        executeUpdate("delete from " + source + " where id = 100");
        await().atMost(SCHEMA_EVOLUTION_ASSERT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertTableDataEqualsBySourceColumnOrder(
                                        database, sourceTable, sinkTable, "id = 100"));
    }

    private void applyRecoverySchemaChange() throws SQLException {
        executeSourceStatement(
                "ALTER TABLE products ADD COLUMN " + RECOVERY_COLUMN + " INT NOT NULL DEFAULT 7");
        executeSourceStatement(
                "INSERT INTO products (id, name, description, weight, "
                        + RECOVERY_COLUMN
                        + ") VALUES (190, 'recovery-row', 'after schema change', 1.9, 9)");
    }

    private void applyRecoveryDropColumn() throws SQLException {
        executeSourceStatement("ALTER TABLE products DROP COLUMN " + RECOVERY_COLUMN);
        executeSourceStatement("UPDATE products SET name = 'after-recovery' WHERE id = 190");
    }

    private void executeSourceStatement(String sql) throws SQLException {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private void executeUpdate(String sql) {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.executeUpdate(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    /**
     * Read both tables using the source column order so data assertions stay stable when the sink
     * keeps equivalent columns but stores them in a different physical position.
     */
    private void assertTableDataEqualsBySourceColumnOrder(
            String database, String sourceTable, String sinkTable, String whereClause) {
        List<String> sourceColumns = getColumnNames(database, sourceTable);
        Assertions.assertIterableEquals(
                query(
                        buildOrderedProjectionQuery(
                                database, sourceTable, sourceColumns, whereClause)),
                query(
                        buildOrderedProjectionQuery(
                                database, sinkTable, sourceColumns, whereClause)));
    }

    /**
     * Returns source column names from DESCRIBE so later projections follow the semantic schema.
     */
    private List<String> getColumnNames(String database, String table) {
        List<String> columnNames = new ArrayList<>();
        for (List<Object> row : query(String.format(DESC, database, table))) {
            columnNames.add(String.valueOf(row.get(0)));
        }
        return columnNames;
    }

    /** Builds an explicit projection to avoid relying on engine-specific physical column order. */
    private String buildOrderedProjectionQuery(
            String database, String table, List<String> columns, String whereClause) {
        StringBuilder queryBuilder =
                new StringBuilder("select ")
                        .append(
                                columns.stream()
                                        .map(this::quoteIdentifier)
                                        .collect(Collectors.joining(",")))
                        .append(" from ")
                        .append(quoteIdentifier(database))
                        .append(".")
                        .append(quoteIdentifier(table));
        if (whereClause != null && !whereClause.isEmpty()) {
            queryBuilder.append(" where ").append(whereClause);
        }
        return queryBuilder.append(" order by id").toString();
    }

    /** Quotes identifiers because schema-change cases rename and reposition columns dynamically. */
    private String quoteIdentifier(String identifier) {
        return "`" + identifier + "`";
    }

    /** Sorts schema rows by column name so the assertion ignores physical column placement only. */
    private List<List<Object>> normalizeDescRows(List<List<Object>> descRows) {
        List<List<Object>> normalizedRows = new ArrayList<>(descRows);
        normalizedRows.sort(Comparator.comparing(row -> String.valueOf(row.get(0))));
        return normalizedRows;
    }

    @BeforeAll
    @Override
    public void startUp() {
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        shopDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
    }

    private void resetDatabaseToInitialState() {
        try {
            log.info("Resetting database to initial state...");
            // Reset to original template and recreate database
            shopDatabase.setTemplateName(MYSQL_DATABASE).createAndInitialize();
            log.info("Database reset to initial state completed");
        } catch (Exception e) {
            log.error("Failed to reset database to initial state", e);
            throw new RuntimeException("Failed to reset database to initial state", e);
        }
    }

    /**
     * Asserts that the given source table's TABLE_COMMENT in {@code information_schema.TABLES}
     * matches {@code expectedComment}. This check is performed directly against the source MySQL
     * instance; it is intentionally not compared with the sink because the JDBC sink treats comment
     * events as no-ops.
     */
    private void assertSourceTableComment(String database, String table, String expectedComment) {
        String sql =
                String.format(
                        "SELECT TABLE_COMMENT FROM information_schema.TABLES"
                                + " WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s'",
                        database, table);
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet rs = statement.executeQuery(sql)) {
            Assertions.assertTrue(rs.next(), "Table " + table + " not found in information_schema");
            Assertions.assertEquals(
                    expectedComment,
                    rs.getString("TABLE_COMMENT"),
                    "Source table comment should have been updated by the ALTER TABLE COMMENT DDL");
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private List<List<Object>> query(String sql) {
        try (Connection connection = getJdbcConnection()) {
            ResultSet resultSet = connection.createStatement().executeQuery(sql);
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    objects.add(resultSet.getObject(i));
                }
                log.debug(String.format("Print MySQL-CDC query, sql: %s, data: %s", sql, objects));
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
