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
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.testcontainers.shaded.org.awaitility.Awaitility.given;

@Slf4j
public abstract class AbstractMysqlCDCITBase extends TestSuiteBase implements TestResource {

    // mysql
    protected static final String MYSQL_HOST = "mysql_cdc_e2e";
    protected static final String MYSQL_USER_NAME = "mysqluser";
    protected static final String MYSQL_USER_PASSWORD = "mysqlpw";
    protected static final String MYSQL_DATABASE = "mysql_cdc";
    private static final String MYSQL_DATABASE2 = "mysql_cdc2";
    private static final String APPEND_SINK_DATABASE = "mysql_cdc_append";

    private final String QUERY_SQL = "select * from %s.%s";

    /**
     * Spark reads a CDC source as one long running batch partition without checkpoints, so a sink
     * that flushes on checkpoints or full batches does not write the few rows of these jobs. The
     * Spark cases in {@link MysqlCDCIT} use jobs that flush every row instead.
     */
    protected static final String SPARK_SINK_FLUSH_REASON =
            "The jdbc sink of this job only flushes on checkpoints or full batches, and Spark never "
                    + "checkpoints a CDC source; see the Spark cases in MysqlCDCIT";

    // mysql source table query sql
    private static final String SOURCE_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, f_year from %s.%s";
    // mysql sink table query sql
    private static final String SINK_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, cast(f_year as year) from %s.%s";

    private static final String SOURCE_TABLE_1 = "mysql_cdc_e2e_source_table";
    private static final String SOURCE_TABLE_2 = "mysql_cdc_e2e_source_table2";
    private static final String SOURCE_TABLE_NO_PRIMARY_KEY =
            "mysql_cdc_e2e_source_table_no_primary_key";

    private static final String SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY =
            "mysql_cdc_e2e_source_table_1_custom_primary_key";
    private static final String SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY =
            "mysql_cdc_e2e_source_table_2_custom_primary_key";
    private static final String SINK_TABLE = "mysql_cdc_e2e_sink_table";
    private static final String SINK_TABLE_COLUMN_INCLUDE =
            "mysql_cdc_e2e_sink_table_column_include";

    private static final String MULTI_DATABASE_A = "mysql_multi_cdc_db_a";
    private static final String MULTI_DATABASE_B = "mysql_multi_cdc_db_b";
    private static final String MULTI_DATABASE_SINK = "mysql_multi_cdc_db_sink";
    private static final String MULTI_DATABASE_TABLE_A = "multi_src_a";
    private static final String MULTI_DATABASE_TABLE_B = "multi_src_b";
    private static final String TIMER_FLUSH_SRC_TABLE = "timer_flush_src";
    private static final String TIMER_FLUSH_SRC_TABLE_2 = "timer_flush_src_2";
    private static final String TIMER_FLUSH_SINK_TABLE = "timer_flush_sink";

    protected MySqlContainer MYSQL_CONTAINER;
    protected UniqueDatabase inventoryDatabase;

    protected MySqlContainer createMySqlContainer(MySqlVersion version) {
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

    @BeforeAll
    @Override
    public void startUp() {
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        inventoryDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = SPARK_SINK_FLUSH_REASON)
    public void testMysqlCdcCheckDataE2e(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            log.info(query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)).toString());
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });

        // insert update delete
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "This case verifies Zeta automatic checkpoint recovery after a sink failure.")
    public void testMysqlCdcContinuesAfterSinkFailure(TestContainer container) throws Exception {
        // Regression guard for restored-split reassignment after a sink failure. With
        // parallelism = 1 (see the conf), this clean full-pipeline restart drives the
        // pre-existing handleSplitRequest() dispatch path: the restored split lands in the
        // assigner while the enumerator is not yet running, and the reader picks it up via
        // its requestSplit() -> handleSplitRequest() call. The new running == true branch in
        // IncrementalSourceEnumerator.addSplitsBack() is covered deterministically by the unit
        // test IncrementalSourceEnumeratorTest#shouldAssignRestoredSplitsToWaitingReader; this
        // e2e proves the end-to-end recovery path through the real engine.
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE);
        Long jobId = JobIdGenerator.newJobId();
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        CompletableFuture<Container.ExecResult> executeJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/mysqlcdc_to_mysql_with_sink_failure_recovery.conf",
                                        String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "RUNNING", container.getJobStatus(String.valueOf(jobId))));

        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                        query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE))));

        // The test config checkpoints every five seconds. Wait until the snapshot state is
        // durably checkpointed before failing the incremental CDC stream.
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(String.valueOf(jobId))
                                                > 0));
        String triggerName = "fail_cdc_sink_once";
        executeSql("DROP TRIGGER IF EXISTS " + MYSQL_DATABASE + "." + triggerName);
        executeSql(
                "CREATE TRIGGER "
                        + MYSQL_DATABASE
                        + "."
                        + triggerName
                        + " BEFORE INSERT ON "
                        + MYSQL_DATABASE
                        + "."
                        + SINK_TABLE
                        + " FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected sink failure'");
        try {
            int logOffset = container.getServerLogs().length();
            executeSql(
                    "UPDATE "
                            + MYSQL_DATABASE
                            + "."
                            + SOURCE_TABLE_1
                            + " SET f_bigint = 20000 WHERE id = 5");
            // The injected trigger makes the JDBC sink's insert fail, so the engine detects
            // the sink failure and enters the restart cycle (job.retry.interval.seconds = 15).
            // Wait for a positive signal in the engine log that the injected failure actually
            // fired instead of a fixed sleep, so the test cannot silently pass without
            // exercising the recovery path. The job status cannot be used here because on dev
            // it stays RUNNING throughout the restart window. Once the failure is observed the
            // finally block removes the trigger, so the post-restart replay of the
            // f_bigint=20000 binlog event normally does not hit the trigger a second time. If
            // the restart still wins that race, the replay fails once more and consumes one of
            // the extra retries granted by job.retry.times in the conf; the trigger is gone by
            // the next cycle, so the job recovers anyway. The two-minute budget matches the
            // other waits in this test.
            await().atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                String serverLogs = container.getServerLogs();
                                // The engine log can be truncated or rotated while the job
                                // restarts; clamp the offset so a shorter log is treated as
                                // "no match yet" instead of throwing
                                // StringIndexOutOfBoundsException and aborting the wait.
                                String failureLogs =
                                        serverLogs.substring(
                                                Math.min(logOffset, serverLogs.length()));
                                Assertions.assertTrue(
                                        failureLogs.contains("injected sink failure"),
                                        "injected sink failure was not observed in the "
                                                + "engine logs after the f_bigint=20000 update");
                                Assertions.assertTrue(
                                        failureLogs.contains(
                                                "JDBC batch flush failed for table "
                                                        + MYSQL_DATABASE
                                                        + "."
                                                        + SINK_TABLE
                                                        + "."),
                                        "sink failure should identify the target table, but was: "
                                                + failureLogs);
                            });
        } finally {
            executeSql("DROP TRIGGER IF EXISTS " + MYSQL_DATABASE + "." + triggerName);
        }

        // The job restarts from the last checkpoint and replays the binlog events written
        // after it (including the f_bigint=20000 update). The trigger must be gone before
        // that replay reaches the sink, otherwise the restored job fails again. Verify the
        // trigger was actually dropped, then confirm the job is still RUNNING; this status
        // check only confirms that the job is alive during recovery. The source-to-sink
        // equality assertion below is the actual signal that recovery has converged.
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        0L,
                                        ((Number)
                                                        query(
                                                                        "SELECT COUNT(*) FROM information_schema.triggers WHERE trigger_schema = '"
                                                                                + MYSQL_DATABASE
                                                                                + "' AND trigger_name = '"
                                                                                + triggerName
                                                                                + "'")
                                                                .get(0)
                                                                .get(0))
                                                .longValue()));
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "RUNNING", container.getJobStatus(String.valueOf(jobId))));

        executeSql(
                "UPDATE "
                        + MYSQL_DATABASE
                        + "."
                        + SOURCE_TABLE_1
                        + " SET f_bigint = 30000 WHERE id = 5");
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                        query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE))));
        Assertions.assertEquals("RUNNING", container.getJobStatus(String.valueOf(jobId)));
        Assertions.assertEquals(0, container.cancelJob(String.valueOf(jobId)).getExitCode());
        await().atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED", container.getJobStatus(String.valueOf(jobId))));
        Assertions.assertEquals(0, executeJobFuture.get(60, TimeUnit.SECONDS).getExitCode());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "Heartbeat action query is currently only supported by the zeta engine.")
    public void testMysqlCdcCheckDataE2eWithHeartbeat(TestContainer container)
            throws InterruptedException {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE);

        executeSql(
                "CREATE TABLE IF NOT EXISTS "
                        + MYSQL_DATABASE
                        + ".heartbeat ("
                        + "  ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
                        + ");");
        clearTable(MYSQL_DATABASE, "heartbeat");

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_heartbeat.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            log.info(query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)).toString());
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });

        // insert update delete
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });

        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<List<Object>> query =
                                    query("SELECT * FROM " + MYSQL_DATABASE + ".heartbeat");
                            Assertions.assertFalse(query.isEmpty());
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "This case requires obtaining the task health status and manually canceling the canceled task, which is currently only supported by the zeta engine.")
    public void testMysqlCdcMetadataTrans(TestContainer container) throws InterruptedException {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE);
        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_metadata_trans.conf", String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        TimeUnit.SECONDS.sleep(10);
        // insert update delete
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        TimeUnit.SECONDS.sleep(10);
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            String jobStatus = container.getJobStatus(String.valueOf(jobId));
                            Assertions.assertEquals("RUNNING", jobStatus);
                        });
        try {
            Container.ExecResult cancelJobResult = container.cancelJob(String.valueOf(jobId));
            Assertions.assertEquals(0, cancelJobResult.getExitCode(), cancelJobResult.getStderr());
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = SPARK_SINK_FLUSH_REASON)
    public void testMysqlCdcCheckDataWithDisableExactlyonce(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SINK_TABLE);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_disable_exactly_once.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            log.info(query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)).toString());
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });

        // insert update delete
        executeSql("DELETE FROM " + MYSQL_DATABASE + "." + SOURCE_TABLE_1);
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = SPARK_SINK_FLUSH_REASON)
    public void testMysqlCdcCheckDataWithNoPrimaryKey(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SINK_TABLE);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_no_primary_key.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            log.info(query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)).toString());
                            Assertions.assertIterableEquals(
                                    query(
                                            getSourceQuerySQL(
                                                    MYSQL_DATABASE, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });

        // insert update delete
        executeSql("DELETE FROM " + MYSQL_DATABASE + "." + SOURCE_TABLE_NO_PRIMARY_KEY);
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_NO_PRIMARY_KEY);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            getSourceQuerySQL(
                                                    MYSQL_DATABASE, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE)));
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = SPARK_SINK_FLUSH_REASON)
    public void testMysqlCdcSnapshotWithNullableUniqueKey(TestContainer container) {
        // A table without a primary key whose only unique key is nullable: rows with NULL in it
        // must not be skipped by the snapshot chunks.
        inventoryDatabase.setTemplateName("nullable_unique_key").createAndInitialize();

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_nullable_unique_key.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // Compare complete rows: the NULL codes must also reach the sink as NULL, not as 0
        String rowQuery = "select id, code, name from " + MYSQL_DATABASE + ".%s order by id";
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(String.format(rowQuery, "nullable_uk_src")),
                                        query(String.format(rowQuery, "nullable_uk_sink"))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "Currently SPARK do not support cdc; the DDL parser fix is engine-independent, "
                            + "so FLINK is skipped to keep the job within its time budget")
    public void testMysqlCdcNullInNullableUniqueKeyWithoutPrimaryKey(TestContainer container) {
        // Tables without a primary key whose unique key (single, and composite with one nullable
        // column) holds NULLs: the NULLs must reach the sink as NULL, not as the type default 0.
        // Controls: a table with a real primary key, and a table whose unique key is NOT NULL.
        // uk_added_null gets its unique key in the binlog phase, parsed from the binlog DDL.
        inventoryDatabase.setTemplateName("nullable_unique_key_null_value").createAndInitialize();

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_mysql_with_nullable_unique_key_null_value.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot phase
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertNullableUniqueKeyTablesSynced(2));

        // binlog phase
        executeSql(
                "ALTER TABLE " + MYSQL_DATABASE + ".uk_added_null ADD UNIQUE KEY uk_code (code)");
        insertNullableUniqueKeyRows(4, 5);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertNullableUniqueKeyTablesSynced(3));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testMysqlCdcNullInNullableUniqueKeyAfterRestore(TestContainer container)
            throws Exception {
        // The schema of uk_added_null changes in the binlog phase, so the restored job rebuilds it
        // from the table history saved in the savepoint: NULL must still reach the sink as NULL.
        inventoryDatabase.setTemplateName("nullable_unique_key_null_value").createAndInitialize();
        String conf = "/mysqlcdc_to_mysql_with_nullable_unique_key_null_value.conf";
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(conf, jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertNullableUniqueKeyTablesSynced(2));
        executeSql(
                "ALTER TABLE " + MYSQL_DATABASE + ".uk_added_null ADD UNIQUE KEY uk_code (code)");
        insertNullableUniqueKeyRows(4, 5);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertNullableUniqueKeyTablesSynced(3));

        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "SAVEPOINT_DONE", container.getJobStatus(jobId)));
        Assertions.assertEquals(0, jobFuture.get().getExitCode());

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(conf, jobId);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals("RUNNING", container.getJobStatus(jobId)));
        insertNullableUniqueKeyRows(6, 7);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertNullableUniqueKeyTablesSynced(4));

        container.stopJob(jobId);
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> Assertions.assertEquals("CANCELED", container.getJobStatus(jobId)));
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /** Inserts one row with NULL in the key column and one row with a value into each table. */
    private void insertNullableUniqueKeyRows(int nullId, int codedId) {
        for (String table : new String[] {"uk_added_null", "uk_null_single", "pk_null_control"}) {
            executeSql(
                    String.format(
                            "INSERT INTO %s.%s VALUES (%d, NULL, 'binlog-null'), (%d, %d, 'binlog-coded')",
                            MYSQL_DATABASE, table, nullId, codedId, codedId));
        }
        executeSql(
                String.format(
                        "INSERT INTO %s.uk_null_composite VALUES (%d, 3, NULL, 'binlog-null'), (%d, 3, %d, 'binlog-coded')",
                        MYSQL_DATABASE, nullId, codedId, codedId));
        executeSql(
                String.format(
                        "INSERT INTO %s.uk_notnull_control VALUES (%d, %d, 'binlog-coded'), (%d, %d, 'binlog-coded')",
                        MYSQL_DATABASE, nullId, nullId, codedId, codedId));
    }

    private void assertNullableUniqueKeyTablesSynced(int expectedNullRows) {
        String sinkDatabase = "mysql_cdc_null_sink";
        String[][] tables = {
            {"uk_null_single", "id, code, name", "code"},
            {"uk_null_composite", "id, a, b, name", "b"},
            {"pk_null_control", "id, code, name", "code"},
            {"uk_notnull_control", "id, code, name", null},
            {"uk_added_null", "id, code, name", "code"}
        };
        for (String[] table : tables) {
            String rowQuery = "select " + table[1] + " from %s." + table[0] + " order by id";
            Assertions.assertIterableEquals(
                    query(String.format(rowQuery, MYSQL_DATABASE)),
                    query(String.format(rowQuery, sinkDatabase)),
                    table[0]);
            if (table[2] != null) {
                // NULL must stay SQL NULL in the sink, not become the type default 0
                String nullCount =
                        "select count(*) from %s." + table[0] + " where " + table[2] + " is null";
                String zeroCount =
                        "select count(*) from %s." + table[0] + " where " + table[2] + " = 0";
                Assertions.assertEquals(
                        expectedNullRows,
                        ((Number) query(String.format(nullCount, sinkDatabase)).get(0).get(0))
                                .intValue(),
                        table[0] + " NULL rows in sink");
                Assertions.assertEquals(
                        0,
                        ((Number) query(String.format(zeroCount, sinkDatabase)).get(0).get(0))
                                .intValue(),
                        table[0] + " rows with 0 in sink");
            }
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testMysqlCdcMultiTableE2e(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_2);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_2);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_mysql_with_multi_table_mode_two_table.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // insert update delete
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_2);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_1)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_2)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_2)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testMysqlCdcMultiDatabaseMultiTableE2e(TestContainer container) {
        inventoryDatabase.setTemplateName("mysql_cdc_multi_db").createAndInitialize();

        clearTable(MULTI_DATABASE_SINK, MULTI_DATABASE_TABLE_A);
        clearTable(MULTI_DATABASE_SINK, MULTI_DATABASE_TABLE_B);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_multi_db_multi_table.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot phase
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_A,
                                                                        MULTI_DATABASE_TABLE_A)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_A))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_B,
                                                                        MULTI_DATABASE_TABLE_B)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_B)))));

        // incremental phase
        upsertDeleteSourceTable(MULTI_DATABASE_A, MULTI_DATABASE_TABLE_A);
        upsertDeleteSourceTable(MULTI_DATABASE_B, MULTI_DATABASE_TABLE_B);

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_A,
                                                                        MULTI_DATABASE_TABLE_A)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_A))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_B,
                                                                        MULTI_DATABASE_TABLE_B)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_B)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testMultiDatabaseWithRestore(TestContainer container)
            throws IOException, InterruptedException {

        inventoryDatabase.setTemplateName("mysql_cdc_multi_db").createAndInitialize();

        clearTable(MULTI_DATABASE_SINK, MULTI_DATABASE_TABLE_B);
        clearTable(MULTI_DATABASE_SINK, MULTI_DATABASE_TABLE_A);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return container.executeJob(
                                "/mysqlcdc_to_mysql_with_multi_db_multi_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // wait for snapshot data
        await().atMost(100000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MULTI_DATABASE_SINK,
                                                                                        MULTI_DATABASE_TABLE_A))
                                                                        .size()
                                                                > 1),
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MULTI_DATABASE_SINK,
                                                                                        MULTI_DATABASE_TABLE_B))
                                                                        .size()
                                                                > 1)));

        // savepoint + restore
        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_multi_db_multi_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // incremental changes after restore
        upsertDeleteSourceTable(MULTI_DATABASE_A, MULTI_DATABASE_TABLE_A);
        upsertDeleteSourceTable(MULTI_DATABASE_B, MULTI_DATABASE_TABLE_B);

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_source").size() == 1);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_sink").size() == 1);

        await().atMost(300000, TimeUnit.MILLISECONDS)
                .pollInterval(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_A,
                                                                        MULTI_DATABASE_TABLE_A)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_A))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MULTI_DATABASE_B,
                                                                        MULTI_DATABASE_TABLE_B)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MULTI_DATABASE_SINK,
                                                                        MULTI_DATABASE_TABLE_B)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testMultiTableWithRestore(TestContainer container)
            throws IOException, InterruptedException {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_2);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_2);

        // init
        initSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return container.executeJob(
                                "/mysqlcdc_to_mysql_with_multi_table_mode_one_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // wait for data written to sink
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        query(getSourceQuerySQL(MYSQL_DATABASE2, SOURCE_TABLE_1))
                                                        .size()
                                                > 1));

        // Restore job with snapshot read phase
        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_multi_table_mode_one_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // insert update delete
        changeSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);

        // stream stage
        await().atMost(300000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1)),
                                        query(getSourceQuerySQL(MYSQL_DATABASE2, SOURCE_TABLE_1))));
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_source").size() == 1);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_sink").size() == 1);

        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());

        // Restore job with add a new table
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_multi_table_mode_two_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_2);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_1)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_2)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_2)))));

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_source").size() == 1);
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .until(() -> getConnectionStatus("st_user_sink").size() == 1);

        log.info("****************** container logs start ******************");
        String containerLogs = container.getServerLogs();
        log.info(containerLogs);
        Assertions.assertFalse(containerLogs.contains("ERROR"));
        log.info("****************** container logs end ******************");
    }

    /**
     * Verifies that a restore with a table added after the savepoint keeps every change of the
     * existing tables exactly once, and that the restored split delivers every change of the added
     * table around its snapshot-to-incremental transition.
     *
     * <p>The rows of this case are appended in four steps:
     *
     * <ul>
     *   <li>rows 1-99 are the snapshot of the two tables the job starts with;
     *   <li>rows 100-109 are committed after that snapshot and before the savepoint;
     *   <li>rows 200-209 are committed while the job is stopped, so they are after the offset
     *       stored in the savepoint and before the snapshot of the table added after the restore;
     *   <li>rows 300-309 are committed right after the restore;
     *   <li>rows 400-409 are committed only after the snapshot rows of the added table already
     *       reached the sink, so they are delivered after that snapshot.
     * </ul>
     *
     * <p>The append-only sink copy of each table exposes the multiplicity of every row: a record
     * emitted twice shows up as a duplicate id and a lost record as a missing id. The assertions
     * below pin the exact identities and multiplicities before the recovery point and after it.
     *
     * <p>What this native case does not observe is the individual event on which the emitter
     * changes its phase, or which side of the added table's high watermark each concurrent append
     * falls on: it observes the delivery of the appended rows around that transition. The precise
     * transition evidence is the emitter unit cases in {@code IncrementalSourceRecordEmitterTest},
     * which drive explicit offsets through the phase check.
     *
     * @param container engine test container used to run, savepoint and restore the job
     * @throws Exception when savepoint or restore fails
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testExactlyOnceRestoreWithAddedTableKeepsChangesOfExistingTables(
            TestContainer container) throws IOException, InterruptedException {
        String[] tables = {SOURCE_TABLE_1, SOURCE_TABLE_2, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY};
        for (String table : tables) {
            clearTable(MYSQL_DATABASE, table);
            clearTable(MYSQL_DATABASE2, table);
            createAppendOnlySinkTable(table);
        }

        initSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        initSourceTable(MYSQL_DATABASE, SOURCE_TABLE_2);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return container.executeJob(
                                "/mysqlcdc_to_mysql_with_exactly_once_restore_two_tables.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        awaitSinksMatchSource(SOURCE_TABLE_1, SOURCE_TABLE_2);

        // The first incremental split delivers changes of the existing tables before any restore.
        // Neither table is in the pure binlog phase yet, so every record resolves its table id and
        // compares its binlog offset with the split start watermark.
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_1, 100, 110);
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_2, 100, 110);
        awaitSinksMatchSource(SOURCE_TABLE_1, SOURCE_TABLE_2);
        awaitAppendSinkChangeIds(SOURCE_TABLE_1, 1, 100, 100, 110);
        awaitAppendSinkChangeIds(SOURCE_TABLE_2, 1, 100, 100, 110);
        // Exact identities and multiplicities before the recovery point: the snapshot rows and
        // the binlog rows committed before the savepoint must each be present exactly once.
        assertAppendSinkHasExactlyOneRowPerSourceId(SOURCE_TABLE_1);
        assertAppendSinkHasExactlyOneRowPerSourceId(SOURCE_TABLE_2);

        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());

        // Changes made while the job is stopped are after the saved offset and before the
        // snapshot of the added table.
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_1, 200, 210);
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_2, 200, 210);
        initSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_exactly_once_restore_add_table.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        // A further change of the same existing table, written right after the restore has been
        // submitted without waiting for the new snapshot to start. The restored split starts from
        // the saved offset and its phase is empty again, so the rows above and these rows have to
        // be replayed exactly once: dropping them loses changes and replaying them twice appends a
        // duplicate row to the append sink. This insert proves the replay across the restore
        // sequence; it does not pin the exact interleaving of this row with the added table's
        // snapshot.
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_1, 300, 310);

        awaitSinksMatchSource(tables);
        awaitAppendSinkChangeIds(SOURCE_TABLE_1, 1, 100, 100, 110, 200, 210, 300, 310);
        awaitAppendSinkChangeIds(SOURCE_TABLE_2, 1, 100, 100, 110, 200, 210);
        awaitAppendSinkChangeIds(SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY, 1, 100);
        // Exact identities and multiplicities after the recovery point: the rows committed while
        // the job was stopped are replayed from the saved offset exactly once, and nothing that
        // was already replicated before the savepoint is emitted a second time.
        for (String table : tables) {
            assertAppendSinkHasExactlyOneRowPerSourceId(table);
        }

        // The same existing table keeps receiving changes once the added table finished its
        // snapshot, which is the steady state of the restored incremental read.
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_1, 400, 410);
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_2, 400, 410);
        insertSourceTableRows(MYSQL_DATABASE, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY, 400, 410);
        awaitSinksMatchSource(tables);
        awaitAppendSinkChangeIds(SOURCE_TABLE_1, 1, 100, 100, 110, 200, 210, 300, 310, 400, 410);
        awaitAppendSinkChangeIds(SOURCE_TABLE_2, 1, 100, 100, 110, 200, 210, 400, 410);
        awaitAppendSinkChangeIds(SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY, 1, 100, 400, 410);
        // Rows committed after the added table's high watermark cross the transition and must
        // still be replicated exactly once.
        for (String table : tables) {
            assertAppendSinkHasExactlyOneRowPerSourceId(table);
        }

        Assertions.assertEquals(0, container.cancelJob(String.valueOf(jobId)).getExitCode());
    }

    /**
     * Asserts the exact change identities the append-only sink received for a table: the ids given
     * as {@code [fromId, toIdExclusive)} pairs, in ascending order and each exactly once.
     *
     * <p>That sink table has no primary key, so a change emitted twice leaves an extra row and a
     * change that was never delivered leaves a missing one. Comparing the ids therefore checks the
     * identity and the multiplicity of the downstream changes, which the row comparison in {@link
     * #awaitSinksMatchSource(String...)} cannot attribute to a single restore stage.
     */
    private void awaitAppendSinkChangeIds(String tableName, int... idRanges) {
        List<Integer> expectedIds = new ArrayList<>();
        for (int i = 0; i < idRanges.length; i += 2) {
            for (int id = idRanges[i]; id < idRanges[i + 1]; id++) {
                expectedIds.add(id);
            }
        }
        String sql = "select id from " + APPEND_SINK_DATABASE + "." + tableName + " order by id";
        await().atMost(300000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<List<Object>> rows = query(sql);
                            List<Integer> actualIds = new ArrayList<>(rows.size());
                            for (List<Object> row : rows) {
                                actualIds.add(((Number) row.get(0)).intValue());
                            }
                            Assertions.assertIterableEquals(
                                    expectedIds,
                                    actualIds,
                                    APPEND_SINK_DATABASE + "." + tableName + " change identities");
                        });
    }

    /**
     * Creates a copy of the sink table without a primary key, so that every emitted row is appended
     * and a change emitted twice shows up as an extra row.
     */
    private void createAppendOnlySinkTable(String tableName) {
        String appendSinkTable = APPEND_SINK_DATABASE + "." + tableName;
        executeSql("CREATE DATABASE IF NOT EXISTS " + APPEND_SINK_DATABASE);
        executeSql("DROP TABLE IF EXISTS " + appendSinkTable);
        executeSql(
                "CREATE TABLE " + appendSinkTable + " LIKE " + MYSQL_DATABASE2 + "." + tableName);
        executeSql("ALTER TABLE " + appendSinkTable + " MODIFY id INT NOT NULL, DROP PRIMARY KEY");
    }

    private void awaitSinksMatchSource(String... tableNames) {
        await().atMost(300000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            for (String tableName : tableNames) {
                                List<List<Object>> sourceRows =
                                        query(
                                                getSourceQuerySQL(MYSQL_DATABASE, tableName)
                                                        + " order by id");
                                Assertions.assertIterableEquals(
                                        sourceRows,
                                        query(
                                                getSourceQuerySQL(MYSQL_DATABASE2, tableName)
                                                        + " order by id"),
                                        tableName);
                                Assertions.assertIterableEquals(
                                        sourceRows,
                                        query(
                                                getSourceQuerySQL(APPEND_SINK_DATABASE, tableName)
                                                        + " order by id"),
                                        APPEND_SINK_DATABASE + "." + tableName);
                            }
                        });
    }

    /**
     * Asserts the exact downstream row identities and multiplicities of the append-only sink copy
     * of a table: every source id must appear in the sink exactly once and the sink must not hold
     * any other id. A record that was lost shows up as a missing id, a record emitted twice as a
     * duplicate id.
     *
     * @param tableName source and sink table name
     */
    private void assertAppendSinkHasExactlyOneRowPerSourceId(String tableName) {
        String sinkTable = APPEND_SINK_DATABASE + "." + tableName;
        List<List<Object>> sourceIds =
                query("select id from " + MYSQL_DATABASE + "." + tableName + " order by id");
        List<List<Object>> sinkIdCounts =
                query("select id, count(*) from " + sinkTable + " group by id order by id");
        Assertions.assertEquals(
                sourceIds.size(), sinkIdCounts.size(), sinkTable + " distinct id count");
        for (int i = 0; i < sourceIds.size(); i++) {
            Object id = sourceIds.get(i).get(0);
            Assertions.assertEquals(
                    id, sinkIdCounts.get(i).get(0), sinkTable + " id at index " + i);
            Assertions.assertEquals(
                    1L,
                    ((Number) sinkIdCounts.get(i).get(1)).longValue(),
                    sinkTable + " row count of id " + id);
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testMysqlCdcMultiTableWithCustomPrimaryKey(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY);
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY);
        clearTable(MYSQL_DATABASE2, SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_custom_primary_key.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // insert update delete
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY);
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY);

        // stream stage
        await().atMost(120000, TimeUnit.MILLISECONDS)
                .pollInterval(2000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_1_CUSTOM_PRIMARY_KEY))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY)),
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        SOURCE_TABLE_2_CUSTOM_PRIMARY_KEY)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testMysqlCdcByWildcardsConfig(TestContainer container)
            throws IOException, InterruptedException {
        inventoryDatabase.setTemplateName("wildcards").createAndInitialize();
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_wildcards_to_mysql.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        TimeUnit.SECONDS.sleep(5);
        inventoryDatabase.setTemplateName("wildcards_dml").createAndInitialize();
        given().pollDelay(20, TimeUnit.SECONDS)
                .pollInterval(2000, TimeUnit.MILLISECONDS)
                .await()
                // Zeta can still be initializing the CDC stream when wildcard DML is applied.
                .atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertAll(
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source_products"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source", "products")),
                                                query(getQuerySQL("sink", "source_products")));
                                    },
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source_customers"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source", "customers")),
                                                query(getQuerySQL("sink", "source_customers")));
                                    },
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source1_orders"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source1", "orders")),
                                                query(getQuerySQL("sink", "source1_orders")));
                                    });
                        });
    }

    /**
     * Verifies wildcard capture can register a table created after the CDC job has entered the
     * binlog phase and create the matching JDBC sink table. On Zeta, also verifies that a changed
     * schema after DROP and re-CREATE fails the job without changing the existing sink table.
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testMysqlCdcByWildcardsConfigWithNewlyAddedTable(TestContainer container)
            throws Exception {
        String config = "/mysqlcdc_wildcards_with_newly_added_table.conf";
        inventoryDatabase.setTemplateName("wildcards").createAndInitialize();
        if (container.identifier().getEngineType() == EngineType.FLINK) {
            Container.ExecResult response = container.executeJob(config);
            Assertions.assertNotEquals(0, response.getExitCode());
            Assertions.assertTrue(
                    (response.getStdout() + response.getStderr())
                            .contains("Flink does not support runtime CDC table registration"));
            return;
        }
        String newlyAddedWildcardSourceTable = buildNewlyAddedWildcardSourceTableName();
        String newlyAddedWildcardSinkTable = "source_" + newlyAddedWildcardSourceTable;
        resetWildcardRuntimeTableState(newlyAddedWildcardSourceTable, newlyAddedWildcardSinkTable);
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> job =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(config, jobId);
                            } catch (Exception e) {
                                log.error("Commit task exception :" + e.getMessage());
                                throw new RuntimeException(e);
                            }
                        });
        // Debezium replaces every character that is invalid in an Avro schema name with '_' and
        // fails the connector when two different tables map to the same replacement. The two
        // unsafe names therefore need distinct sanitized forms (..._semicolon_bad and
        // ..._backtick_bad); otherwise Debezium stops before SeaTunnel identifier admission runs.
        List<String> rejectedNames =
                Arrays.asList(
                        newlyAddedWildcardSourceTable + "_semicolon;bad",
                        newlyAddedWildcardSourceTable + "_backtick`bad");
        try {
            assertWildcardTablesSynced();
            // Observe a post-snapshot change before testing runtime discovery.
            executeSql(
                    "UPDATE source.products SET description = '"
                            + newlyAddedWildcardSourceTable
                            + "' WHERE id = 101");
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            Collections.singletonList(
                                                    Collections.singletonList(
                                                            newlyAddedWildcardSourceTable)),
                                            query(
                                                    "SELECT description FROM sink.source_products WHERE id = 101")));
            for (String name : rejectedNames) {
                String quoted = "`" + name.replace("`", "``") + "`";
                executeSql("CREATE TABLE source." + quoted + " (id INT PRIMARY KEY)");
                executeSql("INSERT INTO source." + quoted + " VALUES (1)");
            }
            createNewlyAddedWildcardTable(newlyAddedWildcardSourceTable);
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                List<List<Object>> sinkRows =
                                        queryNewlyAddedWildcardSinkTable(
                                                newlyAddedWildcardSinkTable);
                                Assertions.assertEquals(2, sinkRows.size());
                                Assertions.assertIterableEquals(
                                        query(getQuerySQL("source", newlyAddedWildcardSourceTable)),
                                        sinkRows);
                            });

            // The valid CREATE follows the rejected records in the same binlog. Its replication is
            // the processing barrier for asserting that neither unsafe name caused downstream DDL.
            for (String name : rejectedNames) {
                Assertions.assertEquals(
                        Collections.emptyList(),
                        query(
                                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'sink' AND table_name = 'source_"
                                        + name
                                        + "'"));
                executeSql("DROP TABLE source.`" + name.replace("`", "``") + "`");
            }

            updateNewlyAddedWildcardTable(newlyAddedWildcardSourceTable);
            await().atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertIterableEquals(
                                            query(
                                                    getQuerySQL(
                                                            "source",
                                                            newlyAddedWildcardSourceTable)),
                                            queryNewlyAddedWildcardSinkTable(
                                                    newlyAddedWildcardSinkTable)));

            String sourceTable = "source." + newlyAddedWildcardSourceTable;
            String sinkTable = "sink." + newlyAddedWildcardSinkTable;
            executeSql("ALTER TABLE " + sourceTable + " ADD COLUMN restored_amount INT");
            executeSql("UPDATE " + sourceTable + " SET restored_amount = 17 WHERE id = 2002");
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            Collections.singletonList(
                                                    Arrays.asList(
                                                            2002, 10002, 4200, "SETTLED", 17)),
                                            queryNewlyAddedWildcardSinkTable(
                                                    newlyAddedWildcardSinkTable)));

            Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
            Assertions.assertEquals(0, job.get(120, TimeUnit.SECONDS).getExitCode());
            // Remove the target row only. An unintended snapshot would reinsert it, but
            // resuming from the saved binlog position must leave it absent.
            executeSql("DELETE FROM " + sinkTable + " WHERE id = 2002");
            job =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return container.restoreJob(config, jobId);
                                } catch (Exception error) {
                                    throw new RuntimeException(error);
                                }
                            });
            String restoreMarker = newlyAddedWildcardSourceTable + "_restored";
            executeSql(
                    "UPDATE source.products SET description = '"
                            + restoreMarker
                            + "' WHERE id = 101");
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            Collections.singletonList(
                                                    Collections.singletonList(restoreMarker)),
                                            query(
                                                    "SELECT description FROM sink.source_products WHERE id = 101")));
            long completedAfterMarker = container.getCompletedCheckpointCount(jobId);
            await().atMost(120, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    container.getCompletedCheckpointCount(jobId)
                                            > completedAfterMarker);
            Assertions.assertTrue(
                    queryNewlyAddedWildcardSinkTable(newlyAddedWildcardSinkTable).isEmpty());

            executeSql("UPDATE " + sourceTable + " SET restored_amount = 42 WHERE id = 2002");
            await().atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            Collections.singletonList(
                                                    Arrays.asList(
                                                            2002, 10002, 4200, "SETTLED", 42)),
                                            query("SELECT * FROM " + sinkTable + " ORDER BY id")));

            executeSql("DROP TABLE " + sourceTable);
            executeSql("CREATE TABLE " + sourceTable + " (id INT PRIMARY KEY, amount INT)");

            Container.ExecResult result = job.get(120, TimeUnit.SECONDS);
            Assertions.assertNotEquals(0, result.getExitCode());
            String expected =
                    "Cannot reuse the registered CDC schema for CREATE TABLE " + sourceTable;
            Assertions.assertTrue(
                    result.getStdout().contains(expected) || result.getStderr().contains(expected),
                    "The job must fail at schema admission for the re-created table");
            Assertions.assertEquals(
                    Collections.singletonList(Arrays.asList(2002, 10002, 4200, "SETTLED", 42)),
                    queryNewlyAddedWildcardSinkTable(newlyAddedWildcardSinkTable));
        } finally {
            if (!job.isDone()) {
                container.cancelJob(jobId);
                job.get(120, TimeUnit.SECONDS);
            }
            // Later wildcard tests must not discover these deliberately rejected source tables.
            for (String name : rejectedNames) {
                executeSql("DROP TABLE IF EXISTS source.`" + name.replace("`", "``") + "`");
                executeSql("DROP TABLE IF EXISTS sink.`source_" + name.replace("`", "``") + "`");
            }
            resetWildcardRuntimeTableState(
                    newlyAddedWildcardSourceTable, newlyAddedWildcardSinkTable);
        }
    }

    /**
     * Polls the newly added wildcard sink table during the runtime-created-table assertions.
     *
     * <p>The test drops the dynamically generated sink table in {@code
     * resetWildcardRuntimeTableState(...)} and the sink creates it through the ordered CREATE
     * handler only after the CDC source discovers the new table, so a poll issued inside that
     * window legitimately hits {@code Table 'sink.<generated>' doesn't exist}. {@code query} wraps
     * that {@link SQLException} in a {@link RuntimeException}, and {@code untilAsserted} only
     * retries {@link AssertionError}, so without this translation the very first early poll aborts
     * the whole await instead of retrying. Non-SQL failures still propagate unchanged.
     */
    private List<List<Object>> queryNewlyAddedWildcardSinkTable(
            String newlyAddedWildcardSinkTable) {
        try {
            return query(getQuerySQL("sink", newlyAddedWildcardSinkTable));
        } catch (RuntimeException e) {
            if (e.getCause() instanceof SQLException) {
                return Assertions.fail(
                        "newly added wildcard sink table not readable yet: " + e.getCause());
            }
            throw e;
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "engine-level timer flush (sink.flush.interval) is only supported on Zeta engine")
    public void testJdbcSinkTimerFlushEnabled(TestContainer container) throws Exception {
        inventoryDatabase.setTemplateName("timer_flush").createAndInitialize();
        clearTable(MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_timer_flush.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot phase: wait for initial rows to arrive in sink
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(3, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SINK_TABLE))
                                                        .size()
                                                > 0));

        // Insert 100 rows, verify every 10 rows are flushed to sink by engine timer
        int startId = 10;
        int totalRows = 100;
        int batchSize = 10;
        for (int i = 0; i < totalRows; i++) {
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, startId + i);
            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = startId + i;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                checkUpToId - startId + 1,
                                                query(
                                                                String.format(
                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SINK_TABLE,
                                                                        startId,
                                                                        checkUpToId))
                                                        .size(),
                                                "expected "
                                                        + (checkUpToId - startId + 1)
                                                        + " rows flushed up to id "
                                                        + checkUpToId));
            }
        }

        // final consistency check
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                getSourceQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE)),
                                        query(
                                                getSinkQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "engine-level timer flush and savepoint/restore are only supported on Zeta engine")
    public void testJdbcSinkTimerFlushRestore(TestContainer container) throws Exception {
        inventoryDatabase.setTemplateName("timer_flush").createAndInitialize();
        clearTable(MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return container.executeJob(
                                "/mysqlcdc_to_mysql_with_timer_flush_restore.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // snapshot phase
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .pollInterval(1000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        query(getQuerySQL(MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE))
                                                        .size()
                                                > 0));

        // phase 1: insert 100 rows before savepoint, verify every 10 rows
        int phase1Start = 10;
        int phase1Total = 100;
        int batchSize = 10;
        for (int i = 0; i < phase1Total; i++) {
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, phase1Start + i);
            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = phase1Start + i;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                checkUpToId - phase1Start + 1,
                                                query(
                                                                String.format(
                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SINK_TABLE,
                                                                        phase1Start,
                                                                        checkUpToId))
                                                        .size(),
                                                "expected "
                                                        + (checkUpToId - phase1Start + 1)
                                                        + " rows flushed up to id "
                                                        + checkUpToId));
            }
        }

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                getSourceQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE)),
                                        query(
                                                getSinkQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE))));

        // savepoint + restore
        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_timer_flush_restore.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // phase 2: insert 100 rows after restore, verify every 10 rows
        int phase2Start = 200;
        int phase2Total = 100;
        for (int i = 0; i < phase2Total; i++) {
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, phase2Start + i);
            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = phase2Start + i;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                checkUpToId - phase2Start + 1,
                                                query(
                                                                String.format(
                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SINK_TABLE,
                                                                        phase2Start,
                                                                        checkUpToId))
                                                        .size(),
                                                "expected "
                                                        + (checkUpToId - phase2Start + 1)
                                                        + " rows flushed up to id "
                                                        + checkUpToId
                                                        + " after restore"));
            }
        }

        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                getSourceQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE)),
                                        query(
                                                getSinkQuerySQL(
                                                        MYSQL_DATABASE, TIMER_FLUSH_SINK_TABLE))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "engine-level timer flush (sink.flush.interval) is only supported on Zeta engine")
    public void testJdbcSinkTimerFlushMultiTable(TestContainer container) throws Exception {
        inventoryDatabase.setTemplateName("multi_timer_flush").createAndInitialize();
        clearTable(MYSQL_DATABASE2, TIMER_FLUSH_SRC_TABLE);
        clearTable(MYSQL_DATABASE2, TIMER_FLUSH_SRC_TABLE_2);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/mysqlcdc_to_mysql_with_timer_flush_multi_table.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot phase: both source tables should be flushed to sink database (mysql_cdc2)
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(3, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE))
                                                                        .size()
                                                                > 0,
                                                        "timer_flush_src should be flushed to mysql_cdc2"),
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE_2))
                                                                        .size()
                                                                > 0,
                                                        "timer_flush_src_2 should be flushed to mysql_cdc2")));

        // incremental phase: insert 100 rows into each source table, verify every 10 rows
        int startId = 10;
        int totalRows = 100;
        int batchSize = 10;
        for (int i = 0; i < totalRows; i++) {
            int id = startId + i;
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, id);
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE_2, id);

            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = id;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertAll(
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - startId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE,
                                                                                        startId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src: expected "
                                                                        + (checkUpToId
                                                                                - startId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId),
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - startId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE_2,
                                                                                        startId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src_2: expected "
                                                                        + (checkUpToId
                                                                                - startId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId)));
            }
        }

        // final consistency: source and sink should have identical data for both tables
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE_2)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE_2)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "engine-level timer flush and savepoint/restore are only supported on Zeta engine")
    public void testJdbcSinkTimerFlushMultiTableRestore(TestContainer container) throws Exception {
        inventoryDatabase.setTemplateName("multi_timer_flush").createAndInitialize();
        clearTable(MYSQL_DATABASE2, TIMER_FLUSH_SRC_TABLE);
        clearTable(MYSQL_DATABASE2, TIMER_FLUSH_SRC_TABLE_2);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return container.executeJob(
                                "/mysqlcdc_to_mysql_with_timer_flush_multi_table_restore.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });

        // snapshot phase: wait for initial rows to arrive in both sink tables
        await().atMost(60, TimeUnit.SECONDS)
                .pollInterval(3, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE))
                                                                        .size()
                                                                > 0,
                                                        "timer_flush_src should be flushed to mysql_cdc2"),
                                        () ->
                                                Assertions.assertTrue(
                                                        query(
                                                                                getSourceQuerySQL(
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE_2))
                                                                        .size()
                                                                > 0,
                                                        "timer_flush_src_2 should be flushed to mysql_cdc2")));

        // phase 1: insert 100 rows before savepoint, verify every 10 rows
        int phase1StartId = 10;
        int totalRows = 100;
        int batchSize = 10;
        for (int i = 0; i < totalRows; i++) {
            int id = phase1StartId + i;
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, id);
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE_2, id);

            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = id;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertAll(
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - phase1StartId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE,
                                                                                        phase1StartId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src: expected "
                                                                        + (checkUpToId
                                                                                - phase1StartId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId),
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - phase1StartId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE_2,
                                                                                        phase1StartId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src_2: expected "
                                                                        + (checkUpToId
                                                                                - phase1StartId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId)));
            }
        }

        // consistency check before savepoint
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE_2)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE_2)))));

        // savepoint + restore
        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(
                                "/mysqlcdc_to_mysql_with_timer_flush_multi_table_restore.conf",
                                String.valueOf(jobId));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        await().atMost(2, TimeUnit.MINUTES)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "RUNNING", container.getJobStatus(String.valueOf(jobId))));

        // phase 2: insert 100 rows after restore, verify every 10 rows
        int phase2StartId = phase1StartId + totalRows + 100;
        for (int i = 0; i < totalRows; i++) {
            int id = phase2StartId + i;
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE, id);
            insertTimerFlushRow(MYSQL_DATABASE, TIMER_FLUSH_SRC_TABLE_2, id);

            if ((i + 1) % batchSize == 0) {
                final int checkUpToId = id;
                await().atMost(30, TimeUnit.SECONDS)
                        .pollInterval(1, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertAll(
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - phase2StartId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE,
                                                                                        phase2StartId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src after restore: expected "
                                                                        + (checkUpToId
                                                                                - phase2StartId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId),
                                                () ->
                                                        Assertions.assertEquals(
                                                                checkUpToId - phase2StartId + 1,
                                                                query(
                                                                                String.format(
                                                                                        "select id from %s.%s where id >= %d and id <= %d",
                                                                                        MYSQL_DATABASE2,
                                                                                        TIMER_FLUSH_SRC_TABLE_2,
                                                                                        phase2StartId,
                                                                                        checkUpToId))
                                                                        .size(),
                                                                "timer_flush_src_2 after restore: expected "
                                                                        + (checkUpToId
                                                                                - phase2StartId
                                                                                + 1)
                                                                        + " rows flushed up to id "
                                                                        + checkUpToId)));
            }
        }

        // final consistency check after restore
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        query(
                                                                getSourceQuerySQL(
                                                                        MYSQL_DATABASE,
                                                                        TIMER_FLUSH_SRC_TABLE_2)),
                                                        query(
                                                                getSinkQuerySQL(
                                                                        MYSQL_DATABASE2,
                                                                        TIMER_FLUSH_SRC_TABLE_2)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = SPARK_SINK_FLUSH_REASON)
    public void testMysqlCdcWithColumnIncludeList(TestContainer container) {
        // Clear related content to ensure that multiple operations are not affected
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE_COLUMN_INCLUDE);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/mysqlcdc_to_mysql_with_column_include_list.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            log.info(
                                    query(
                                                    getColumnIncludeQuerySQL(
                                                            MYSQL_DATABASE,
                                                            SINK_TABLE_COLUMN_INCLUDE))
                                            .toString());
                            Assertions.assertIterableEquals(
                                    query(
                                            getColumnIncludeSourceQuerySQL(
                                                    MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(
                                            getColumnIncludeQuerySQL(
                                                    MYSQL_DATABASE, SINK_TABLE_COLUMN_INCLUDE)));
                        });

        // insert update delete
        upsertDeleteSourceTableColumnInclude(MYSQL_DATABASE, SOURCE_TABLE_1);

        // stream stage
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            getColumnIncludeSourceQuerySQL(
                                                    MYSQL_DATABASE, SOURCE_TABLE_1)),
                                    query(
                                            getColumnIncludeQuerySQL(
                                                    MYSQL_DATABASE, SINK_TABLE_COLUMN_INCLUDE)));
                        });
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    /**
     * Waits until the startup wildcard tables are synchronized, which indicates the job is live.
     */
    private void assertWildcardTablesSynced() {
        given().pollDelay(20, TimeUnit.SECONDS)
                .pollInterval(2000, TimeUnit.MILLISECONDS)
                .await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertAll(
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source_products"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source", "products")),
                                                query(getQuerySQL("sink", "source_products")));
                                    },
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source_customers"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source", "customers")),
                                                query(getQuerySQL("sink", "source_customers")));
                                    },
                                    () -> {
                                        log.info(
                                                query(getQuerySQL("sink", "source1_orders"))
                                                        .toString());
                                        Assertions.assertIterableEquals(
                                                query(getQuerySQL("source1", "orders")),
                                                query(getQuerySQL("sink", "source1_orders")));
                                    });
                        });
    }

    /**
     * Uses a per-run table suffix so concurrent or previously leaked wildcard jobs cannot
     * reintroduce the same runtime table before the new job starts.
     */
    private String buildNewlyAddedWildcardSourceTableName() {
        return "payments_rt_" + Long.toUnsignedString(System.nanoTime(), 36);
    }

    /** Drops the runtime test tables so repeated local runs do not keep stale state. */
    private void resetWildcardRuntimeTableState(
            String newlyAddedWildcardSourceTable, String newlyAddedWildcardSinkTable) {
        executeSql("DROP TABLE IF EXISTS sink." + newlyAddedWildcardSinkTable);
        executeSql("DROP TABLE IF EXISTS source." + newlyAddedWildcardSourceTable);
    }

    /** Creates a source table after job startup and inserts initial rows for CDC capture. */
    private void createNewlyAddedWildcardTable(String newlyAddedWildcardSourceTable) {
        executeSql(
                "CREATE TABLE source."
                        + newlyAddedWildcardSourceTable
                        + " ("
                        + "id INTEGER NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                        + "order_number INTEGER NOT NULL,"
                        + "amount INTEGER NOT NULL,"
                        + "status VARCHAR(32) NOT NULL"
                        + ") AUTO_INCREMENT = 2001");
        executeSql(
                "INSERT INTO source."
                        + newlyAddedWildcardSourceTable
                        + " VALUES "
                        + "(2001, 10001, 1850, 'CREATED'),"
                        + "(2002, 10002, 4200, 'PAID')");
    }

    /**
     * Applies update and delete mutations to confirm the runtime table keeps streaming normally.
     */
    private void updateNewlyAddedWildcardTable(String newlyAddedWildcardSourceTable) {
        executeSql(
                "UPDATE source."
                        + newlyAddedWildcardSourceTable
                        + " SET status = 'SETTLED' WHERE id = 2002");
        executeSql("DELETE FROM source." + newlyAddedWildcardSourceTable + " WHERE id = 2001");
    }

    private List<List<Object>> getConnectionStatus(String user) {
        return query(
                "select USER,HOST,DB,COMMAND,TIME,STATE from information_schema.processlist where USER = '"
                        + user
                        + "'");
    }

    private List<List<Object>> query(String sql) {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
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

    // Execute SQL
    private void executeSql(String sql) {
        try (Connection connection = getJdbcConnection()) {
            connection.createStatement().execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void initSourceTable(String database, String tableName) {
        insertSourceTableRows(database, tableName, 1, 100);
    }

    private void insertSourceTableRows(
            String database, String tableName, int fromId, int toIdExclusive) {
        for (int i = fromId; i < toIdExclusive; i++) {
            executeSql(
                    "INSERT INTO "
                            + database
                            + "."
                            + tableName
                            + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                            + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                            + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                            + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                            + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                            + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                            + "VALUES ( "
                            + i
                            + ", 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                            + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                            + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                            + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                            + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                            + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                            + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                            + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1992 )");
        }
    }

    private void changeSourceTable(String database, String tableName) {
        for (int i = 100; i < 110; i++) {
            executeSql(
                    "INSERT INTO "
                            + database
                            + "."
                            + tableName
                            + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                            + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                            + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                            + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                            + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                            + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                            + "VALUES ( "
                            + i
                            + ", 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                            + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                            + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                            + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                            + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                            + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                            + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                            + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1992 )");
        }

        executeSql("DELETE FROM " + database + "." + tableName + " where id > 100");

        executeSql("UPDATE " + database + "." + tableName + " SET f_bigint = 10000 where id < 10");
    }

    /**
     * Seeds the source table, then runs a job that copies it to the sink table and checks that the
     * sink holds the seeded rows read by the snapshot phase, and afterwards an insert, an update
     * and a delete that only the incremental phase can deliver.
     */
    protected void checkSnapshotThenIncrementalData(TestContainer container, String confFile) {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        clearTable(MYSQL_DATABASE, SINK_TABLE);
        // rows 5, 6 and 8, which the snapshot phase reads
        upsertDeleteSourceTable(MYSQL_DATABASE, SOURCE_TABLE_1);
        insertCopyOfRow(MYSQL_DATABASE, SOURCE_TABLE_1, 5, 8);
        List<List<Object>> snapshotRows = query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1));
        Assertions.assertEquals(3, snapshotRows.size());

        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(confFile);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        // the budget includes the submission of the job
        await().atMost(3, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        snapshotRows,
                                        query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE))));

        // insert row 7, update row 5 and delete row 6 after the snapshot phase has been read
        insertCopyOfRow(MYSQL_DATABASE, SOURCE_TABLE_1, 5, 7);
        executeSql(
                "UPDATE "
                        + MYSQL_DATABASE
                        + "."
                        + SOURCE_TABLE_1
                        + " SET f_bigint = 20000 where id = 5");
        executeSql("DELETE FROM " + MYSQL_DATABASE + "." + SOURCE_TABLE_1 + " where id = 6");
        List<List<Object>> incrementalRows =
                query(getSourceQuerySQL(MYSQL_DATABASE, SOURCE_TABLE_1));
        Assertions.assertNotEquals(snapshotRows, incrementalRows);

        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        incrementalRows,
                                        query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE))));
    }

    /** Inserts a copy of the row {@code sourceId} under the primary key {@code targetId}. */
    private void insertCopyOfRow(String database, String tableName, int sourceId, int targetId) {
        String table = database + "." + tableName;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery("SELECT * FROM " + table + " WHERE 1 = 0")) {
            ResultSetMetaData metaData = resultSet.getMetaData();
            List<String> columns = new ArrayList<>();
            List<String> values = new ArrayList<>();
            for (int i = 1; i <= metaData.getColumnCount(); i++) {
                String column = "`" + metaData.getColumnName(i) + "`";
                columns.add(column);
                values.add(
                        "id".equalsIgnoreCase(metaData.getColumnName(i))
                                ? String.valueOf(targetId)
                                : column);
            }
            statement.execute(
                    String.format(
                            "INSERT INTO %s (%s) SELECT %s FROM %s WHERE id = %d",
                            table,
                            String.join(", ", columns),
                            String.join(", ", values),
                            table,
                            sourceId));
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void upsertDeleteSourceTable(String database, String tableName) {

        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                        + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                        + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                        + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                        + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                        + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                        + "VALUES ( 5, 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1992 )");
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                        + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                        + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                        + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                        + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                        + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                        + "VALUES ( 6, 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1999 )");
        executeSql("DELETE FROM " + database + "." + tableName + " where id = 2");

        executeSql("UPDATE " + database + "." + tableName + " SET f_bigint = 10000 where id = 3");
    }

    @Override
    @AfterAll
    public void tearDown() {
        // close Container
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
    }

    private void insertTimerFlushRow(String database, String tableName, int id) {
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " (id, f_smallint, f_int, f_bigint, f_varchar, f_date, f_datetime, f_timestamp, f_tinyint, f_json, f_year)"
                        + " VALUES ("
                        + id
                        + ", 1, 1, 1, 'timer-probe', '2024-01-01', '2024-01-01 00:00:00', '2024-01-01 00:00:00', 1, '{\"probe\":"
                        + id
                        + "}', 2024)");
    }

    private void clearTable(String database, String tableName) {
        executeSql("truncate table " + database + "." + tableName);
    }

    private String getSourceQuerySQL(String database, String tableName) {
        return String.format(SOURCE_SQL_TEMPLATE, database, tableName);
    }

    private String getSinkQuerySQL(String database, String tableName) {
        return String.format(SINK_SQL_TEMPLATE, database, tableName);
    }

    private String getQuerySQL(String database, String tableName) {
        return String.format(QUERY_SQL, database, tableName);
    }

    // Query SQL for column include list test (selecting only 10 specific columns)
    private static final String COLUMN_INCLUDE_SOURCE_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_varbinary as char) as f_varbinary, f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int from %s.%s";

    private static final String COLUMN_INCLUDE_SINK_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_varbinary as char) as f_varbinary, f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int from %s.%s";

    private String getColumnIncludeSourceQuerySQL(String database, String tableName) {
        return String.format(COLUMN_INCLUDE_SOURCE_SQL_TEMPLATE, database, tableName);
    }

    private String getColumnIncludeQuerySQL(String database, String tableName) {
        return String.format(COLUMN_INCLUDE_SINK_SQL_TEMPLATE, database, tableName);
    }

    private void upsertDeleteSourceTableColumnInclude(String database, String tableName) {
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                        + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                        + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                        + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                        + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                        + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                        + "VALUES ( 5, 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1992 )");
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " ( id, f_binary, f_blob, f_long_varbinary, f_longblob, f_tinyblob, f_varbinary, f_smallint,\n"
                        + "                                         f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer,\n"
                        + "                                         f_integer_unsigned, f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double,\n"
                        + "                                         f_double_precision, f_longtext, f_mediumtext, f_text, f_tinytext, f_varchar, f_date, f_datetime,\n"
                        + "                                         f_timestamp, f_bit1, f_bit64, f_char, f_enum, f_mediumblob, f_long_varchar, f_real, f_time,\n"
                        + "                                         f_tinyint, f_tinyint_unsigned, f_json, f_year )\n"
                        + "VALUES ( 6, 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         123456789, 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'This is a text field', 'This is a tiny text field', 'This is a varchar field', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\" }', 1999 )");
        executeSql("DELETE FROM " + database + "." + tableName + " where id = 2");
        executeSql("UPDATE " + database + "." + tableName + " SET f_bigint = 10000 where id = 3");
    }
}
