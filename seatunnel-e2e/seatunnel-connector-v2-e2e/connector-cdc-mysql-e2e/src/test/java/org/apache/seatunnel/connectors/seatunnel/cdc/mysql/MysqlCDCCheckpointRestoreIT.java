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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.MySqlIncrementalSourceFactory;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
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
import org.apache.seatunnel.e2e.common.util.ContainerUtil;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "Currently SPARK and FLINK do not support restore")
public class MysqlCDCCheckpointRestoreIT extends TestSuiteBase implements TestResource {

    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";
    private static final String MYSQL_DATABASE = "mysql_cdc";
    private static final String SOURCE_TABLE = "mysql_cdc_e2e_source_table_no_primary_key";
    private static final String SINK_TABLE = "mysql_cdc_e2e_sink_table_checkpoint_restore";
    private static final String CONF_FILE = "/mysqlcdc_to_mysql_with_checkpoint_restore.conf";
    private static final String SNAPSHOT_RECOVERY_SOURCE_TABLE =
            "mysql_cdc_e2e_source_table_snapshot_recovery";

    private static final String SNAPSHOT_RECOVERY_CONF_FILE =
            "/mysqlcdc_to_mysql_snapshot_emission_checkpoint_restore.conf";

    private static final int SNAPSHOT_RECOVERY_ROWS = 5000;

    private volatile GenericContainer<?> engineContainer;

    private static final String SOURCE_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, f_year from %s.%s";
    private static final String SINK_SQL_TEMPLATE =
            "select id, cast(f_binary as char) as f_binary, cast(f_blob as char) as f_blob, cast(f_long_varbinary as char) as f_long_varbinary,"
                    + " cast(f_longblob as char) as f_longblob, cast(f_tinyblob as char) as f_tinyblob, cast(f_varbinary as char) as f_varbinary,"
                    + " f_smallint, f_smallint_unsigned, f_mediumint, f_mediumint_unsigned, f_int, f_int_unsigned, f_integer, f_integer_unsigned,"
                    + " f_bigint, f_bigint_unsigned, f_numeric, f_decimal, f_float, f_double, f_double_precision, f_longtext, f_mediumtext,"
                    + " f_text, f_tinytext, f_varchar, f_date, f_datetime, f_timestamp, f_bit1, cast(f_bit64 as char) as f_bit64, f_char,"
                    + " f_enum, cast(f_mediumblob as char) as f_mediumblob, f_long_varchar, f_real, f_time, f_tinyint, f_tinyint_unsigned,"
                    + " f_json, cast(f_year as year) from %s.%s";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase inventoryDatabase =
            new UniqueDatabase(
                    MYSQL_CONTAINER,
                    MYSQL_DATABASE,
                    MYSQL_USER_NAME,
                    MYSQL_USER_PASSWORD,
                    MYSQL_DATABASE);

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> {
                engineContainer = container;
                DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                        .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");
            };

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
    public void testMysqlCdcRestoreFromCheckpointWithoutSnapshotReplay(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long sourceJobId = JobIdGenerator.newJobId();
        long restoreJobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(sourceJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(
                                                        String.valueOf(sourceJobId))
                                                > 0));

        container.stopJob(String.valueOf(sourceJobId));
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(sourceJobId))));
        Assertions.assertEquals(0, sourceJobFuture.get().getExitCode());

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJobWithCheckpoint(
                                        CONF_FILE,
                                        String.valueOf(sourceJobId),
                                        String.valueOf(restoreJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        container.stopJob(String.valueOf(restoreJobId));
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(restoreJobId))));
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Verifies that a savepoint taken after the incremental stream starts can restore the same job
     * without replaying already replicated CDC records.
     *
     * @param container engine test container used to run and restore the job
     * @throws Exception when savepoint or restore fails
     */
    @TestTemplate
    public void testMysqlCdcSavepointRestoreDuringIncrementalStreaming(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long jobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, jobId, 1);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        awaitJobStatus(container, jobId, "SAVEPOINT_DONE");
        Assertions.assertEquals(0, sourceJobFuture.get().getExitCode());

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobStatus(container, jobId, "RUNNING");
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 11));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 12));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 21));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 22));

        container.stopJob(String.valueOf(jobId));
        awaitJobStatus(container, jobId, "CANCELED");
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Verifies that a full pipeline failure after completed checkpoints can restore from the last
     * checkpoint and converge source and sink contents again.
     *
     * @param container engine test container used to run and restore the job
     * @throws Exception when the failure injection or restore flow fails
     */
    @TestTemplate
    public void testMysqlCdcRestoresAfterCheckpointedFullPipelineFailure(TestContainer container)
            throws Exception {
        clearTable(MYSQL_DATABASE, SOURCE_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 1, 2, 3);
        createAppendOnlySinkTable(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        long sourceJobId = JobIdGenerator.newJobId();
        long restoreJobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> sourceJobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(sourceJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, sourceJobId, 1);

        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 11, 12);
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);
        awaitCompletedCheckpointCountAtLeast(container, sourceJobId, 2);

        addPrimaryKeyOnId(MYSQL_DATABASE, SINK_TABLE);

        // Insert a duplicate id after the checkpoint to trigger a sink-side pipeline failure
        // without deleting already replicated sink data.
        insertCheckpointRestoreRow(MYSQL_DATABASE, SOURCE_TABLE, 12);
        awaitJobStatus(container, sourceJobId, "FAILED");
        Assertions.assertNotEquals(0, sourceJobFuture.get().getExitCode());

        dropPrimaryKey(MYSQL_DATABASE, SINK_TABLE);
        insertCheckpointRestoreRows(MYSQL_DATABASE, SOURCE_TABLE, 21, 22);

        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJobWithCheckpoint(
                                        CONF_FILE,
                                        String.valueOf(sourceJobId),
                                        String.valueOf(restoreJobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        awaitJobStatus(container, restoreJobId, "RUNNING");
        awaitSourceAndSinkConsistent(MYSQL_DATABASE, SOURCE_TABLE, SINK_TABLE);

        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 1));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 2));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 3));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 11));
        Assertions.assertEquals(2L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 12));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 21));
        Assertions.assertEquals(1L, getRowCountById(MYSQL_DATABASE, SINK_TABLE, 22));

        container.stopJob(String.valueOf(restoreJobId));
        awaitJobStatus(container, restoreJobId, "CANCELED");
        Assertions.assertEquals(0, restoreFuture.get().getExitCode());
    }

    /**
     * Requests a savepoint while a source exactly-once snapshot is emitting, then verifies that
     * restoring the completed savepoint does not replay any part of that snapshot.
     *
     * @param container engine test container used to run and restore the job
     * @throws Exception when the database gate, savepoint, or restore fails
     */
    @TestTemplate
    public void testMysqlCdcExactlyOnceSnapshotEmissionCheckpointRestore(TestContainer container)
            throws Exception {
        executeSql("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + SNAPSHOT_RECOVERY_SOURCE_TABLE);
        executeSql(
                "CREATE TABLE "
                        + MYSQL_DATABASE
                        + "."
                        + SNAPSHOT_RECOVERY_SOURCE_TABLE
                        + " LIKE "
                        + MYSQL_DATABASE
                        + "."
                        + SOURCE_TABLE);
        executeSql(
                "ALTER TABLE "
                        + MYSQL_DATABASE
                        + "."
                        + SNAPSHOT_RECOVERY_SOURCE_TABLE
                        + " MODIFY id INT NOT NULL, ADD PRIMARY KEY (id)");
        // Exceed the engine queue (2048 blocking / 1024 disruptor) plus the
        // MultiTableSink writer queue (1024) to backpressure the single snapshot emission.
        insertSnapshotRecoveryRows(1, SNAPSHOT_RECOVERY_ROWS);
        createAppendOnlySinkTable(MYSQL_DATABASE, SNAPSHOT_RECOVERY_SOURCE_TABLE, SINK_TABLE);
        dropPrimaryKey(MYSQL_DATABASE, SINK_TABLE);

        String lockName = "snapshot-emission-" + UUID.randomUUID();
        String triggerName = "gate_snapshot_emission";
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
                        + " FOR EACH ROW BEGIN IF NEW.id = 3 THEN "
                        + "IF GET_LOCK('"
                        + lockName
                        + "', 120) <> 1 THEN SIGNAL SQLSTATE '45000' "
                        + "SET MESSAGE_TEXT = 'snapshot emission gate timed out'; END IF; "
                        + "DO RELEASE_LOCK('"
                        + lockName
                        + "'); END IF; END");

        long jobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> jobFuture = null;
        CompletableFuture<Container.ExecResult> restoreFuture = null;
        try (Connection gateConnection = getJdbcConnection();
                Statement gate = gateConnection.createStatement()) {
            try (ResultSet acquired = gate.executeQuery("SELECT GET_LOCK('" + lockName + "', 0)")) {
                Assertions.assertTrue(acquired.next());
                Assertions.assertEquals(1, acquired.getInt(1));
            }
            try {
                jobFuture =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        return container.executeJob(
                                                SNAPSHOT_RECOVERY_CONF_FILE, String.valueOf(jobId));
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                });
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> {
                                    Assertions.assertEquals(
                                            1L,
                                            ((Number)
                                                            query(
                                                                            "SELECT COUNT(*) FROM performance_schema.metadata_locks l "
                                                                                    + "JOIN performance_schema.threads t ON l.OWNER_THREAD_ID = t.THREAD_ID "
                                                                                    + "WHERE l.OBJECT_TYPE = 'USER LEVEL LOCK' AND l.OBJECT_NAME = '"
                                                                                    + lockName
                                                                                    + "' AND l.LOCK_STATUS = 'PENDING' AND t.PROCESSLIST_STATE = 'User lock' "
                                                                                    + "AND t.PROCESSLIST_USER = 'st_user_sink' AND t.PROCESSLIST_INFO LIKE '%"
                                                                                    + SINK_TABLE
                                                                                    + "%'")
                                                                    .get(0)
                                                                    .get(0))
                                                    .longValue(),
                                            "the real sink INSERT must be waiting on the database gate");
                                });

                log.info(
                        "Sink INSERT is waiting on the unique snapshot emission lock {}", lockName);
                assertSnapshotSpillDirectories(true);

                CompletableFuture<Container.ExecResult> savepointFuture =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        return container.savepointJob(String.valueOf(jobId));
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                });
                awaitCheckpointBlockedOnSnapshotEmitter();
                Assertions.assertFalse(
                        savepointFuture.isDone(),
                        "the savepoint must not commit a prefix of the source snapshot");

                gate.executeQuery("SELECT RELEASE_LOCK('" + lockName + "')").close();
                Assertions.assertEquals(0, savepointFuture.get(60, TimeUnit.SECONDS).getExitCode());
                awaitJobStatus(container, jobId, "SAVEPOINT_DONE");
                Assertions.assertEquals(0, jobFuture.get(60, TimeUnit.SECONDS).getExitCode());
                assertSnapshotRowsReplicatedOnce(SNAPSHOT_RECOVERY_ROWS);
                assertSnapshotSpillDirectories(false);

                insertSnapshotRecoveryRows(SNAPSHOT_RECOVERY_ROWS + 1, SNAPSHOT_RECOVERY_ROWS + 1);
                restoreFuture =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        return container.restoreJob(
                                                SNAPSHOT_RECOVERY_CONF_FILE, String.valueOf(jobId));
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                });
                awaitJobStatus(container, jobId, "RUNNING");
                Awaitility.await()
                        .atMost(60, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> assertSnapshotRowsReplicatedOnce(SNAPSHOT_RECOVERY_ROWS + 1));
                container.stopJob(String.valueOf(jobId));
                awaitJobStatus(container, jobId, "CANCELED");
                Assertions.assertEquals(0, restoreFuture.get(60, TimeUnit.SECONDS).getExitCode());
                assertSnapshotSpillDirectories(false);
            } finally {
                gate.executeQuery("SELECT RELEASE_LOCK('" + lockName + "')").close();
                executeSql("DROP TRIGGER IF EXISTS " + MYSQL_DATABASE + "." + triggerName);
                if ((jobFuture != null && !jobFuture.isDone())
                        || (restoreFuture != null && !restoreFuture.isDone())) {
                    container.cancelJob(String.valueOf(jobId));
                }
            }
        }
    }

    /** Checks spill ownership and cleanup in this test's live engine before container teardown. */
    private void assertSnapshotSpillDirectories(boolean expected) throws Exception {
        if (expected) {
            Container.ExecResult processes = engineContainer.execInContainer("jps");
            Assertions.assertEquals(0, processes.getExitCode());
            String pid =
                    Arrays.stream(processes.getStdout().split("\n"))
                            .filter(line -> line.contains("SeaTunnelServer"))
                            .map(line -> line.trim().split("\\s+")[0])
                            .findFirst()
                            .orElseThrow(() -> new AssertionError("engine JVM not found"));
            Container.ExecResult properties =
                    engineContainer.execInContainer("jcmd", pid, "VM.system_properties");
            Assertions.assertEquals(0, properties.getExitCode());
            Assertions.assertTrue(
                    Arrays.asList(properties.getStdout().split("\n"))
                            .contains("java.io.tmpdir=/tmp"),
                    "the spill assertion must inspect the engine JVM's actual temporary directory");
        }
        Container.ExecResult directories =
                engineContainer.execInContainer(
                        "find",
                        "/tmp",
                        "-maxdepth",
                        "1",
                        "-type",
                        "d",
                        "-name",
                        "seatunnel-cdc-snapshot-*");
        Assertions.assertEquals(0, directories.getExitCode());
        log.info(
                "Snapshot spill directories expected={}: {}",
                expected,
                directories.getStdout().trim());
        Assertions.assertEquals(
                expected,
                !directories.getStdout().trim().isEmpty(),
                "snapshot spill must exist during blocked emission and be removed after release");
    }

    /** Waits for a real checkpoint barrier to contend on the snapshot emitter's monitor. */
    private void awaitCheckpointBlockedOnSnapshotEmitter() {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertNotNull(engineContainer);
                            List<String> threads = new ArrayList<>();
                            ContainerUtil.getJVMThreads(engineContainer)
                                    .forEach(thread -> threads.add(thread.getV2()));
                            boolean blockedOnEmitter = false;
                            for (String checkpoint : threads) {
                                if (!checkpoint.contains("SourceFlowLifeCycle.triggerBarrier")
                                        || !checkpoint.contains(
                                                "java.lang.Thread.State: BLOCKED")) {
                                    continue;
                                }
                                Matcher waiting =
                                        Pattern.compile("- waiting to lock <(0x[0-9a-f]+)>")
                                                .matcher(checkpoint);
                                while (waiting.find()) {
                                    String monitor = "- locked <" + waiting.group(1) + ">";
                                    for (String emitter : threads) {
                                        if (emitter.contains(
                                                        "IncrementalSourceRecordEmitter.emitRecord")
                                                && emitter.contains(monitor)) {
                                            log.info(
                                                    "Checkpoint blocked on snapshot emitter monitor {}:\n{}\n{}",
                                                    waiting.group(1),
                                                    checkpoint,
                                                    emitter);
                                            blockedOnEmitter = true;
                                        }
                                    }
                                }
                            }
                            Assertions.assertTrue(
                                    blockedOnEmitter,
                                    "a checkpoint must be BLOCKED on the exact monitor held by the snapshot emitter");
                        });
    }

    /** Checks full contents and multiplicity in an append-only sink without an upsert key. */
    private void assertSnapshotRowsReplicatedOnce(int expectedRows) {
        Assertions.assertIterableEquals(
                query(
                        getSourceQuerySQL(MYSQL_DATABASE, SNAPSHOT_RECOVERY_SOURCE_TABLE)
                                + " ORDER BY id"),
                query(getSinkQuerySQL(MYSQL_DATABASE, SINK_TABLE) + " ORDER BY id"));
        Assertions.assertEquals(
                expectedRows,
                ((Number)
                                query("SELECT COUNT(*) FROM " + MYSQL_DATABASE + "." + SINK_TABLE)
                                        .get(0)
                                        .get(0))
                        .intValue());
        Assertions.assertTrue(
                query(
                                "SELECT id FROM "
                                        + MYSQL_DATABASE
                                        + "."
                                        + SINK_TABLE
                                        + " GROUP BY id HAVING COUNT(*) <> 1")
                        .isEmpty(),
                "every expected source id must have exactly one sink INSERT");
    }

    /** Seeds a small single split without depending on date/year values derived from the id. */
    private void insertSnapshotRecoveryRows(int firstId, int lastId) throws SQLException {
        try (Connection connection = getJdbcConnection();
                PreparedStatement insert =
                        connection.prepareStatement(
                                "INSERT INTO "
                                        + MYSQL_DATABASE
                                        + "."
                                        + SNAPSHOT_RECOVERY_SOURCE_TABLE
                                        + " (id, f_text) VALUES (?, ?)")) {
            for (int id = firstId; id <= lastId; id++) {
                insert.setInt(1, id);
                insert.setString(2, "snapshot-recovery-" + id);
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    /**
     * Exercises binlog output for reader ownership recovery under both legacy and current
     * checkpoints.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @SuppressWarnings("unchecked")
    void testIncrementalReaderOwnershipRecovery(boolean legacy) throws Exception {
        List<String> tableNames = Arrays.asList("restore_owner_a", "restore_owner_b");
        BinlogOffset start;
        BinlogOffset end;
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            for (String table : tableNames) {
                statement.execute("DROP TABLE IF EXISTS " + MYSQL_DATABASE + "." + table);
                statement.execute(
                        "CREATE TABLE " + MYSQL_DATABASE + "." + table + " (id INT PRIMARY KEY)");
                statement.execute("INSERT INTO " + MYSQL_DATABASE + "." + table + " VALUES (1)");
            }
            try (ResultSet status = statement.executeQuery("SHOW MASTER STATUS")) {
                Assertions.assertTrue(status.next());
                start = new BinlogOffset(status.getString("File"), status.getLong("Position"));
            }
            for (String table : tableNames) {
                statement.execute("INSERT INTO " + MYSQL_DATABASE + "." + table + " VALUES (2)");
            }
            try (ResultSet status = statement.executeQuery("SHOW MASTER STATUS")) {
                Assertions.assertTrue(status.next());
                end = new BinlogOffset(status.getString("File"), status.getLong("Position"));
            }
        }
        List<String> capturedTables =
                tableNames.stream()
                        .map(table -> MYSQL_DATABASE + "." + table)
                        .collect(Collectors.toList());
        MySqlIncrementalSourceFactory sourceFactory = new MySqlIncrementalSourceFactory();
        Map<String, Object> options = new HashMap<>();
        options.put(ConnectorCommonOptions.PLUGIN_NAME.key(), sourceFactory.factoryIdentifier());
        options.put("url", MYSQL_CONTAINER.getJdbcUrl());
        options.put("username", MYSQL_USER_NAME);
        options.put("password", MYSQL_USER_PASSWORD);
        options.put("table-names", capturedTables);
        options.put("server-id", "6654-6655");
        options.put("startup.mode", "specific");
        options.put("startup.specific-offset.file", start.getFilename());
        options.put("startup.specific-offset.pos", start.getPosition());
        options.put("stop.mode", "specific");
        options.put("stop.specific-offset.file", end.getFilename());
        options.put("stop.specific-offset.pos", end.getPosition());
        options.put("incremental.parallelism", 1);
        SeaTunnelSource<SeaTunnelRow, SourceSplitBase, PendingSplitsState> source =
                sourceFactory
                        .<SeaTunnelRow, SourceSplitBase, PendingSplitsState>restoreSource(
                                new TableSourceFactoryContext(
                                        ReadonlyConfig.fromMap(options),
                                        getClass().getClassLoader()),
                                Collections.emptyList())
                        .createSource();
        SourceSplitEnumerator.Context<SourceSplitBase> enumContext =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(enumContext.currentParallelism()).thenReturn(2);
        Mockito.when(enumContext.registeredReaders())
                .thenReturn(new HashSet<>(Arrays.asList(0, 1)));
        IncrementalPhaseState checkpoint =
                legacy
                        ? new IncrementalPhaseState(start, end, true)
                        : new IncrementalPhaseState(
                                start,
                                end,
                                true,
                                Collections.emptyList(),
                                capturedTables.stream()
                                        .map(TableId::parse)
                                        .collect(Collectors.toSet()));
        SourceSplitEnumerator<SourceSplitBase, PendingSplitsState> enumerator =
                source.restoreEnumerator(enumContext, checkpoint);
        List<SourceReader<SeaTunnelRow, SourceSplitBase>> readers = new ArrayList<>();
        Set<Integer> finished = new HashSet<>();
        List<String> records = new ArrayList<>();
        Collector<SeaTunnelRow> collector = Mockito.mock(Collector.class);
        Mockito.when(collector.getCheckpointLock()).thenReturn(records);
        Mockito.doAnswer(
                        invocation -> {
                            SeaTunnelRow row = invocation.getArgument(0);
                            records.add(row.getTableId() + ":" + row.getField(0));
                            return null;
                        })
                .when(collector)
                .collect(Mockito.any(SeaTunnelRow.class));
        try {
            for (int i = 0; i < 2; i++) {
                int readerId = i;
                SourceReader.Context readerContext =
                        Mockito.mock(SourceReader.Context.class, Mockito.RETURNS_DEEP_STUBS);
                Mockito.when(readerContext.getIndexOfSubtask()).thenReturn(readerId);
                Mockito.when(readerContext.getBoundedness()).thenReturn(source.getBoundedness());
                Mockito.doAnswer(
                                invocation -> {
                                    enumerator.handleSplitRequest(readerId);
                                    return null;
                                })
                        .when(readerContext)
                        .sendSplitRequest();
                Mockito.doAnswer(
                                invocation -> {
                                    enumerator.handleSourceEvent(
                                            readerId, invocation.getArgument(0));
                                    return null;
                                })
                        .when(readerContext)
                        .sendSourceEventToEnumerator(Mockito.any(SourceEvent.class));
                Mockito.doAnswer(
                                invocation -> {
                                    finished.add(readerId);
                                    return null;
                                })
                        .when(readerContext)
                        .signalNoMoreElement();
                SourceReader<SeaTunnelRow, SourceSplitBase> reader =
                        source.createReader(readerContext);
                readers.add(reader);
                reader.open();
            }
            IncrementalSplit split =
                    new IncrementalSplit(
                            "incremental-split-0",
                            capturedTables.stream()
                                    .map(TableId::parse)
                                    .collect(Collectors.toList()),
                            start,
                            end,
                            Collections.emptyList());
            readers.get(1).addSplits(Collections.singletonList(split));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .addSplits(
                                                Collections.singletonList(
                                                        invocation.getArgument(1)));
                                return null;
                            })
                    .when(enumContext)
                    .assignSplit(Mockito.anyInt(), Mockito.any(SourceSplitBase.class));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .handleSourceEvent(invocation.getArgument(1));
                                return null;
                            })
                    .when(enumContext)
                    .sendEventToSourceReader(Mockito.anyInt(), Mockito.any(SourceEvent.class));
            Mockito.doAnswer(
                            invocation -> {
                                readers.get((Integer) invocation.getArgument(0))
                                        .handleNoMoreSplits();
                                return null;
                            })
                    .when(enumContext)
                    .signalNoMoreSplits(Mockito.anyInt());
            enumerator.open();
            enumerator.run();
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                for (int i = 0; i < readers.size(); i++) {
                                    if (!finished.contains(i)) {
                                        readers.get(i).pollNext(collector);
                                    }
                                }
                                Assertions.assertEquals(2, finished.size());
                            });
            Assertions.assertEquals(
                    capturedTables.stream()
                            .map(table -> table + ":2")
                            .sorted()
                            .collect(Collectors.toList()),
                    records.stream().sorted().collect(Collectors.toList()));
        } finally {
            for (SourceReader<SeaTunnelRow, SourceSplitBase> reader : readers) {
                reader.close();
            }
            enumerator.close();
        }
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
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
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void executeSql(String sql) {
        try (Connection connection = getJdbcConnection()) {
            connection.createStatement().execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void clearTable(String database, String tableName) {
        executeSql("truncate table " + database + "." + tableName);
    }

    /**
     * Waits until the target job reaches the expected terminal or running state.
     *
     * @param container test container hosting the job
     * @param jobId target job id
     * @param expectedStatus expected status string from REST polling
     */
    private void awaitJobStatus(TestContainer container, long jobId, String expectedStatus) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        container.getJobStatus(String.valueOf(jobId))));
    }

    /**
     * Waits until the target job exposes at least the required number of completed checkpoints.
     *
     * @param container test container hosting the job
     * @param jobId target job id
     * @param expectedCompletedCheckpoints minimum completed checkpoint count
     */
    private void awaitCompletedCheckpointCountAtLeast(
            TestContainer container, long jobId, long expectedCompletedCheckpoints) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(String.valueOf(jobId))
                                                >= expectedCompletedCheckpoints));
    }

    private void awaitSourceAndSinkConsistent(
            String database, String sourceTable, String sinkTable) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(getSourceQuerySQL(database, sourceTable)),
                                        query(getSinkQuerySQL(database, sinkTable))));
    }

    private void createAppendOnlySinkTable(String database, String sourceTable, String sinkTable) {
        executeSql("DROP TABLE IF EXISTS " + database + "." + sinkTable);
        executeSql(
                "CREATE TABLE "
                        + database
                        + "."
                        + sinkTable
                        + " LIKE "
                        + database
                        + "."
                        + sourceTable);
    }

    /**
     * Adds a primary key on the replicated id column to make a duplicate CDC event fail in the
     * append-only sink table.
     *
     * @param database target database
     * @param tableName target sink table
     */
    private void addPrimaryKeyOnId(String database, String tableName) {
        executeSql("ALTER TABLE " + database + "." + tableName + " ADD PRIMARY KEY (id)");
    }

    /**
     * Drops the temporary primary key so the restored pipeline can replay duplicate source rows
     * again.
     *
     * @param database target database
     * @param tableName target sink table
     */
    private void dropPrimaryKey(String database, String tableName) {
        executeSql("ALTER TABLE " + database + "." + tableName + " DROP PRIMARY KEY");
    }

    private long getRowCountById(String database, String tableName, int id) {
        List<List<Object>> result =
                query("select count(*) from " + database + "." + tableName + " where id = " + id);
        Object value = result.get(0).get(0);
        return value instanceof Number
                ? ((Number) value).longValue()
                : Long.parseLong(String.valueOf(value));
    }

    private void insertCheckpointRestoreRows(String database, String tableName, int... ids) {
        for (int id : ids) {
            insertCheckpointRestoreRow(database, tableName, id);
        }
    }

    private void insertCheckpointRestoreRow(String database, String tableName, int id) {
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
                        + id
                        + ", 0x61626374000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000,\n"
                        + "         0x68656C6C6F, 0x18000000789C0BC9C82C5600A244859CFCBC7485B2C4A2A4CCBCC4A24A00697308D4, NULL,\n"
                        + "         0x74696E79626C6F62, 0x48656C6C6F20776F726C64, 12345, 54321, 123456, 654321, 1234567, 7654321, 1234567, 7654321,\n"
                        + "         "
                        + (123456789L + id)
                        + ", 987654321, 123, 789, 12.34, 56.78, 90.12, 'This is a long text field', 'This is a medium text field',\n"
                        + "         'checkpoint-restore-row-"
                        + id
                        + "', 'This is a tiny text field', 'checkpoint-restore-varchar-"
                        + id
                        + "', '2022-04-27', '2022-04-27 14:30:00',\n"
                        + "         '2023-04-27 11:08:40', 1, b'0101010101010101010101010101010101010101010101010101010101010101', 'C', 'enum2',\n"
                        + "         0x1B000000789C0BC9C82C5600A24485DCD494CCD25C85A49CFC2485B4CCD49C140083FF099A, 'This is a long varchar field',\n"
                        + "         12.345, '14:30:00', -128, 255, '{ \"key\": \"value\", \"id\": "
                        + id
                        + " }', "
                        + (2000 + id)
                        + " )");
    }

    private String getSourceQuerySQL(String database, String tableName) {
        return String.format(SOURCE_SQL_TEMPLATE, database, tableName);
    }

    private String getSinkQuerySQL(String database, String tableName) {
        return String.format(SINK_SQL_TEMPLATE, database, tableName);
    }

    @Override
    @AfterAll
    public void tearDown() {
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
    }
}
