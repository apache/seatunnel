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
package org.apache.seatunnel.connectors.seatunnel.cdc.oracle;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JdbcUtil;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.lifecycle.Startables;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK},
        disabledReason = "Currently SPARK do not support cdc")
public class OracleCDCIT extends AbstractOracleCDCIT implements TestResource {

    private static final String SOURCE_TABLE_NO_PRIMARY_KEY = "FULL_TYPES_NO_PRIMARY_KEY";

    private static final String SINK_TABLE1 = "SINK_FULL_TYPES";
    private static final String SINK_TABLE2 = "SINK_FULL_TYPES2";
    private static final String SOURCE_SQL_TEMPLATE = "select * from %s.%s ORDER BY ID";

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(oracle.jdbc.driver.OracleDriver.class)
                            .copyTo(container, ORACLE_CDC_PLUGIN_LIB);

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        log.info("Starting Oracle containers...");
        Startables.deepStart(Stream.of(ORACLE_CONTAINER)).join();
        log.info("Oracle containers are started.");
        createAndInitialize("column_type_test", ADMIN_USER, ADMIN_PWD);
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {
        ORACLE_CONTAINER.stop();
    }

    @TestTemplate
    public void testOracleCdcPartition(TestContainer container) throws Exception {
        String sourceTable = "PARTITION_SOURCE_TABLE";
        String sinkTable = "PARTITION_SINK_TABLE";
        clearTable(SCEHMA_NAME, sinkTable);
        clearTable(SCEHMA_NAME, sourceTable);

        insertSourceTable(SCEHMA_NAME, sourceTable);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/oraclecdc_to_oracle_with_partition.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, sourceTable)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, sinkTable)));
                        });

        // insert update delete
        updateSourceTable(SCEHMA_NAME, sourceTable);

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, sourceTable)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, sinkTable)));
                        });
    }

    @TestTemplate
    public void testOracleCdcCheckDataE2e(TestContainer container) throws Exception {
        checkDataForTheJob(container, "/oraclecdc_to_oracle.conf", false);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "The SCN gap detection log is read from the zeta server log.")
    public void testOracleCdcCheckDataE2eWithScnGapDetection(TestContainer container)
            throws Exception {
        checkScnGapDetection(container, "/oraclecdc_to_oracle_with_scn_gap_detection.conf");
    }

    /**
     * Runs the job and checks that its streaming loop read the SCN times and found a gap. The
     * server log starts each line of a job with the job id, so only warnings of this job count.
     */
    static void checkScnGapDetection(TestContainer container, String jobConfPath) throws Exception {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Void> job = checkDataForTheJob(container, jobConfPath, false, jobId);

        await().atMost(120000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        Arrays.stream(container.getServerLogs().split("\n"))
                                                .anyMatch(
                                                        line ->
                                                                line.startsWith("[" + jobId + "]")
                                                                        && line.contains(
                                                                                "Detected possible SCN gap")),
                                        "No SCN gap warning of job " + jobId));
        Assertions.assertFalse(job.isDone(), "The streaming job is no longer running");
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "Heartbeat action query is currently only supported by the zeta engine.")
    public void testOracleCdcCheckDataE2eWithHeartbeat(TestContainer container) throws Exception {
        String createHeartbeatTable =
                "BEGIN "
                        + "   EXECUTE IMMEDIATE 'CREATE TABLE "
                        + SCEHMA_NAME
                        + ".heartbeat ("
                        + "       ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
                        + "   )'; "
                        + "EXCEPTION "
                        + "   WHEN OTHERS THEN "
                        + "      IF SQLCODE != -955 THEN "
                        + "         RAISE; "
                        + "      END IF; "
                        + "END;";
        executeSql(createHeartbeatTable);
        clearTable(SCEHMA_NAME, "heartbeat");

        checkDataForTheJob(container, "/oraclecdc_to_oracle_with_heartbeat.conf", false);

        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<List<Object>> query =
                                    querySql("SELECT * FROM " + SCEHMA_NAME + ".heartbeat");
                            Assertions.assertFalse(query.isEmpty());
                        });
    }

    @TestTemplate
    public void testOracleCdcCheckDataE2eForUseSelectCount(TestContainer container)
            throws Exception {
        checkDataForTheJob(container, "/oraclecdc_to_oracle_use_select_count.conf", false);
    }

    @TestTemplate
    public void testOracleCdcCheckDataE2eForSkipAnalysis(TestContainer container) throws Exception {
        checkDataForTheJob(container, "/oraclecdc_to_oracle_skip_analysis.conf", true);
    }

    private static void checkDataForTheJob(
            TestContainer container, String jobConfPath, Boolean skipAnalysis) throws Exception {
        checkDataForTheJob(container, jobConfPath, skipAnalysis, null);
    }

    private static CompletableFuture<Void> checkDataForTheJob(
            TestContainer container, String jobConfPath, Boolean skipAnalysis, String jobId)
            throws Exception {
        clearTable(SCEHMA_NAME, SOURCE_TABLE1);
        clearTable(SCEHMA_NAME, SOURCE_TABLE2);
        clearTable(SCEHMA_NAME, SINK_TABLE1);
        clearTable(SCEHMA_NAME, SINK_TABLE2);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE1);

        if (skipAnalysis) {
            // analyzeTable before execute job
            String analyzeTable =
                    String.format(
                            "analyze table "
                                    + "\"DEBEZIUM\".\"FULL_TYPES\" "
                                    + "compute statistics for table");
            log.info("analyze table {}", analyzeTable);
            try (Connection connection = getJdbcConnection(ORACLE_CONTAINER);
                    Statement statement = connection.createStatement()) {
                statement.execute(analyzeTable);
            }
        }

        CompletableFuture<Void> job =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                if (jobId == null) {
                                    container.executeJob(jobConfPath);
                                } else {
                                    container.executeJob(jobConfPath, jobId);
                                }
                            } catch (Exception e) {
                                log.error("Commit task exception :" + e.getMessage());
                                throw new RuntimeException(e);
                            }
                            return null;
                        });

        // snapshot stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SOURCE_TABLE1)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });

        // insert update delete
        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE1);

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SOURCE_TABLE1)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });
        return job;
    }

    @TestTemplate
    public void testOracleCdcCheckDataWithNoPrimaryKey(TestContainer container) throws Exception {

        clearTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);
        clearTable(SCEHMA_NAME, SINK_TABLE1);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/oraclecdc_to_oracle_with_no_primary_key.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(
                                            getSourceQuerySQL(
                                                    SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });

        // insert update delete
        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(
                                            getSourceQuerySQL(
                                                    SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });
    }

    @TestTemplate
    public void testOracleCdcCheckDataWithCustomPrimaryKey(TestContainer container)
            throws Exception {

        clearTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);
        clearTable(SCEHMA_NAME, SINK_TABLE1);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob("/oraclecdc_to_oracle_with_custom_primary_key.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // snapshot stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(
                                            getSourceQuerySQL(
                                                    SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });

        // insert update delete
        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    querySql(
                                            getSourceQuerySQL(
                                                    SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY)),
                                    querySql(getSourceQuerySQL(SCEHMA_NAME, SINK_TABLE1)));
                        });
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason =
                    "This case requires obtaining the task health status and manually canceling the canceled task, which is currently only supported by the zeta engine.")
    public void testOracleCdcMetadataTransStopsAfterCancel(TestContainer container)
            throws Exception {

        clearTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);
        clearTable(SCEHMA_NAME, SINK_TABLE1);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);
        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        "/oraclecdc_to_metadata_trans.conf", String.valueOf(jobId));
                            } catch (Exception e) {
                                log.error("Commit task exception :" + e.getMessage());
                                throw new RuntimeException(e);
                            }
                        });
        TimeUnit.SECONDS.sleep(10);
        // insert update delete
        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE_NO_PRIMARY_KEY);
        TimeUnit.SECONDS.sleep(20);
        await().atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () -> {
                            String jobStatus = container.getJobStatus(String.valueOf(jobId));
                            Assertions.assertEquals("RUNNING", jobStatus);
                        });
        Container.ExecResult cancelJobResult = container.cancelJob(String.valueOf(jobId));
        Assertions.assertEquals(0, cancelJobResult.getExitCode(), cancelJobResult.getStderr());
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        "CANCELED",
                                        container.getJobStatus(String.valueOf(jobId)),
                                        "Oracle CDC job should reach CANCELED after cancellation."));
        Container.ExecResult jobResult = jobFuture.get(30, TimeUnit.SECONDS);
        Assertions.assertEquals(0, jobResult.getExitCode(), jobResult.getStderr());
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testOracleCdcMultiTableE2e(TestContainer container)
            throws IOException, InterruptedException {

        clearTable(SCEHMA_NAME, SOURCE_TABLE1);
        clearTable(SCEHMA_NAME, SOURCE_TABLE2);
        clearTable(SCEHMA_NAME, SINK_TABLE1);
        clearTable(SCEHMA_NAME, SINK_TABLE2);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE1);
        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE2);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/oraclecdc_to_oracle_with_multi_table_mode_two_table.conf");
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME, SINK_TABLE1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE2)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE2)))));

        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE1);
        updateSourceTable(SCEHMA_NAME, SOURCE_TABLE2);

        // stream stage
        await().atMost(600000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME, SINK_TABLE1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE2)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE2)))));
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testMultiTableWithRestore(TestContainer container) throws Exception {
        verifyMultiTableRestore(
                container,
                "/oraclecdc_to_oracle_with_multi_table_mode_one_table.conf",
                "/oraclecdc_to_oracle_with_multi_table_mode_two_table.conf");
    }

    /**
     * Same savepoint and restore as {@link #testMultiTableWithRestore}, with Debezium transaction
     * metadata enabled, so the saved offset holds the transaction id and per-table event counts.
     *
     * @param container engine test container used to run and restore the job
     */
    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK, EngineType.FLINK},
            disabledReason = "Currently SPARK and FLINK do not support restore")
    public void testMultiTableWithRestoreAndTransactionMetadata(TestContainer container)
            throws Exception {
        verifyMultiTableRestore(
                container,
                "/oraclecdc_to_oracle_with_transaction_metadata_one_table.conf",
                "/oraclecdc_to_oracle_with_transaction_metadata_two_table.conf");
    }

    private void verifyMultiTableRestore(
            TestContainer container, String oneTableConf, String twoTableConf) throws Exception {

        clearTable(SCEHMA_NAME, SOURCE_TABLE1);
        clearTable(SCEHMA_NAME, SOURCE_TABLE2);
        clearTable(SCEHMA_NAME, SINK_TABLE1);
        clearTable(SCEHMA_NAME, SINK_TABLE2);

        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE1);
        insertSourceTable(SCEHMA_NAME, SOURCE_TABLE2);

        Long jobId = JobIdGenerator.newJobId();
        CompletableFuture<Container.ExecResult> startedJob =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(oneTableConf, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        boolean cancelled = false;
        try {
            // stream stage
            await().atMost(600000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                failIfJobEnded(startedJob);
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE1))));
                            });

            // insert update delete
            updateSourceTable(SCEHMA_NAME, SOURCE_TABLE1);

            // stream stage
            await().atMost(600000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                failIfJobEnded(startedJob);
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE1))));
                            });

            Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());

            Container.ExecResult startResult = startedJob.get(180, TimeUnit.SECONDS);
            Assertions.assertEquals(0, startResult.getExitCode(), startResult.getStderr());

            // Restore job with add a new table
            CompletableFuture<Container.ExecResult> restoredJob =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return container.restoreJob(
                                            twoTableConf, String.valueOf(jobId));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });

            // stream stage
            await().atMost(600000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                failIfJobEnded(restoredJob);
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME, SINK_TABLE1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE2)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE2))));
                            });

            updateSourceTable(SCEHMA_NAME, SOURCE_TABLE2);

            // stream stage
            await().atMost(600000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                failIfJobEnded(restoredJob);
                                Assertions.assertAll(
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE1)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME, SINK_TABLE1))),
                                        () ->
                                                Assertions.assertIterableEquals(
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SOURCE_TABLE2)),
                                                        querySql(
                                                                getSourceQuerySQL(
                                                                        SCEHMA_NAME,
                                                                        SINK_TABLE2))));
                            });

            log.info("****************** container logs start ******************");
            String containerLogs = container.getServerLogs();
            log.info(containerLogs);
            Assertions.assertFalse(containerLogs.contains("ERROR"));
            log.info("****************** container logs end ******************");

            // Stop the restored job so it does not write into the tables of the next test.
            Container.ExecResult cancelJobResult = container.cancelJob(String.valueOf(jobId));
            Assertions.assertEquals(0, cancelJobResult.getExitCode(), cancelJobResult.getStderr());
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "CANCELED",
                                            container.getJobStatus(String.valueOf(jobId))));
            cancelled = true;
            Container.ExecResult restoreResult = restoredJob.get(180, TimeUnit.SECONDS);
            Assertions.assertEquals(0, restoreResult.getExitCode(), restoreResult.getStderr());
        } finally {
            if (!cancelled) {
                // Keep the original failure, and do not leave a running writer to the next test.
                try {
                    container.cancelJob(String.valueOf(jobId));
                } catch (Exception e) {
                    log.warn("Failed to cancel job {}", jobId, e);
                }
            }
        }

        clearTable(SCEHMA_NAME, SOURCE_TABLE1);
        clearTable(SCEHMA_NAME, SOURCE_TABLE2);
        clearTable(SCEHMA_NAME, SINK_TABLE1);
        clearTable(SCEHMA_NAME, SINK_TABLE2);
    }

    /**
     * Stops an await as soon as the streaming job has ended, with the error of the job instead of a
     * row mismatch after the full timeout.
     *
     * @param job result of the command that started or restored the job
     */
    private static void failIfJobEnded(CompletableFuture<Container.ExecResult> job) {
        if (job.isDone()) {
            Container.ExecResult result = job.join();
            throw new IllegalStateException(
                    "Job ended with exit code " + result.getExitCode() + ": " + result.getStderr());
        }
    }

    private static List<List<Object>> querySql(String sql) {
        return JdbcUtil.querySql(
                sql,
                () -> {
                    try {
                        return getJdbcConnection(ORACLE_CONTAINER);
                    } catch (SQLException e) {
                        throw new RuntimeException(e);
                    }
                });
    }

    private static void executeSql(String sql) {
        try (Connection connection = getJdbcConnection(ORACLE_CONTAINER);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    public static Connection getJdbcConnection(OracleContainer oracleContainer)
            throws SQLException {
        return DriverManager.getConnection(oracleContainer.getJdbcUrl(), SCHEMA_USER, SCHEMA_PWD);
    }

    public static Connection getJdbcConnection(
            OracleContainer oracleContainer, String username, String password) throws SQLException {
        return DriverManager.getConnection(oracleContainer.getJdbcUrl(), username, password);
    }

    private static void executeSql(String sql, String username, String password) {
        try (Connection connection = getJdbcConnection(ORACLE_CONTAINER, username, password);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private static String getSourceQuerySQL(String database, String tableName) {
        return String.format(SOURCE_SQL_TEMPLATE, database, tableName);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.SPARK},
            disabledReason = "Currently SPARK do not support cdc")
    public void testTimestampStartupMode(TestContainer container) throws Exception {
        clearTable(SCEHMA_NAME, SINK_TABLE1);
        clearTable(SCEHMA_NAME, SOURCE_TABLE1);

        insertRow(1, SCEHMA_NAME, SOURCE_TABLE1);

        // sleep for a while to make sure the timestamp is different
        TimeUnit.SECONDS.sleep(5);
        long startTimestamp = System.currentTimeMillis();
        TimeUnit.SECONDS.sleep(5);

        insertRow(2, SCEHMA_NAME, SOURCE_TABLE1);

        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.executeJob(
                                "/oraclecdc_to_oracle_timestamp.conf",
                                Arrays.asList("timestamp=" + startTimestamp));
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        await().atMost(300000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<List<Object>> sinkRows =
                                    querySql(
                                            "SELECT ID FROM "
                                                    + SCEHMA_NAME
                                                    + "."
                                                    + SINK_TABLE1
                                                    + " ORDER BY ID ASC");
                            Assertions.assertTrue(
                                    sinkRows.stream()
                                            .anyMatch(row -> row.get(0).toString().equals("2")));
                            Assertions.assertFalse(
                                    sinkRows.stream()
                                            .anyMatch(row -> row.get(0).toString().equals("1")));
                        });
    }

    private static void insertSourceTable(String database, String tableName) {
        insertRow(1, database, tableName);
    }

    private static void insertRow(int id, String database, String tableName) {
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " VALUES ("
                        + id
                        + ", 'vc2', 'vc2', 'nvc2', 'c', 'nc',1.1, 2.22, 3.33, 8.888, 4.4444, 5.555, 6.66, 1234.567891, 1234.567891, 77.323,1, 22, 333, 4444, 5555, 1, 99, 1001, 999999999, 999999999999999999,94, 9949, 999999994, 999999999999999949, 99999999999999999999999999999999999949,TO_DATE('2022-10-30', 'yyyy-mm-dd'),TO_TIMESTAMP('2022-10-30 12:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.125456789', 'yyyy-mm-dd HH24:MI:SS.FF9'),TO_TIMESTAMP_TZ('2022-10-30 01:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5'))");
    }

    private static void updateSourceTable(String database, String tableName) {
        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " VALUES (2, 'vc2', 'vc2', 'nvc2', 'c', 'nc',1.1, 2.22, 3.33, 8.888, 4.4444, 5.555, 6.66, 1234.567891, 1234.567891, 77.323,1, 22, 333, 4444, 5555, 1, 99, 2001, 999999999, 999999999999999999,94, 9949, 999999994, 999999999999999949, 99999999999999999999999999999999999949,TO_DATE('2022-10-30', 'yyyy-mm-dd'),TO_TIMESTAMP('2022-10-30 12:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),TO_TIMESTAMP('2022-10-30 12:34:56.125456789', 'yyyy-mm-dd HH24:MI:SS.FF9'),TO_TIMESTAMP_TZ('2022-10-30 01:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5'))");

        executeSql(
                "INSERT INTO "
                        + database
                        + "."
                        + tableName
                        + " VALUES (\n"
                        + "    3, 'vc2', 'vc2', 'nvc2', 'c', 'nc',\n"
                        + "    1.1, 2.22, 3.33, 8.888, 4.4444, 5.555, 6.66, 1234.567891, 1234.567891, 77.323,\n"
                        + "    1, 22, 333, 4444, 5555, 1, 99, 9999, 999999999, 999999999999999999,\n"
                        + "    94, 9949, 999999994, 999999999999999949, 99999999999999999999999999999999999949,\n"
                        + "    TO_DATE('2022-10-30', 'yyyy-mm-dd'),\n"
                        + "    TO_TIMESTAMP('2022-10-30 12:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5'),\n"
                        + "    TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),\n"
                        + "    TO_TIMESTAMP('2022-10-30 12:34:56.12545', 'yyyy-mm-dd HH24:MI:SS.FF5'),\n"
                        + "    TO_TIMESTAMP('2022-10-30 12:34:56.125456789', 'yyyy-mm-dd HH24:MI:SS.FF9'),\n"
                        + "    TO_TIMESTAMP_TZ('2022-10-30 01:34:56.00789', 'yyyy-mm-dd HH24:MI:SS.FF5')\n"
                        + ")");

        executeSql("DELETE FROM " + database + "." + tableName + " where id = 2");

        executeSql(
                "UPDATE " + database + "." + tableName + " SET VAL_VARCHAR = 'vc3' where id = 3");
    }

    private static void clearTable(String database, String tableName) {
        executeSql("truncate table " + database + "." + tableName, SCHEMA_USER, SCHEMA_PWD);
    }
}
