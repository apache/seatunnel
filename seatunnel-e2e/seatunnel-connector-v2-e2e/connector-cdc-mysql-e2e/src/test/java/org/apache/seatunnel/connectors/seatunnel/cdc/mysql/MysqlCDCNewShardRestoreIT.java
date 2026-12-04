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
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Covers a shard that matches the table pattern of a running job but is created after the job was
 * planned.
 */
@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason = "Currently SPARK and FLINK do not support restore")
public class MysqlCDCNewShardRestoreIT extends TestSuiteBase implements TestResource {

    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String DATABASE = "shard_db";
    private static final String SINK_DATABASE = "shard_sink_db";
    private static final String CONF_FILE = "/mysqlcdc_table_pattern_new_shard_restore.conf";
    private static final String SINGLE_SHARD_CONF_FILE =
            "/mysqlcdc_table_pattern_single_shard_restore.conf";
    private static final String NOT_CAPTURED_LOG =
            "match the table filter but are not catalog tables of the job";

    private static final MySqlContainer MYSQL_CONTAINER =
            new MySqlContainer(MySqlVersion.V8_0)
                    .withConfigurationOverride("docker/server-gtids/my.cnf")
                    .withSetupSQL("docker/setup.sql")
                    .withNetwork(NETWORK)
                    .withNetworkAliases(MYSQL_HOST)
                    .withDatabaseName("mysql_cdc")
                    .withUsername("mysqluser")
                    .withPassword("mysqlpw")
                    .withLogConsumer(
                            new Slf4jLogConsumer(
                                    DockerLoggerFactory.getLogger("mysql-docker-image")));

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                            .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");

    @BeforeAll
    @Override
    public void startUp() {
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        executeSql("CREATE DATABASE IF NOT EXISTS " + DATABASE);
        executeSql("CREATE DATABASE IF NOT EXISTS " + SINK_DATABASE);
    }

    @TestTemplate
    public void testShardCreatedWhileStreamingDoesNotStopTheJob(TestContainer container)
            throws Exception {
        for (String table : Arrays.asList("shard_item_1", "shard_item_2", "shard_item_3")) {
            executeSql("DROP TABLE IF EXISTS " + DATABASE + "." + table);
            executeSql("DROP TABLE IF EXISTS " + SINK_DATABASE + "." + table);
        }
        executeSql("DROP TABLE IF EXISTS " + SINK_DATABASE + ".hidden_item_2");
        createShard("shard_item_1");
        createShard("shard_item_2");
        insert("shard_item_1", 1, 2);
        insert("shard_item_2", 1, 2);

        long jobId = JobIdGenerator.newJobId();
        try {
            runShardCreatedWhileStreaming(container, jobId);
        } finally {
            stopJobQuietly(container, jobId);
        }
    }

    private void runShardCreatedWhileStreaming(TestContainer container, long jobId)
            throws Exception {
        int notCapturedLogs = countInServerLogs(container, NOT_CAPTURED_LOG);
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        awaitSinkIds("shard_item_1", 1L, 2L);
        awaitSinkIds("shard_item_2", 1L, 2L);
        awaitCompletedCheckpoints(container, jobId, 1);

        // The shard matches the table pattern but is not a catalog table of the running job.
        createShard("shard_item_3");
        insert("shard_item_3", 1, 2);
        insert("shard_item_1", 3);

        // The running job keeps capturing the shards it was planned with.
        awaitSinkIds("shard_item_1", 1L, 2L, 3L);
        // The restore below must start after the statement that created the new shard.
        awaitCompletedCheckpoints(
                container, jobId, container.getCompletedCheckpointCount(String.valueOf(jobId)) + 2);

        // A sink failure makes the engine restore the pipeline of the same job, which rediscovers
        // the tables that match the pattern while its catalog tables stay as planned.
        executeSql(
                "RENAME TABLE "
                        + SINK_DATABASE
                        + ".shard_item_2 TO "
                        + SINK_DATABASE
                        + ".hidden_item_2");
        insert("shard_item_2", 3);
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .until(() -> container.getServerLogs().contains("shard_item_2' doesn't exist"));
        executeSql(
                "RENAME TABLE "
                        + SINK_DATABASE
                        + ".hidden_item_2 TO "
                        + SINK_DATABASE
                        + ".shard_item_2");
        // The restored pipeline found the new shard and left it out.
        awaitServerLogCount(container, NOT_CAPTURED_LOG, notCapturedLogs + 1);
        insert("shard_item_3", 3);
        awaitSinkIds("shard_item_2", 1L, 2L, 3L);
        insert("shard_item_1", 4);
        awaitSinkIds("shard_item_1", 1L, 2L, 3L, 4L);
        Assertions.assertEquals("RUNNING", container.getJobStatus(String.valueOf(jobId)));

        // Submitting the job again plans it with the new shard, which is then read in full. The
        // sink does not create tables when a job is restored.
        executeSql(
                "CREATE TABLE "
                        + SINK_DATABASE
                        + ".shard_item_3 LIKE "
                        + SINK_DATABASE
                        + ".shard_item_1");
        Assertions.assertEquals(0, container.savepointJob(String.valueOf(jobId)).getExitCode());
        awaitJobStatus(container, jobId, "SAVEPOINT_DONE");
        Assertions.assertEquals(0, jobFuture.get(2, TimeUnit.MINUTES).getExitCode());
        CompletableFuture<Container.ExecResult> restoreFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.restoreJob(CONF_FILE, String.valueOf(jobId));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        awaitSinkIds("shard_item_3", 1L, 2L, 3L);
        insert("shard_item_3", 4);
        insert("shard_item_1", 5);
        awaitSinkIds("shard_item_3", 1L, 2L, 3L, 4L);
        awaitSinkIds("shard_item_1", 1L, 2L, 3L, 4L, 5L);
        awaitSinkIds("shard_item_2", 1L, 2L, 3L);

        container.stopJob(String.valueOf(jobId));
        awaitJobStatus(container, jobId, "CANCELED");
        Assertions.assertEquals(0, restoreFuture.get(2, TimeUnit.MINUTES).getExitCode());
    }

    /**
     * With one planned table the rows are converted without looking at their table, so a shard
     * created later must not reach the converter at all, neither while the job runs nor after its
     * pipeline was restored.
     */
    @TestTemplate
    public void testShardCreatedAfterASinglePlannedTableIsNotCaptured(TestContainer container)
            throws Exception {
        for (String exactlyOnce : Arrays.asList("false", "true")) {
            long jobId = JobIdGenerator.newJobId();
            try {
                runShardCreatedAfterASinglePlannedTable(container, jobId, exactlyOnce);
            } finally {
                stopJobQuietly(container, jobId);
            }
        }
    }

    private void runShardCreatedAfterASinglePlannedTable(
            TestContainer container, long jobId, String exactlyOnce) throws Exception {
        for (String table : Arrays.asList("single_item_1", "single_item_2")) {
            executeSql("DROP TABLE IF EXISTS " + DATABASE + "." + table);
        }
        executeSql("DROP TABLE IF EXISTS " + SINK_DATABASE + ".single_item_1");
        executeSql("DROP TABLE IF EXISTS " + SINK_DATABASE + ".hidden_single_item_1");
        createShard("single_item_1");
        insert("single_item_1", 1, 2);

        int notCapturedLogs = countInServerLogs(container, NOT_CAPTURED_LOG);
        CompletableFuture<Container.ExecResult> jobFuture =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(
                                        SINGLE_SHARD_CONF_FILE,
                                        String.valueOf(jobId),
                                        "exactly_once=" + exactlyOnce);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        awaitSinkIds("single_item_1", 1L, 2L);
        awaitCompletedCheckpoints(container, jobId, 1);

        // The rows of the new shard come before the next row of the planned shard, so they would
        // be in the sink by the time that row is.
        createShard("single_item_2");
        insert("single_item_2", 101, 102);
        insert("single_item_1", 3);
        awaitSinkIds("single_item_1", 1L, 2L, 3L);
        awaitCompletedCheckpoints(
                container, jobId, container.getCompletedCheckpointCount(String.valueOf(jobId)) + 2);

        // A sink failure makes the engine restore the pipeline of the same job.
        executeSql(
                "RENAME TABLE "
                        + SINK_DATABASE
                        + ".single_item_1 TO "
                        + SINK_DATABASE
                        + ".hidden_single_item_1");
        int sinkFailures = countInServerLogs(container, "single_item_1' doesn't exist");
        insert("single_item_1", 4);
        awaitServerLogCount(container, "single_item_1' doesn't exist", sinkFailures + 1);
        executeSql(
                "RENAME TABLE "
                        + SINK_DATABASE
                        + ".hidden_single_item_1 TO "
                        + SINK_DATABASE
                        + ".single_item_1");
        awaitServerLogCount(container, NOT_CAPTURED_LOG, notCapturedLogs + 1);

        insert("single_item_2", 103);
        insert("single_item_1", 5);
        awaitSinkIds("single_item_1", 1L, 2L, 3L, 4L, 5L);
        Assertions.assertEquals("RUNNING", container.getJobStatus(String.valueOf(jobId)));

        container.stopJob(String.valueOf(jobId));
        awaitJobStatus(container, jobId, "CANCELED");
        Assertions.assertEquals(0, jobFuture.get(2, TimeUnit.MINUTES).getExitCode());
        Assertions.assertEquals(Arrays.asList(1L, 2L, 3L, 4L, 5L), queryIds("single_item_1"));
    }

    /** Leaves no streaming job behind when an assertion fails halfway. */
    private void stopJobQuietly(TestContainer container, long jobId) {
        try {
            String status = container.getJobStatus(String.valueOf(jobId));
            // a job that is restoring its pipeline has to be stopped as well
            if (!Arrays.asList("CANCELED", "FINISHED", "FAILED", "SAVEPOINT_DONE")
                    .contains(status)) {
                container.stopJob(String.valueOf(jobId));
            }
        } catch (Exception e) {
            log.warn("Failed to stop job {}", jobId, e);
        }
    }

    private int countInServerLogs(TestContainer container, String text) {
        String logs = container.getServerLogs();
        int count = 0;
        for (int i = logs.indexOf(text); i >= 0; i = logs.indexOf(text, i + text.length())) {
            count++;
        }
        return count;
    }

    private void awaitServerLogCount(TestContainer container, String text, int expected) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .until(() -> countInServerLogs(container, text) >= expected);
    }

    private void createShard(String table) {
        executeSql(
                "CREATE TABLE "
                        + DATABASE
                        + "."
                        + table
                        + " (id BIGINT NOT NULL, name VARCHAR(64), PRIMARY KEY (id))");
    }

    private void insert(String table, int... ids) {
        for (int id : ids) {
            executeSql(
                    String.format(
                            "INSERT INTO %s.%s VALUES (%d, '%s-%d')",
                            DATABASE, table, id, table, id));
        }
    }

    private void awaitSinkIds(String sourceTable, Long... expectedIds) {
        Awaitility.await()
                .atMost(3, TimeUnit.MINUTES)
                .pollInterval(1, TimeUnit.SECONDS)
                // the sink table does not exist until the job has created it
                .ignoreExceptionsInstanceOf(SQLException.class)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        Arrays.asList(expectedIds), queryIds(sourceTable)));
    }

    private List<Long> queryIds(String table) throws SQLException {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT id FROM " + SINK_DATABASE + "." + table + " ORDER BY id")) {
            List<Long> ids = new ArrayList<>();
            while (resultSet.next()) {
                ids.add(resultSet.getLong(1));
            }
            return ids;
        }
    }

    private void awaitJobStatus(TestContainer container, long jobId, String expectedStatus) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        container.getJobStatus(String.valueOf(jobId))));
    }

    private void awaitCompletedCheckpoints(TestContainer container, long jobId, long expected) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(String.valueOf(jobId))
                                                >= expected));
    }

    private Connection getJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    private void executeSql(String sql) {
        try (Connection connection = getJdbcConnection();
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @AfterAll
    @Override
    public void tearDown() {
        MYSQL_CONTAINER.close();
    }
}
