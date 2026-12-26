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
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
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

    private GenericContainer<?> engineServer;

    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> {
                engineServer = container;
                DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                        .copyTo(container, "/tmp/seatunnel/plugins/MySQL-CDC/lib");
                DependencyJar.ofClassName("com.mysql.cj.jdbc.Driver")
                        .copyTo(container, "/tmp/seatunnel/plugins/Jdbc/lib");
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
     * Exercises the actual Kafka/CDC lookup topology: blocked bootstrap, engine crash before the
     * anchor, restart, steady-state enrichment, checkpoint restore and same-job savepoint restore.
     * The database lock makes the pre-anchor crash deterministic instead of racing a small
     * snapshot.
     */
    @TestTemplate
    public void testDynamicLookupBootstrapFailureAndCheckpointRestore(TestContainer container)
            throws Exception {
        String config = "/mysqlcdc_dynamic_lookup_checkpoint_restore.conf";
        executeSql(
                "CREATE TABLE IF NOT EXISTS mysql_cdc.lookup_dimension (id INT PRIMARY KEY, name VARCHAR(64))");
        executeSql(
                "CREATE TABLE IF NOT EXISTS mysql_cdc.lookup_result (order_id INT PRIMARY KEY, name VARCHAR(64))");
        executeSql("TRUNCATE TABLE mysql_cdc.lookup_dimension");
        executeSql("TRUNCATE TABLE mysql_cdc.lookup_result");
        executeSql("INSERT INTO mysql_cdc.lookup_dimension VALUES (1, 'Alice'), (2, 'Bob')");

        try (GenericContainer<?> zookeeper =
                        new GenericContainer<>("confluentinc/cp-zookeeper:7.0.9")
                                .withNetwork(NETWORK)
                                .withNetworkAliases("lookup-zookeeper")
                                .withEnv("ZOOKEEPER_CLIENT_PORT", "2181")
                                .withEnv("ZOOKEEPER_TICK_TIME", "2000")
                                .withExposedPorts(2181);
                GenericContainer<?> kafka =
                        new GenericContainer<>("confluentinc/cp-kafka:7.0.9")
                                .withNetwork(NETWORK)
                                .withNetworkAliases("lookup-kafka")
                                .withEnv("KAFKA_ZOOKEEPER_CONNECT", "lookup-zookeeper:2181")
                                .withEnv("KAFKA_BROKER_ID", "1")
                                .withEnv("KAFKA_LISTENERS", "PLAINTEXT://0.0.0.0:9092")
                                .withEnv(
                                        "KAFKA_ADVERTISED_LISTENERS",
                                        "PLAINTEXT://lookup-kafka:9092")
                                .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
                                .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
                                .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
                                .waitingFor(
                                        Wait.forLogMessage(".*\\[KafkaServer id=1\\] started.*", 1))
                                .withStartupTimeout(Duration.ofMinutes(2))) {
            zookeeper.start();
            kafka.start();
            Assertions.assertEquals(
                    0,
                    kafka.execInContainer(
                                    "kafka-topics",
                                    "--bootstrap-server",
                                    "localhost:9092",
                                    "--create",
                                    "--topic",
                                    "lookup-facts",
                                    "--partitions",
                                    "1",
                                    "--replication-factor",
                                    "1")
                            .getExitCode());
            produceLookupFact(kafka, 1, 1);
            produceLookupFact(kafka, 2, 2);

            String failedJob = String.valueOf(JobIdGenerator.newJobId());
            CompletableFuture<Container.ExecResult> failed;
            boolean crashInjected = false;
            try (Connection lock = getJdbcConnection();
                    Statement statement = lock.createStatement()) {
                statement.execute("LOCK TABLES mysql_cdc.lookup_dimension WRITE");
                failed = runLookupJob(container, config, failedJob, null);
                try {
                    awaitLookupJobRunning(container, failedJob, failed);
                    Awaitility.await()
                            .atMost(2, TimeUnit.MINUTES)
                            .untilAsserted(
                                    () -> {
                                        List<List<Object>> waiting =
                                                query(
                                                        "SELECT COUNT(*) FROM information_schema.PROCESSLIST "
                                                                + "WHERE ID <> CONNECTION_ID() AND INFO LIKE '%lookup_dimension%' "
                                                                + "AND STATE LIKE '%lock%'");
                                        Assertions.assertTrue(
                                                ((Number) waiting.get(0).get(0)).longValue() > 0,
                                                "CDC bootstrap must be blocked by the test lock before injecting the crash");
                                    });
                    // Split discovery can also be blocked by the table lock, so this failure
                    // occurs before the first anchor. Partial-checkpoint restore is covered by
                    // the lifecycle regression test without relying on connector timing.
                    Assertions.assertEquals(0, container.getCompletedCheckpointCount(failedJob));
                    Assertions.assertEquals(
                            Arrays.asList(Arrays.asList(0L)),
                            query("SELECT COUNT(*) FROM mysql_cdc.lookup_result"));
                    dockerClient
                            .killContainerCmd(engineServer.getContainerId())
                            .withSignal("KILL")
                            .exec();
                    crashInjected = true;
                } finally {
                    statement.execute("UNLOCK TABLES");
                }
            } finally {
                if (!crashInjected && "RUNNING".equals(container.getJobStatus(failedJob))) {
                    container.stopJob(failedJob);
                    awaitJobStatus(container, Long.parseLong(failedJob), "CANCELED");
                }
            }
            // Restart the same container without deleting checkpoint volumes or connector jars.
            // The wrapper re-resolves the host ports and waits for the new engine process: after
            // docker kill + start the ports cached at first start point at the dead process, so
            // polling REST through the old mapping could only end in a timeout.
            container.restartServer();
            failed.handle((result, error) -> null).get(2, TimeUnit.MINUTES);
            // A storage backend may automatically recover the previous job on server restart.
            // Stop that instance before explicitly restoring its checkpoint under a new job id.
            if ("RUNNING".equals(container.getJobStatus(failedJob))) {
                container.stopJob(failedJob);
                awaitJobStatus(container, Long.parseLong(failedJob), "CANCELED");
            }

            String sourceJob = String.valueOf(JobIdGenerator.newJobId());
            CompletableFuture<Container.ExecResult> source =
                    runLookupJob(container, config, sourceJob, null);
            try {
                awaitLookupJobRunning(container, sourceJob, source);
                awaitLookupRows(Arrays.asList(Arrays.asList(1, "Alice"), Arrays.asList(2, "Bob")));
                produceLookupFact(kafka, 3, 1);
                awaitLookupRows(
                        Arrays.asList(
                                Arrays.asList(1, "Alice"),
                                Arrays.asList(2, "Bob"),
                                Arrays.asList(3, "Alice")));
                long checkpoints = container.getCompletedCheckpointCount(sourceJob);
                awaitCompletedCheckpointCountAtLeast(
                        container, Long.parseLong(sourceJob), checkpoints + 2);
            } finally {
                container.stopJob(sourceJob);
                awaitJobStatus(container, Long.parseLong(sourceJob), "CANCELED");
                Assertions.assertEquals(0, source.get(2, TimeUnit.MINUTES).getExitCode());
            }

            // Replay from EARLIEST duplicates orders 1-3; a reset to LATEST skips order 4.
            produceLookupFact(kafka, 4, 2);
            String restoreJob = String.valueOf(JobIdGenerator.newJobId());
            CompletableFuture<Container.ExecResult> restored =
                    runLookupJob(container, config, restoreJob, sourceJob);
            try {
                awaitLookupJobRunning(container, restoreJob, restored);
                awaitLookupRows(
                        Arrays.asList(
                                Arrays.asList(1, "Alice"),
                                Arrays.asList(2, "Bob"),
                                Arrays.asList(3, "Alice"),
                                Arrays.asList(4, "Bob")));
                Assertions.assertEquals("RUNNING", container.getJobStatus(restoreJob));

                // A manual savepoint resumes the same job ID. A fact written while the job is
                // stopped must join against the restored dimension without replaying orders 1-4.
                Assertions.assertEquals(0, container.savepointJob(restoreJob).getExitCode());
                awaitJobStatus(container, Long.parseLong(restoreJob), "SAVEPOINT_DONE");
                Assertions.assertEquals(0, restored.get(2, TimeUnit.MINUTES).getExitCode());
                produceLookupFact(kafka, 5, 1);
                restored =
                        CompletableFuture.supplyAsync(
                                () -> {
                                    try {
                                        return container.restoreJob(config, restoreJob);
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                });
                awaitLookupJobRunning(container, restoreJob, restored);
                awaitLookupRows(
                        Arrays.asList(
                                Arrays.asList(1, "Alice"),
                                Arrays.asList(2, "Bob"),
                                Arrays.asList(3, "Alice"),
                                Arrays.asList(4, "Bob"),
                                Arrays.asList(5, "Alice")));
                Assertions.assertEquals("RUNNING", container.getJobStatus(restoreJob));
                awaitCompletedCheckpointCountAtLeast(
                        container,
                        Long.parseLong(restoreJob),
                        container.getCompletedCheckpointCount(restoreJob) + 2);
                container.stopJob(restoreJob);
                awaitJobStatus(container, Long.parseLong(restoreJob), "CANCELED");
                Assertions.assertEquals(0, restored.get(2, TimeUnit.MINUTES).getExitCode());
            } finally {
                if ("RUNNING".equals(container.getJobStatus(restoreJob))) {
                    container.stopJob(restoreJob);
                }
            }

            // Exercise a real binlog key change after restore. Debezium emits a DELETE and
            // CREATE instead of the update pair checked by the lookup operator.
            String keyChangeJob = String.valueOf(JobIdGenerator.newJobId());
            CompletableFuture<Container.ExecResult> keyChange =
                    runLookupJob(container, config, keyChangeJob, restoreJob);
            try {
                awaitLookupJobRunning(container, keyChangeJob, keyChange);
                executeSql("UPDATE mysql_cdc.lookup_dimension SET id = 11 WHERE id = 1");
                awaitJobStatus(container, Long.parseLong(keyChangeJob), "FAILED");
                Container.ExecResult result = keyChange.get(2, TimeUnit.MINUTES);
                Assertions.assertNotEquals(0, result.getExitCode());
                String logs = result.getStdout() + result.getStderr() + container.getServerLogs();
                Assertions.assertTrue(
                        logs.contains(
                                "Dynamic lookup dimension does not support primary key changes"));
            } finally {
                if ("RUNNING".equals(container.getJobStatus(keyChangeJob))) {
                    container.stopJob(keyChangeJob);
                }
            }
        }
    }

    private CompletableFuture<Container.ExecResult> runLookupJob(
            TestContainer container, String config, String job, String sourceJob) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return sourceJob == null
                                ? container.executeJob(config, job)
                                : container.restoreJobWithCheckpoint(config, sourceJob, job);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });
    }

    /** Surfaces asynchronous submission failures instead of masking them as REST poll timeouts. */
    private void awaitLookupJobRunning(
            TestContainer container,
            String job,
            CompletableFuture<Container.ExecResult> submission) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .until(
                        () -> {
                            if (submission.isDone()) {
                                Container.ExecResult result = submission.get();
                                throw new IllegalStateException(
                                        "Lookup job "
                                                + job
                                                + " exited before RUNNING, exit code: "
                                                + result.getExitCode()
                                                + ", stdout: "
                                                + result.getStdout()
                                                + ", stderr: "
                                                + result.getStderr());
                            }
                            return "RUNNING".equals(container.getJobStatus(job));
                        });
    }

    private void produceLookupFact(GenericContainer<?> kafka, int orderId, int customerId)
            throws Exception {
        String record = "{\"order_id\":" + orderId + ",\"customer_id\":" + customerId + "}";
        Container.ExecResult result =
                kafka.execInContainer(
                        "sh",
                        "-c",
                        "printf '%s\\n' '"
                                + record
                                + "' | kafka-console-producer --broker-list localhost:9092 --topic lookup-facts");
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr());
    }

    private void awaitLookupRows(List<List<Object>> expected) {
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        query(
                                                "SELECT order_id, name FROM mysql_cdc.lookup_result ORDER BY order_id")));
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
