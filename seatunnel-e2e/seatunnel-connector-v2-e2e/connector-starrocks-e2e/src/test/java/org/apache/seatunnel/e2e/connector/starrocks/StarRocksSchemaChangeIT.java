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

package org.apache.seatunnel.e2e.connector.starrocks;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.serialization.Serializer;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.AlterTableAddColumnEvent;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlContainer;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.MySqlVersion;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.testutils.UniqueDatabase;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSink;
import org.apache.seatunnel.connectors.seatunnel.starrocks.sink.StarRocksSinkWriter;
import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.ContainerExtendedFactory;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.junit.TestContainerExtension;
import org.apache.seatunnel.e2e.common.util.DependencyJar;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerLoggerFactory;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.awaitility.Awaitility.given;
import static org.mockito.Mockito.mock;

@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK, EngineType.FLINK},
        disabledReason =
                "Currently SPARK do not support cdc. In addition, currently only the zeta engine supports schema evolution for pr https://github.com/apache/seatunnel/pull/5125.")
public class StarRocksSchemaChangeIT extends TestSuiteBase implements TestResource {
    private static final String DATABASE = "shop";
    private static final String SOURCE_TABLE = "products";
    private static final String MYSQL_HOST = "mysql_cdc_e2e";
    private static final String MYSQL_USER_NAME = "mysqluser";
    private static final String MYSQL_USER_PASSWORD = "mysqlpw";

    private static final String DOCKER_IMAGE = "starrocks/allin1-ubuntu:3.3.4";
    private static final String DRIVER_CLASS = "com.mysql.cj.jdbc.Driver";
    private static final String HOST = "starrocks_cdc_e2e";
    private static final int SR_PROXY_PORT = 8080;
    private static final int QUERY_PORT = 9030;
    private static final int HTTP_PORT = 8030;
    private static final int BE_HTTP_PORT = 8040;
    private static final String USERNAME = "root";
    private static final String PASSWORD = "";
    private static final String SINK_TABLE = "products";
    private static final String CREATE_DATABASE = "CREATE DATABASE IF NOT EXISTS " + DATABASE;

    private Connection starRocksConnection;
    private Connection mysqlConnection;
    private GenericContainer<?> starRocksServer;
    private StarRocksTransactionFaultProxy transactionProxy;

    public static final DateTimeFormatter DATE_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final String QUERY = "select * from %s.%s order by id";
    private static final String QUERY_COLUMNS =
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = '%s' AND TABLE_NAME = '%s' ORDER by COLUMN_NAME;";
    private static final String PROJECTION_QUERY =
            "select id,name,description,weight,add_column1,add_column2,add_column3 from %s.%s order by id;";

    private static final MySqlContainer MYSQL_CONTAINER = createMySqlContainer(MySqlVersion.V8_0);

    private final UniqueDatabase shopDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, DATABASE, "mysqluser", "mysqlpw", DATABASE);

    @TestContainerExtension
    private final ContainerExtendedFactory extendedFactory =
            container ->
                    DependencyJar.of(com.mysql.cj.jdbc.Driver.class)
                            .copyTo(
                                    container,
                                    "/tmp/seatunnel/plugins/Jdbc/lib",
                                    "mysql-connector-java.jar");

    private static MySqlContainer createMySqlContainer(MySqlVersion version) {
        return new MySqlContainer(version)
                .withConfigurationOverride("docker/server-gtids/my.cnf")
                .withSetupSQL("docker/setup.sql")
                .withNetwork(NETWORK)
                .withNetworkAliases(MYSQL_HOST)
                .withDatabaseName(DATABASE)
                .withUsername(MYSQL_USER_NAME)
                .withPassword(MYSQL_USER_PASSWORD)
                .withLogConsumer(
                        new Slf4jLogConsumer(DockerLoggerFactory.getLogger("mysql-docker-image")));
    }

    private void initializeJdbcConnection() throws Exception {
        Class.forName(DRIVER_CLASS);
        starRocksConnection =
                DriverManager.getConnection(
                        String.format(
                                "jdbc:mysql://%s:%s",
                                starRocksServer.getHost(),
                                starRocksServer.getMappedPort(QUERY_PORT)),
                        USERNAME,
                        PASSWORD);
    }

    private void initializeStarRocksServer() {
        starRocksServer =
                new GenericContainer<>(DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(HOST)
                        .withExposedPorts(QUERY_PORT, HTTP_PORT, BE_HTTP_PORT)
                        .withLogConsumer(
                                new Slf4jLogConsumer(DockerLoggerFactory.getLogger(DOCKER_IMAGE)));
        Startables.deepStart(Stream.of(starRocksServer)).join();
        log.info("StarRocks container started");
        // wait for starrocks fully start
        given().ignoreExceptions()
                .await()
                .atMost(360, TimeUnit.SECONDS)
                .untilAsserted(this::initializeJdbcConnection);
    }

    private CatalogTable createDuplicateKeyTable(String table) throws SQLException {
        String qualifiedTable = DATABASE + "." + table;
        try (Statement statement = starRocksConnection.createStatement()) {
            statement.execute(
                    "CREATE TABLE "
                            + qualifiedTable
                            + " (id INT NOT NULL, quantity INT NOT NULL)"
                            + " DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1"
                            + " PROPERTIES (\"replication_num\" = \"1\")");
        }

        TablePath tablePath = TablePath.of(DATABASE, table);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "quantity",
                                        BasicType.INT_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("starrocks", tablePath),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private SinkConfig sinkConfig(String table, String format, boolean enable2pc) {
        SinkConfig config =
                SinkConfig.of(
                        ReadonlyConfig.fromMap(
                                Map.of(
                                        "nodeUrls",
                                        Collections.singletonList(
                                                starRocksServer.getHost()
                                                        + ":"
                                                        + starRocksServer.getMappedPort(
                                                                BE_HTTP_PORT)),
                                        "base-url",
                                        "jdbc:mysql://"
                                                + starRocksServer.getHost()
                                                + ":"
                                                + starRocksServer.getMappedPort(QUERY_PORT),
                                        "database",
                                        DATABASE,
                                        "table",
                                        table,
                                        "username",
                                        USERNAME,
                                        "password",
                                        PASSWORD,
                                        "batch_max_rows",
                                        enable2pc ? 1 : 10,
                                        "batch_max_bytes",
                                        1048576L,
                                        "starrocks.config.format",
                                        format,
                                        "sink.enable-2pc",
                                        enable2pc)));
        Assertions.assertEquals(format, config.getLoadFormat().name());
        return config;
    }

    @ParameterizedTest
    @ValueSource(strings = {"JSON", "CSV"})
    public void restoresPreparedCheckpointExactlyOnce(String format) throws Exception {
        String table = "checkpoint_recovery_" + format;
        String select = String.format(QUERY, DATABASE, table);
        CatalogTable catalogTable = createDuplicateKeyTable(table);
        SinkConfig config = sinkConfig(table, format, true);
        StarRocksSink sink = new StarRocksSink(config, catalogTable, Collections.emptyMap());
        Serializer<String> labels = sink.getCommitInfoSerializer().get();
        Serializer<String[]> checkpoints = sink.getAggregatedCommitInfoSerializer().get();
        byte[] prepared;
        String secondLabel;
        StarRocksSinkWriter writer = sink.createWriter(mock(SinkWriter.Context.class));
        try (AutoCloseable closeWriter = writer::close) {
            writer.write(new SeaTunnelRow(new Object[] {1, 10}));
            writer.write(new SeaTunnelRow(new Object[] {2, 20}));
            Assertions.assertTrue(query(select, starRocksConnection).isEmpty());
            prepared = labels.serialize(writer.prepareCommit(1L).get());
            Assertions.assertTrue(query(select, starRocksConnection).isEmpty());

            writer.write(new SeaTunnelRow(new Object[] {3, 30}));
            secondLabel = writer.prepareCommit(2L).get();
        }

        // The FE redirects writes to a Docker-internal BE address. Use the mapped BE for writes
        // and the mapped FE for committing prepared transactions.
        String fe = starRocksServer.getHost() + ":" + starRocksServer.getMappedPort(HTTP_PORT);
        config.setNodeUrls(Collections.singletonList(fe));
        SinkAggregatedCommitter<String, String[]> committer =
                sink.createAggregatedCommitter().get();
        byte[] checkpoint;
        try (AutoCloseable closeCommitter = committer::close) {
            committer.init();
            String label = labels.deserialize(prepared);
            checkpoint = checkpoints.serialize(committer.combine(Collections.singletonList(label)));
        }
        Assertions.assertTrue(query(select, starRocksConnection).isEmpty());

        SinkAggregatedCommitter<String, String[]> restored = sink.createAggregatedCommitter().get();
        try (AutoCloseable closeCommitter = restored::close) {
            restored.init();
            List<String[]> pending = Collections.singletonList(checkpoints.deserialize(checkpoint));
            Assertions.assertTrue(restored.restoreCommit(pending).isEmpty());
            List<List<Object>> expected = Arrays.asList(Arrays.asList(1, 10), Arrays.asList(2, 20));
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            expected, query(select, starRocksConnection)));
            Assertions.assertTrue(restored.commit(pending).isEmpty());

            String[] second = restored.combine(Collections.singletonList(secondLabel));
            List<String[]> aborted = Collections.singletonList(second);
            restored.abort(aborted);
            Assertions.assertThrows(IOException.class, () -> restored.commit(aborted));
            Assertions.assertEquals(expected, query(select, starRocksConnection));
        }
    }

    @Test
    public void enforcesCheckpointBeforeSchemaChangeIn2pcMode() throws Exception {
        String table = "schema_change_2pc_guard";
        String qualifiedTable = DATABASE + "." + table;
        CatalogTable catalogTable = createDuplicateKeyTable(table);
        TablePath tablePath = catalogTable.getTablePath();
        TableSchema schema = catalogTable.getTableSchema();
        SinkConfig config = sinkConfig(table, "JSON", true);
        config.setBatchMaxSize(10);
        AlterTableAddColumnEvent addNote =
                AlterTableAddColumnEvent.add(
                        TableIdentifier.of("starrocks", tablePath),
                        PhysicalColumn.of("note", BasicType.STRING_TYPE, 64L, true, null, null));

        String preparedBeforeDdl;
        String preparedAfterDdl;
        StarRocksSinkWriter writer =
                new StarRocksSinkWriter(mock(SinkWriter.Context.class), config, schema, tablePath);
        try (AutoCloseable closeWriter = writer::close) {
            // 1. Buffered rows below batch threshold must reject DDL.
            writer.write(new SeaTunnelRow(new Object[] {1, 10}));
            Assertions.assertThrows(
                    IllegalStateException.class, () -> writer.applySchemaChange(addNote));
            Assertions.assertTrue(
                    query("SELECT id FROM " + qualifiedTable, starRocksConnection).isEmpty());

            // 2. Rows flushed into an unprepared active transaction must also reject DDL.
            writer.write(new SeaTunnelRow(new Object[] {2, 20}));
            config.setBatchMaxSize(2);
            writer.write(new SeaTunnelRow(new Object[] {3, 30}));
            Assertions.assertThrows(
                    IllegalStateException.class, () -> writer.applySchemaChange(addNote));
            Assertions.assertTrue(
                    query("SELECT id FROM " + qualifiedTable, starRocksConnection).isEmpty());

            // 3. Complete checkpoint: prepare and commit before applying DDL.
            preparedBeforeDdl = writer.prepareCommit(1L).orElseThrow();
            String fe = starRocksServer.getHost() + ":" + starRocksServer.getMappedPort(HTTP_PORT);
            SinkConfig commitConfig = sinkConfig(table, "JSON", true);
            commitConfig.setNodeUrls(Collections.singletonList(fe));
            SinkAggregatedCommitter<String, String[]> committer =
                    new StarRocksSink(commitConfig, catalogTable, Collections.emptyMap())
                            .createAggregatedCommitter()
                            .orElseThrow();
            try (AutoCloseable closeCommitter = committer::close) {
                committer.init();
                Assertions.assertTrue(
                        committer
                                .commit(
                                        Collections.singletonList(
                                                committer.combine(
                                                        Collections.singletonList(
                                                                preparedBeforeDdl))))
                                .isEmpty());
            }

            // 4. After checkpoint completion, DDL succeeds and new-schema rows commit via 2PC.
            writer.applySchemaChange(addNote);
            writer.write(new SeaTunnelRow(new Object[] {4, 40, "after_ddl"}));
            preparedAfterDdl = writer.prepareCommit(2L).orElseThrow();

            try (AutoCloseable closeCommitter = committer::close) {
                committer.init();
                Assertions.assertTrue(
                        committer
                                .commit(
                                        Collections.singletonList(
                                                committer.combine(
                                                        Collections.singletonList(
                                                                preparedAfterDdl))))
                                .isEmpty());
            }
        }

        String select = "SELECT id, quantity, note FROM " + qualifiedTable + " ORDER BY id";
        List<List<Object>> expected =
                Arrays.asList(
                        Arrays.asList(1, 10, null),
                        Arrays.asList(2, 20, null),
                        Arrays.asList(3, 30, null),
                        Arrays.asList(4, 40, "after_ddl"));
        await().atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, query(select, starRocksConnection)));
    }

    @TestTemplate
    public void recovers2pcJobAcrossCommitBoundaryFaultExactlyOnce(TestContainer container)
            throws Exception {
        for (String format : Arrays.asList("JSON", "CSV")) {
            verifyLive2pcJobFaultRecovery(container, format);
        }
    }

    private void verifyLive2pcJobFaultRecovery(TestContainer container, String format)
            throws Exception {
        String suffix = format.toLowerCase(Locale.ROOT);
        String sourceTable = "eo_2pc_src_" + suffix;
        String sinkTable = "eo_2pc_sink_" + suffix;
        String selectSink =
                "SELECT id, quantity FROM " + DATABASE + "." + sinkTable + " ORDER BY id";

        try (Statement mysqlStmt = mysqlConnection.createStatement()) {
            mysqlStmt.execute("DROP TABLE IF EXISTS " + DATABASE + "." + sourceTable);
            mysqlStmt.execute(
                    "CREATE TABLE "
                            + DATABASE
                            + "."
                            + sourceTable
                            + " (id INT PRIMARY KEY, quantity INT NOT NULL)");
            // Batch A
            mysqlStmt.execute(
                    "INSERT INTO " + DATABASE + "." + sourceTable + " VALUES (1, 10), (2, 20)");
        }
        try (Statement srStmt = starRocksConnection.createStatement()) {
            srStmt.execute("DROP TABLE IF EXISTS " + DATABASE + "." + sinkTable);
        }
        createDuplicateKeyTable(sinkTable);

        transactionProxy.reset();

        String confFile = "/mysqlcdc_to_starrocks_2pc.conf";
        String[] variables =
                new String[] {
                    "source_table=" + sourceTable,
                    "sink_table=" + sinkTable,
                    "load_format=" + format,
                    "starrocks_proxy_port=" + transactionProxy.port()
                };

        String jobId1 = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> job1Future =
                CompletableFuture.supplyAsync(
                        () -> {
                            try {
                                return container.executeJob(confFile, jobId1, variables);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });

        Map<Integer, Integer> expectedAfterBatchA = new LinkedHashMap<>();
        expectedAfterBatchA.put(1, 10);
        expectedAfterBatchA.put(2, 20);

        String jobId2 = String.valueOf(JobIdGenerator.newJobId());
        CompletableFuture<Container.ExecResult> job2Future = null;
        try {
            // 1. Wait for Batch A to commit on a completed Zeta checkpoint.
            await().atMost(2, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertFalse(
                                        job1Future.isDone(),
                                        "Job 1 exited unexpectedly before Batch A checkpoint: "
                                                + container.getServerLogs());
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(jobId1) > 0,
                                        "Expected at least one completed checkpoint for Batch A");
                                assertExactReconciliation(
                                        expectedAfterBatchA,
                                        query(selectSink, starRocksConnection));
                            });
            long completedBeforeBatchB = container.getCompletedCheckpointCount(jobId1);

            // 2. Arm commit-boundary fault and insert Batch B.
            transactionProxy.armFailCommits();
            try (Statement mysqlStmt = mysqlConnection.createStatement()) {
                mysqlStmt.execute(
                        "INSERT INTO " + DATABASE + "." + sourceTable + " VALUES (3, 30), (4, 40)");
            }

            // Wait until Batch B is prepared and Zeta attempts to commit its checkpoint.
            String interceptedLabelB = transactionProxy.awaitInterceptedCommitLabel(90);
            Assertions.assertNotNull(
                    interceptedLabelB,
                    "Expected Zeta to attempt committing Batch B's prepared label");
            Assertions.assertTrue(
                    transactionProxy.preparedLabels().contains(interceptedLabelB),
                    "Intercepted commit label must have been prepared first: " + interceptedLabelB);

            // 3. Wait for job 1 to terminate cleanly on the commit-boundary failure.
            await().atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "FAILED", container.getJobStatus(jobId1)));
            job1Future.get(60, TimeUnit.SECONDS);

            // Still only Batch A visible after job 1 failed at the commit boundary.
            assertExactReconciliation(expectedAfterBatchA, query(selectSink, starRocksConnection));

            // 4. Clear fault and restore job 2 from job 1's checkpoint.
            String logsBeforeRestore = container.getServerLogs();
            transactionProxy.clearFault();
            List<String> restoreVars = Arrays.asList(variables);
            job2Future =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return container.restoreJobWithCheckpoint(
                                            confFile, jobId1, jobId2, restoreVars);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });

            Map<Integer, Integer> expectedAfterBatchB = new LinkedHashMap<>(expectedAfterBatchA);
            expectedAfterBatchB.put(3, 30);
            expectedAfterBatchB.put(4, 40);

            // Verify Zeta restored the expected checkpoint and committed Batch B's prepared label.
            await().atMost(2, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        transactionProxy
                                                .committedLabels()
                                                .contains(interceptedLabelB),
                                        "Restored job must commit the checkpointed label "
                                                + interceptedLabelB);
                                assertExactReconciliation(
                                        expectedAfterBatchB,
                                        query(selectSink, starRocksConnection));
                            });
            String restoreLogDelta =
                    container.getServerLogs().substring(logsBeforeRestore.length());
            Matcher restoreMatcher =
                    Pattern.compile("restore with CHECKPOINT on checkpointId\\((\\d+)\\)")
                            .matcher(restoreLogDelta);
            Assertions.assertTrue(
                    restoreMatcher.find(),
                    "Expected Zeta server log to record checkpoint restore selection");
            long restoredCheckpointId = Long.parseLong(restoreMatcher.group(1));
            Assertions.assertTrue(
                    restoredCheckpointId > completedBeforeBatchB,
                    "Expected restored checkpointId > "
                            + completedBeforeBatchB
                            + ", actual="
                            + restoredCheckpointId);

            // 5. Commit Batch C after recovery to prove continued exactly-once progress.
            long checkpointsAfterRestore = container.getCompletedCheckpointCount(jobId2);
            try (Statement mysqlStmt = mysqlConnection.createStatement()) {
                mysqlStmt.execute(
                        "INSERT INTO " + DATABASE + "." + sourceTable + " VALUES (5, 50), (6, 60)");
            }
            Map<Integer, Integer> expectedAllBatches = new LinkedHashMap<>(expectedAfterBatchB);
            expectedAllBatches.put(5, 50);
            expectedAllBatches.put(6, 60);

            await().atMost(2, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(jobId2)
                                                > checkpointsAfterRestore,
                                        "Expected restored job to complete a checkpoint for Batch C");
                                assertExactReconciliation(
                                        expectedAllBatches, query(selectSink, starRocksConnection));
                            });

            container.stopJob(jobId2);
            await().atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "CANCELED", container.getJobStatus(jobId2)));
            job2Future.get(60, TimeUnit.SECONDS);

            // Final exact reconciliation on the duplicate-key table.
            assertExactReconciliation(expectedAllBatches, query(selectSink, starRocksConnection));
        } finally {
            transactionProxy.clearFault();
            stopJobQuietly(container, jobId1, job1Future);
            if (job2Future != null) {
                stopJobQuietly(container, jobId2, job2Future);
            }
        }
    }

    private void stopJobQuietly(
            TestContainer container, String jobId, CompletableFuture<Container.ExecResult> future) {
        if (future != null && !future.isDone()) {
            try {
                container.stopJob(jobId);
                future.get(30, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                future.cancel(true);
            }
        }
    }

    private static void assertExactReconciliation(
            Map<Integer, Integer> expected, List<List<Object>> actualRows) {
        Map<Integer, List<Integer>> observedById = new LinkedHashMap<>();
        for (List<Object> row : actualRows) {
            int id = ((Number) row.get(0)).intValue();
            int quantity = ((Number) row.get(1)).intValue();
            observedById.computeIfAbsent(id, k -> new ArrayList<>()).add(quantity);
        }

        List<Integer> missing = new ArrayList<>();
        List<String> duplicates = new ArrayList<>();
        List<String> unexpected = new ArrayList<>();
        List<String> mismatched = new ArrayList<>();

        for (Map.Entry<Integer, Integer> entry : expected.entrySet()) {
            List<Integer> values = observedById.get(entry.getKey());
            if (values == null || values.isEmpty()) {
                missing.add(entry.getKey());
            } else {
                if (values.size() > 1) {
                    duplicates.add(entry.getKey() + "x" + values.size());
                }
                for (Integer value : values) {
                    if (!entry.getValue().equals(value)) {
                        mismatched.add(
                                entry.getKey() + ":expected=" + entry.getValue() + ",got=" + value);
                    }
                }
            }
        }
        Set<Integer> expectedIds = expected.keySet();
        for (Map.Entry<Integer, List<Integer>> entry : observedById.entrySet()) {
            if (!expectedIds.contains(entry.getKey())) {
                unexpected.add(entry.getKey() + "=" + entry.getValue());
            }
        }

        Assertions.assertTrue(
                missing.isEmpty()
                        && duplicates.isEmpty()
                        && unexpected.isEmpty()
                        && mismatched.isEmpty(),
                String.format(
                        "Reconciliation failed: missing=%s, duplicate=%s, unexpected=%s, mismatched=%s, actual=%s",
                        missing, duplicates, unexpected, mismatched, actualRows));
    }

    @Test
    public void flushesRowsBufferedBelowBatchThresholdBeforeSchemaChange() throws Exception {
        String table = "schema_change_buffered_rows";
        String qualifiedTable = DATABASE + "." + table;
        CatalogTable catalogTable = createDuplicateKeyTable(table);
        TablePath tablePath = catalogTable.getTablePath();
        TableSchema schema = catalogTable.getTableSchema();
        SinkConfig config = sinkConfig(table, "JSON", false);
        String select = "SELECT id, quantity, note FROM " + qualifiedTable + " ORDER BY id";
        List<List<Object>> beforeChange =
                Arrays.asList(Arrays.asList(1, 10, null), Arrays.asList(2, 20, null));

        // No engine callback runs between these writes and the DDL. The real writer must flush
        // them.
        StarRocksSinkWriter writer =
                new StarRocksSinkWriter(mock(SinkWriter.Context.class), config, schema, tablePath);
        try (AutoCloseable closeWriter = writer::close) {
            writer.write(new SeaTunnelRow(new Object[] {1, 10}));
            writer.write(new SeaTunnelRow(new Object[] {2, 20}));
            Assertions.assertTrue(
                    query("SELECT id FROM " + qualifiedTable, starRocksConnection).isEmpty(),
                    "The old rows must still be buffered when the schema changes");

            writer.applySchemaChange(
                    AlterTableAddColumnEvent.add(
                            TableIdentifier.of("starrocks", tablePath),
                            PhysicalColumn.of(
                                    "note", BasicType.STRING_TYPE, 64L, true, null, null)));
            await().ignoreExceptions()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            beforeChange, query(select, starRocksConnection)));

            writer.write(new SeaTunnelRow(new Object[] {3, 30, "new schema"}));
            writer.prepareCommit();
        }

        List<List<Object>> expected = new ArrayList<>(beforeChange);
        expected.add(Arrays.asList(3, 30, "new schema"));
        await().ignoreExceptions()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, query(select, starRocksConnection)));
    }

    @TestTemplate
    public void testStarRocksSinkWithSchemaEvolutionCase(TestContainer container)
            throws InterruptedException, IOException, SQLException {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        String jobConfigFile = "/mysqlcdc_to_starrocks_with_schema_change.conf";
        CompletableFuture.runAsync(
                () -> {
                    try {
                        container.executeJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                });
        TimeUnit.SECONDS.sleep(20);

        // verify multi table sink
        verifyDataConsistency("orders");
        verifyDataConsistency("customers");

        // waiting for case1 completed
        assertSchemaEvolutionForAddColumns(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

        assertSchemaEvolutionForDropColumns(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

        insertNewDataIntoMySQL();
        insertNewDataIntoMySQL();
        // verify incremental
        verifyDataConsistency("orders");

        // savepoint 1
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());
        insertNewDataIntoMySQL();
        // case2 drop columns with cdc data at same time
        shopDatabase.setTemplateName("drop_columns").createAndInitialize();

        // restore 1
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // waiting for case2 completed
        assertTableStructureAndData(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);

        // savepoint 2
        Assertions.assertEquals(0, container.savepointJob(jobId).getExitCode());

        // case3 change column name with cdc data at same time
        shopDatabase.setTemplateName("change_columns").createAndInitialize();

        // case4 modify column data type with cdc data at same time
        shopDatabase.setTemplateName("modify_columns").createAndInitialize();

        // restore 2
        CompletableFuture.supplyAsync(
                () -> {
                    try {
                        container.restoreJob(jobConfigFile, jobId);
                    } catch (Exception e) {
                        log.error("Commit task exception :" + e.getMessage());
                        throw new RuntimeException(e);
                    }
                    return null;
                });

        // waiting for case3/case4 completed
        assertTableStructureAndData(
                DATABASE, SOURCE_TABLE, SINK_TABLE, mysqlConnection, starRocksConnection);
        insertNewDataIntoMySQL();
        // verify restore
        verifyDataConsistency("orders");
    }

    private void insertNewDataIntoMySQL() throws SQLException {
        mysqlConnection
                .createStatement()
                .execute(
                        "INSERT INTO orders (id, customer_id, order_date, total_amount, status) "
                                + "VALUES (null, 1, '2025-01-04 13:00:00', 498.99, 'pending')");
    }

    private void verifyDataConsistency(String tableName) {
        await().atMost(10000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, DATABASE, tableName),
                                                mysqlConnection),
                                        query(
                                                String.format(QUERY, DATABASE, tableName),
                                                starRocksConnection)));
    }

    private void assertSchemaEvolutionForAddColumns(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY, database, sinkTable),
                                                sinkConnection)));

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("add_columns").createAndInitialize();
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            String.format(
                                                    QUERY.replaceAll(
                                                            "order by id",
                                                            "where id >= 128 order by id"),
                                                    database,
                                                    sourceTable),
                                            sourceConnection),
                                    query(
                                            String.format(
                                                    QUERY.replaceAll(
                                                            "order by id",
                                                            "where id >= 128 order by id"),
                                                    database,
                                                    sinkTable),
                                            sinkConnection));
                        });

        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertIterableEquals(
                                    query(
                                            String.format(PROJECTION_QUERY, database, sourceTable),
                                            sourceConnection),
                                    query(
                                            String.format(PROJECTION_QUERY, database, sinkTable),
                                            sinkConnection));
                        });
    }

    private void assertSchemaEvolutionForDropColumns(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {

        // case1 add columns with cdc data at same time
        shopDatabase.setTemplateName("drop_columns_validate_schema").createAndInitialize();
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
    }

    private void assertTableStructureAndData(
            String database,
            String sourceTable,
            String sinkTable,
            Connection sourceConnection,
            Connection sinkConnection) {
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY_COLUMNS, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY_COLUMNS, database, sinkTable),
                                                sinkConnection)));
        await().atMost(60000, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertIterableEquals(
                                        query(
                                                String.format(QUERY, database, sourceTable),
                                                sourceConnection),
                                        query(
                                                String.format(QUERY, database, sinkTable),
                                                sinkConnection)));
    }

    private Connection getMysqlJdbcConnection() throws SQLException {
        return DriverManager.getConnection(
                MYSQL_CONTAINER.getJdbcUrl(),
                MYSQL_CONTAINER.getUsername(),
                MYSQL_CONTAINER.getPassword());
    }

    @BeforeAll
    @Override
    public void startUp() throws SQLException {
        initializeStarRocksServer();
        try {
            transactionProxy =
                    new StarRocksTransactionFaultProxy(
                            starRocksServer.getHost(),
                            starRocksServer.getMappedPort(HTTP_PORT),
                            starRocksServer.getMappedPort(BE_HTTP_PORT));
            Testcontainers.exposeHostPorts(transactionProxy.port());
        } catch (IOException e) {
            throw new RuntimeException("Failed to start StarRocks transaction fault proxy", e);
        }
        log.info("The second stage: Starting Mysql containers...");
        Startables.deepStart(Stream.of(MYSQL_CONTAINER)).join();
        log.info("Mysql Containers are started");
        shopDatabase.createAndInitialize();
        log.info("Mysql ddl execution is complete");
        initializeJdbcTable();
        mysqlConnection = getMysqlJdbcConnection();
    }

    @AfterAll
    @Override
    public void tearDown() throws SQLException {
        if (transactionProxy != null) {
            transactionProxy.close();
        }
        if (MYSQL_CONTAINER != null) {
            MYSQL_CONTAINER.close();
        }
        if (starRocksServer != null) {
            starRocksServer.close();
        }
        if (starRocksConnection != null) {
            starRocksConnection.close();
        }
        if (mysqlConnection != null) {
            mysqlConnection.close();
        }
    }

    /**
     * Lightweight HTTP reverse proxy in front of the StarRocks container that forwards transaction
     * traffic and lets E2E tests pause/drop a specific commit request at the checkpoint boundary.
     */
    private static final class StarRocksTransactionFaultProxy implements AutoCloseable {
        private final String targetHost;
        private final int fePort;
        private final int bePort;
        private final HttpServer server;
        private final ExecutorService executor;
        private final List<String> preparedLabels = new CopyOnWriteArrayList<>();
        private final List<String> committedLabels = new CopyOnWriteArrayList<>();
        private final AtomicBoolean failCommits = new AtomicBoolean(false);
        private final AtomicReference<String> interceptedCommitLabel = new AtomicReference<>();
        private volatile CountDownLatch commitInterceptedLatch = new CountDownLatch(1);

        StarRocksTransactionFaultProxy(String targetHost, int fePort, int bePort)
                throws IOException {
            this.targetHost = targetHost;
            this.fePort = fePort;
            this.bePort = bePort;
            this.server = HttpServer.create(new InetSocketAddress(0), 0);
            this.executor = Executors.newCachedThreadPool();
            this.server.setExecutor(executor);
            this.server.createContext("/", this::handle);
            this.server.start();
        }

        int port() {
            return server.getAddress().getPort();
        }

        void reset() {
            preparedLabels.clear();
            committedLabels.clear();
            clearFault();
        }

        void armFailCommits() {
            interceptedCommitLabel.set(null);
            commitInterceptedLatch = new CountDownLatch(1);
            failCommits.set(true);
        }

        String awaitInterceptedCommitLabel(long timeoutSeconds) throws InterruptedException {
            if (!commitInterceptedLatch.await(timeoutSeconds, TimeUnit.SECONDS)) {
                return null;
            }
            return interceptedCommitLabel.get();
        }

        void clearFault() {
            failCommits.set(false);
        }

        List<String> preparedLabels() {
            return preparedLabels;
        }

        List<String> committedLabels() {
            return committedLabels;
        }

        private void handle(HttpExchange exchange) throws IOException {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String rawQuery = exchange.getRequestURI().getRawQuery();
            String pathWithQuery = rawQuery == null ? path : path + "?" + rawQuery;

            if ("GET".equalsIgnoreCase(method) && "/".equals(path)) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }

            byte[] requestBody = readAllBytes(exchange.getRequestBody());
            String label = exchange.getRequestHeaders().getFirst("label");

            if ("POST".equalsIgnoreCase(method)
                    && "/api/transaction/commit".equals(path)
                    && failCommits.get()) {
                if (label != null) {
                    interceptedCommitLabel.compareAndSet(null, label);
                }
                commitInterceptedLatch.countDown();
                byte[] failBody =
                        "{\"Status\":\"Fail\",\"Message\":\"Injected commit boundary fault\"}"
                                .getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(503, failBody.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(failBody);
                }
                return;
            }

            int upstreamPort = "/api/transaction/load".equals(path) ? bePort : fePort;
            String targetUrl = "http://" + targetHost + ":" + upstreamPort + pathWithQuery;
            ProxyResponse response = forward(method, targetUrl, exchange, requestBody);

            // Follow StarRocks FE 307 redirects targeting container-internal BE/FE addresses.
            if ((response.statusCode == 307 || response.statusCode == 302)
                    && response.location != null) {
                URI redirectUri = URI.create(response.location);
                int redirectPort = redirectUri.getPort() == BE_HTTP_PORT ? bePort : fePort;
                String redirectPath = redirectUri.getRawPath();
                if (redirectUri.getRawQuery() != null) {
                    redirectPath += "?" + redirectUri.getRawQuery();
                }
                String rewrittenUrl = "http://" + targetHost + ":" + redirectPort + redirectPath;
                response = forward(method, rewrittenUrl, exchange, requestBody);
            }

            String responseText = new String(response.body, StandardCharsets.UTF_8);
            if (response.statusCode == 200
                    && label != null
                    && responseText.contains("\"Status\"")
                    && responseText.contains("\"OK\"")) {
                if ("/api/transaction/prepare".equals(path)) {
                    preparedLabels.add(label);
                } else if ("/api/transaction/commit".equals(path)) {
                    committedLabels.add(label);
                }
            }

            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(response.statusCode, response.body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(response.body);
            }
        }

        private ProxyResponse forward(String method, String url, HttpExchange incoming, byte[] body)
                throws IOException {
            HttpRequestBase request;
            if ("PUT".equalsIgnoreCase(method)) {
                HttpPut put = new HttpPut(url);
                put.setEntity(new ByteArrayEntity(body));
                request = put;
            } else if ("POST".equalsIgnoreCase(method)) {
                HttpPost post = new HttpPost(url);
                if (body.length > 0) {
                    post.setEntity(new ByteArrayEntity(body));
                }
                request = post;
            } else {
                request = new HttpGet(url);
            }
            for (Map.Entry<String, List<String>> entry : incoming.getRequestHeaders().entrySet()) {
                String name = entry.getKey();
                if (name == null
                        || "Host".equalsIgnoreCase(name)
                        || "Content-Length".equalsIgnoreCase(name)
                        || "Connection".equalsIgnoreCase(name)
                        || "Transfer-Encoding".equalsIgnoreCase(name)
                        || "Expect".equalsIgnoreCase(name)) {
                    continue;
                }
                for (String value : entry.getValue()) {
                    request.addHeader(name, value);
                }
            }
            RequestConfig requestConfig =
                    RequestConfig.custom()
                            .setRedirectsEnabled(false)
                            .setConnectTimeout(10_000)
                            .setSocketTimeout(60_000)
                            .build();
            request.setConfig(requestConfig);
            try (CloseableHttpClient client =
                            HttpClients.custom()
                                    .disableRedirectHandling()
                                    .disableAutomaticRetries()
                                    .build();
                    CloseableHttpResponse resp = client.execute(request)) {
                int code = resp.getStatusLine().getStatusCode();
                Header locationHeader = resp.getFirstHeader("Location");
                HttpEntity entity = resp.getEntity();
                byte[] respBytes = entity == null ? new byte[0] : EntityUtils.toByteArray(entity);
                return new ProxyResponse(
                        code, locationHeader == null ? null : locationHeader.getValue(), respBytes);
            }
        }

        private static byte[] readAllBytes(InputStream input) throws IOException {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            while ((n = input.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
            return out.toByteArray();
        }

        @Override
        public void close() {
            clearFault();
            server.stop(0);
            executor.shutdownNow();
        }

        private static final class ProxyResponse {
            final int statusCode;
            final String location;
            final byte[] body;

            ProxyResponse(int statusCode, String location, byte[] body) {
                this.statusCode = statusCode;
                this.location = location;
                this.body = body;
            }
        }
    }

    private void initializeJdbcTable() {
        try (Statement statement = starRocksConnection.createStatement()) {
            // create databases
            statement.execute(CREATE_DATABASE);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing table failed!", e);
        }
    }

    private List<List<Object>> query(String sql, Connection connection) {
        try (Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery(sql)) {
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    Object obj = resultSet.getObject(i);
                    if (obj instanceof Timestamp) {
                        objects.add(
                                ((Timestamp) obj).toLocalDateTime().format(DATE_TIME_FORMATTER));
                    } else if (obj instanceof LocalDateTime) {
                        objects.add(((LocalDateTime) obj).format(DATE_TIME_FORMATTER));
                    } else if (obj instanceof OffsetDateTime) {
                        // TIMESTAMP_TZ (LTZ) → normalize to wall-clock string for comparison
                        objects.add(
                                ((OffsetDateTime) obj)
                                        .toLocalDateTime()
                                        .format(DATE_TIME_FORMATTER));
                    } else {
                        objects.add(obj);
                    }
                }
                log.debug(String.format("Print query, sql: %s, data: %s", sql, objects));
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }
}
