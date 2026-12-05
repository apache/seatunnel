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

package org.apache.seatunnel.connectors.seatunnel.cdc.gaussdb;

import org.apache.seatunnel.common.utils.JsonUtils;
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
import org.junit.jupiter.api.Timeout;
import org.postgresql.Driver;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Proxy;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.awaitility.Awaitility.given;

/**
 * Protocol-compatibility E2E for the GaussDB mppdb reader against openGauss.
 *
 * <p>The test classpath carries the openGauss JDBC driver, which keeps the {@code org.postgresql}
 * package and API of PostgreSQL JDBC but implements the openGauss replication protocol. The stock
 * PostgreSQL driver cannot stream from openGauss because the server rejects its standby status
 * message layout, so that driver is what production GaussDB deployments must replace as well.
 */
@Slf4j
@DisabledOnContainer(
        value = {},
        type = {EngineType.SPARK},
        disabledReason = "Currently SPARK do not support cdc")
public class GaussDBMppdbProtocolCompatibilityIT extends TestSuiteBase implements TestResource {

    // PostgreSQL-compatible database port exposed by the openGauss image.
    private static final int OPENGAUSS_PORT = 5432;

    // Pattern used to remove trailing SQL comments from the DDL fixture.
    private static final Pattern COMMENT_PATTERN = Pattern.compile("^(.*)--.*$");

    /**
     * Replication-capable account created by {@link #INIT_SCRIPT}. The image-provided {@code
     * gaussdb} account stores a sha256-only password, which PostgreSQL-protocol drivers cannot
     * generally authenticate with, so all test, source and sink connections use this md5-compatible
     * user and the E2E does not depend on driver-specific sha256 support.
     */
    private static final String USERNAME = "seatunnel_cdc";

    // Test-only password required by the openGauss image policy; must match the init script.
    private static final String PASSWORD = "openGauss@123";

    /**
     * Init script sourced by the openGauss entrypoint before the final server start. It enables
     * md5-compatible password hashing, opens md5 replication access and creates {@link #USERNAME}.
     */
    private static final String INIT_SCRIPT = "init/opengauss-init-cdc-user.sh";

    // Database containing the source and sink tables.
    private static final String GAUSSDB_DATABASE = "gaussdb_cdc";

    // Bootstrap database created by the openGauss image.
    private static final String DEFAULT_DATABASE = "postgres";

    // Schema containing the E2E tables.
    private static final String GAUSSDB_SCHEMA = "inventory";

    // Table captured by GaussDB CDC.
    private static final String SOURCE_TABLE = "gaussdb_cdc_table";

    // JDBC sink table used to verify emitted changes.
    private static final String SINK_TABLE = "sink_gaussdb_cdc_table";

    // Network alias visible from the SeaTunnel test container.
    private static final String OPENGAUSS_HOST = "opengauss_mppdb_compatibility_e2e";

    // Connector plugin directory receiving the PostgreSQL-compatible JDBC driver.
    private static final String GAUSSDB_CDC_PLUGIN_LIB = "/tmp/seatunnel/plugins/GaussDB-CDC/lib";

    // JDBC sink plugin directory receiving the test driver.
    private static final String JDBC_PLUGIN_LIB = "/tmp/seatunnel/plugins/Jdbc/lib";

    // Stable ordering query used for source and sink comparisons.
    private static final String SOURCE_SQL_TEMPLATE = "select * from %s.%s order by id";

    // Prefix for per-test logical replication slots.
    private static final String GENERATED_SLOT_PREFIX = "seatunnel_gaussdb_";

    // openGauss image supplying the mppdb_decoding plugin in CI.
    protected static final DockerImageName OPENGAUSS_IMAGE =
            DockerImageName.parse("opengauss/opengauss:5.0.0")
                    .asCompatibleSubstituteFor("postgres");

    // Shared database container used by all engine variants in this test class.
    public static final GenericContainer<?> OPENGAUSS_CONTAINER =
            new GenericContainer<>(OPENGAUSS_IMAGE)
                    .withNetwork(NETWORK)
                    .withNetworkAliases(OPENGAUSS_HOST)
                    .withExposedPorts(OPENGAUSS_PORT)
                    .withEnv("GS_PASSWORD", PASSWORD)
                    .withCopyFileToContainer(
                            MountableFile.forClasspathResource(INIT_SCRIPT, 0644),
                            "/docker-entrypoint-initdb.d/opengauss-init-cdc-user.sh")
                    .withLogConsumer(new Slf4jLogConsumer(log));

    /**
     * Copies the openGauss JDBC driver (resolved through its {@code org.postgresql.Driver} class)
     * into both source and sink plugin directories.
     */
    @TestContainerExtension
    protected final ContainerExtendedFactory extendedFactory =
            container -> {
                DependencyJar.of(Driver.class).copyTo(container, GAUSSDB_CDC_PLUGIN_LIB);
                DependencyJar.of(Driver.class).copyTo(container, JDBC_PLUGIN_LIB);
            };

    /**
     * Starts the database and creates fixtures. Authentication for the PostgreSQL JDBC driver is
     * prepared by {@link #INIT_SCRIPT} during image initialization, so readiness is verified with
     * the same driver and user the SeaTunnel job will use.
     */
    @BeforeAll
    @Override
    public void startUp() throws Exception {
        log.info("Starting openGauss mppdb_decoding compatibility container...");
        Startables.deepStart(Stream.of(OPENGAUSS_CONTAINER)).join();
        given().ignoreExceptions()
                .await()
                .pollInterval(2, TimeUnit.SECONDS)
                .atMost(2, TimeUnit.MINUTES)
                .untilAsserted(this::assertDatabaseReady);
        initializeGaussDB();
    }

    // Verifies snapshot rows and subsequent INSERT, UPDATE, and DELETE events end to end.
    @TestTemplate
    public void testMppdbProtocolCompatibilityE2e(TestContainer container) {
        String slotVariable = toSlotVariable(createSlotName());
        try {
            CompletableFuture<Container.ExecResult> jobFuture =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return container.executeJob(
                                            "/gaussdbcdc_to_opengauss_mppdb.conf",
                                            Collections.singletonList(slotVariable));
                                } catch (Exception e) {
                                    throw new IllegalStateException(
                                            "GaussDB CDC job execution failed", e);
                                }
                            });

            await().atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(jobFuture);
                                Assertions.assertIterableEquals(
                                        query(getQuerySQL(GAUSSDB_SCHEMA, SOURCE_TABLE)),
                                        query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE)));
                            });

            upsertDeleteSourceTable(GAUSSDB_SCHEMA, SOURCE_TABLE);

            await().atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(jobFuture);
                                Assertions.assertIterableEquals(
                                        query(getQuerySQL(GAUSSDB_SCHEMA, SOURCE_TABLE)),
                                        query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE)));
                            });
            checkJobFailure(jobFuture);
        } finally {
            clearTable(GAUSSDB_SCHEMA, SOURCE_TABLE);
            clearTable(GAUSSDB_SCHEMA, SINK_TABLE);
        }
    }

    /**
     * A decoded transaction must yield to checkpoints under row throttling. The completed savepoint
     * and keyed sink prove restore convergence, not exact event cardinality: mppdb intentionally
     * replays a transaction whose safe COMMIT is not yet checkpointed. Heartbeats are enabled, but
     * this partial-transaction savepoint is not claimed to contain COMMIT.
     */
    @TestTemplate
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "Requires Zeta checkpoint overview and stop-with-savepoint APIs")
    public void testThrottledTransactionCheckpointAndRestore(TestContainer container)
            throws Exception {
        String config = "/gaussdbcdc_throttled_checkpoint.conf";
        String slotName = createSlotName();
        String job = Long.toString(JobIdGenerator.newJobId());
        String[] arguments = {toSlotVariable(slotName)};
        ExecutorService commands = Executors.newSingleThreadExecutor();
        CompletableFuture<Container.ExecResult> original = null;
        CompletableFuture<Container.ExecResult> restored = null;
        Throwable primaryFailure = null;
        try {
            clearTable(GAUSSDB_SCHEMA, SOURCE_TABLE);
            clearTable(GAUSSDB_SCHEMA, SINK_TABLE);
            original = submitCheckpointJob(commands, container, config, job, arguments, false);
            final CompletableFuture<Container.ExecResult> runningOriginal = original;
            await().atMost(45, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(runningOriginal);
                                Assertions.assertEquals("RUNNING", container.getJobStatus(job));
                                Assertions.assertTrue(isSlotActive(slotName));
                            });
            insertTransaction(1, 64);
            await().atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(runningOriginal);
                                int count = query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE)).size();
                                Assertions.assertTrue(count > 0 && count < 64);
                            });
            long baseline = container.getCompletedCheckpointCount(job);
            // Two later completions exclude a barrier already injected before the first row.
            await().atMost(15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(runningOriginal);
                                Assertions.assertTrue(
                                        container.getCompletedCheckpointCount(job) >= baseline + 2);
                                int count = query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE)).size();
                                Assertions.assertTrue(count > 0 && count < 64);
                                Assertions.assertEquals("RUNNING", container.getJobStatus(job));
                            });
            assertSuccessful(container.savepointJob(job));
            await().atMost(30, TimeUnit.SECONDS)
                    .until(() -> "SAVEPOINT_DONE".equals(container.getJobStatus(job)));
            assertSuccessful(original.get(40, TimeUnit.SECONDS));
            List<List<Object>> prefix = query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE));
            Assertions.assertTrue(!prefix.isEmpty() && prefix.size() < 64);
            Assertions.assertEquals(expectedCheckpointRows(1, prefix.size()), prefix);

            // New WAL while stopped must survive the saved safe boundary and native slot ack.
            insertTransaction(65, 66);
            restored = submitCheckpointJob(commands, container, config, job, arguments, true);
            final CompletableFuture<Container.ExecResult> runningRestore = restored;
            await().atMost(110, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                checkJobFailure(runningRestore);
                                Assertions.assertEquals(
                                        expectedCheckpointRows(1, 66),
                                        query(getQuerySQL(GAUSSDB_SCHEMA, SINK_TABLE)));
                                Assertions.assertEquals("RUNNING", container.getJobStatus(job));
                            });
        } catch (Exception | AssertionError failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            Throwable cleanupFailure = null;
            try {
                if (original != null) {
                    stopCheckpointJob(container, job, original, restored);
                }
            } catch (Exception | AssertionError failure) {
                cleanupFailure = failure;
            }
            try {
                commands.shutdownNow();
                Assertions.assertTrue(
                        commands.awaitTermination(5, TimeUnit.SECONDS),
                        "Checkpoint CLI executor did not terminate after cleanup");
            } catch (Exception | AssertionError failure) {
                if (cleanupFailure == null) {
                    cleanupFailure = failure;
                } else {
                    cleanupFailure.addSuppressed(failure);
                }
            }
            for (String table : Arrays.asList(SOURCE_TABLE, SINK_TABLE)) {
                try {
                    clearTable(GAUSSDB_SCHEMA, table);
                } catch (Exception | AssertionError failure) {
                    if (cleanupFailure == null) {
                        cleanupFailure = failure;
                    } else {
                        cleanupFailure.addSuppressed(failure);
                    }
                }
            }
            if (cleanupFailure != null) {
                if (primaryFailure != null) {
                    primaryFailure.addSuppressed(cleanupFailure);
                } else if (cleanupFailure instanceof Exception) {
                    throw (Exception) cleanupFailure;
                } else {
                    throw (AssertionError) cleanupFailure;
                }
            }
        }
    }

    // Creates the test database and executes the DDL fixture.
    protected void initializeGaussDB() throws Exception {
        try (Connection connection = getJdbcConnection(DEFAULT_DATABASE);
                Statement statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + GAUSSDB_DATABASE);
        }
        final String ddlFile = "ddl/inventory.sql";
        final URL ddlTestFile =
                GaussDBMppdbProtocolCompatibilityIT.class.getClassLoader().getResource(ddlFile);
        Assertions.assertNotNull(ddlTestFile, "Cannot locate " + ddlFile);
        try (Connection connection = getJdbcConnection(GAUSSDB_DATABASE);
                Statement statement = connection.createStatement()) {
            final List<String> statements =
                    Arrays.stream(
                                    Files.readAllLines(Paths.get(ddlTestFile.toURI())).stream()
                                            .map(String::trim)
                                            .filter(x -> !x.startsWith("--") && !x.isEmpty())
                                            .map(
                                                    x -> {
                                                        final Matcher m =
                                                                COMMENT_PATTERN.matcher(x);
                                                        return m.matches() ? m.group(1) : x;
                                                    })
                                            .collect(Collectors.joining("\n"))
                                            .split(";\n"))
                            .collect(Collectors.toList());
            for (String stmt : statements) {
                statement.execute(stmt);
            }
        }
    }

    // Stops the shared database container after all engine variants finish.
    @AfterAll
    @Override
    public void tearDown() {
        if (OPENGAUSS_CONTAINER != null) {
            OPENGAUSS_CONTAINER.close();
        }
    }

    /**
     * Stops every native nonterminal state and waits through submission visibility gaps. A terminal
     * or absent status cannot end cleanup while an owned CLI invocation can still admit a job.
     */
    private void stopCheckpointJob(
            TestContainer container,
            String job,
            CompletableFuture<Container.ExecResult> original,
            CompletableFuture<Container.ExecResult> restored)
            throws Exception {
        container.executeExtraCommands(
                server -> {
                    String origin = "http://" + server.getHost() + ":" + server.getMappedPort(8080);
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
                    boolean stopRequested = false;
                    while (true) {
                        String status =
                                JsonUtils.parseObject(
                                                checkpointRequest(
                                                        origin + "/job-info/" + job, null))
                                        .path("jobStatus")
                                        .asText();
                        boolean terminal =
                                Arrays.asList(
                                                "FAILED",
                                                "SAVEPOINT_DONE",
                                                "CANCELED",
                                                "FINISHED",
                                                "UNKNOWABLE")
                                        .contains(status);
                        boolean settled =
                                (original == null || original.isDone())
                                        && (restored == null || restored.isDone());
                        if ((terminal || status.isEmpty()) && settled) {
                            return;
                        }
                        if (terminal || status.isEmpty()) {
                            // The previous generation may be saved while the restore CLI is still
                            // starting. Re-arm cancellation for its next visible nonterminal state.
                            stopRequested = false;
                        } else if (!stopRequested) {
                            String acknowledged =
                                    JsonUtils.parseObject(
                                                    checkpointRequest(
                                                            origin + "/stop-job",
                                                            "{\"jobId\":\""
                                                                    + job
                                                                    + "\",\"force\":true}"))
                                            .path("jobId")
                                            .asText();
                            if (!job.equals(acknowledged)) {
                                throw new IOException(
                                        "Checkpoint cleanup stop acknowledged a different job");
                            }
                            stopRequested = true;
                        }
                        if (deadline - System.nanoTime() <= 0) {
                            throw new IOException(
                                    "Checkpoint cleanup could not settle the owned job and CLI invocations");
                        }
                        TimeUnit.MILLISECONDS.sleep(200);
                    }
                });
        // Both futures are already settled, so observing exceptional CLI completion cannot wait
        // on a healthy streaming job. A canceled CLI's ordinary nonzero exit is not a new error.
        if (original != null) {
            original.get(1, TimeUnit.SECONDS);
        }
        if (restored != null) {
            restored.get(1, TimeUnit.SECONDS);
        }
    }

    // Bound the cleanup request and its response before waiting for the owned CLI futures.
    private String checkpointRequest(String address, String body) throws IOException {
        HttpURLConnection connection =
                (HttpURLConnection) new URL(address).openConnection(Proxy.NO_PROXY);
        connection.setConnectTimeout(3000);
        connection.setReadTimeout(3000);
        connection.setInstanceFollowRedirects(false);
        connection.setUseCaches(false);
        try {
            if (body != null) {
                byte[] content = body.getBytes(StandardCharsets.UTF_8);
                connection.setRequestMethod("POST");
                connection.setRequestProperty("Content-Type", "application/json");
                connection.setDoOutput(true);
                connection.setFixedLengthStreamingMode(content.length);
                try (OutputStream output = connection.getOutputStream()) {
                    output.write(content);
                }
            }
            int code = connection.getResponseCode();
            if (code != HttpURLConnection.HTTP_OK) {
                throw new IOException("Checkpoint test cleanup returned HTTP " + code);
            }
            try (InputStream input = connection.getInputStream();
                    ByteArrayOutputStream response = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[1024];
                int read;
                while ((read = input.read(buffer)) != -1) {
                    if (response.size() + read > 65536) {
                        throw new IOException("Checkpoint test cleanup response exceeds 64 KiB");
                    }
                    response.write(buffer, 0, read);
                }
                return new String(response.toByteArray(), StandardCharsets.UTF_8);
            }
        } finally {
            connection.disconnect();
        }
    }

    /**
     * Keeps each long-running CLI invocation on an owned future so finite cleanup can observe
     * failure and termination without joining a healthy streaming job during row assertions.
     */
    private CompletableFuture<Container.ExecResult> submitCheckpointJob(
            ExecutorService commands,
            TestContainer container,
            String config,
            String job,
            String[] arguments,
            boolean restore) {
        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return restore
                                ? container.restoreJob(config, job, arguments)
                                : container.executeJob(config, job, arguments);
                    } catch (Exception e) {
                        throw new IllegalStateException(
                                "GaussDB checkpoint job invocation failed", e);
                    }
                },
                commands);
    }

    // Confirms the native replication handshake completed before latest-mode test DML.
    private boolean isSlotActive(String slotName) throws SQLException {
        try (Connection connection = getJdbcConnection(GAUSSDB_DATABASE);
                PreparedStatement statement =
                        connection.prepareStatement(
                                "SELECT active FROM pg_get_replication_slots() WHERE slot_name = ?")) {
            statement.setString(1, slotName);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() && result.getBoolean(1);
            }
        }
    }

    // Writes a modest committed transaction so a complete decoded event batch is available.
    private void insertTransaction(int first, int last) throws SQLException {
        try (Connection connection = getJdbcConnection(GAUSSDB_DATABASE);
                PreparedStatement statement =
                        connection.prepareStatement(
                                "INSERT INTO inventory.gaussdb_cdc_table VALUES (?, ?, ?)")) {
            connection.setAutoCommit(false);
            for (int id = first; id <= last; id++) {
                statement.setInt(1, id);
                statement.setString(2, "checkpoint-" + id);
                statement.setLong(3, id);
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
        }
    }

    /**
     * Returns exact ordered JDBC values; keyed upserts intentionally tolerate transaction replay.
     */
    private List<List<Object>> expectedCheckpointRows(int first, int last) {
        List<List<Object>> rows = new ArrayList<>();
        for (int id = first; id <= last; id++) {
            rows.add(Arrays.asList(id, "checkpoint-" + id, (long) id));
        }
        return rows;
    }

    /**
     * Fails with the actual command diagnostics instead of treating savepoint output as success.
     */
    private void assertSuccessful(Container.ExecResult result) {
        Assertions.assertEquals(0, result.getExitCode(), result.getStderr() + result.getStdout());
    }

    /**
     * Propagates completed job failures on the test thread without joining an active streaming job.
     * Runtime exceptions escape Awaitility immediately instead of being retried as row assertions.
     */
    private static void checkJobFailure(CompletableFuture<Container.ExecResult> jobFuture) {
        if (!jobFuture.isDone()) {
            return;
        }
        Container.ExecResult result = jobFuture.join();
        if (result.getExitCode() != 0) {
            throw new IllegalStateException(
                    "GaussDB CDC job exited with code "
                            + result.getExitCode()
                            + "; stderr: "
                            + result.getStderr()
                            + "; stdout: "
                            + result.getStdout());
        }
    }

    // Generates a unique slot name so parallel engine runs cannot contend for one slot.
    private String createSlotName() {
        return GENERATED_SLOT_PREFIX + Long.toHexString(JobIdGenerator.newJobId());
    }

    // Converts a slot name into the SeaTunnel test variable syntax.
    private String toSlotVariable(String slotName) {
        return "slot_name=" + slotName;
    }

    // Verifies the container accepts PostgreSQL-compatible JDBC connections.
    private void assertDatabaseReady() throws SQLException {
        try (Connection connection = getJdbcConnection(DEFAULT_DATABASE);
                Statement statement = connection.createStatement()) {
            Assertions.assertTrue(statement.execute("SELECT 1"));
        }
    }

    // Applies INSERT, UPDATE, and DELETE changes to the captured table.
    private void upsertDeleteSourceTable(String schema, String tableName) {
        executeSql("INSERT INTO " + schema + "." + tableName + " VALUES (2, 'inserted', 200);");
        executeSql(
                "INSERT INTO " + schema + "." + tableName + " VALUES (3, 'updated-before', 300);");
        executeSql("DELETE FROM " + schema + "." + tableName + " where id = 2;");
        executeSql(
                "UPDATE "
                        + schema
                        + "."
                        + tableName
                        + " SET name = 'updated-after', f_big = 301 where id = 3;");
    }

    // Truncates one E2E table between engine variants.
    private void clearTable(String schema, String tableName) {
        executeSql("truncate table " + schema + "." + tableName);
    }

    // Executes one committed DML statement in the test database.
    private void executeSql(String sql) {
        try (Connection connection = getJdbcConnection(GAUSSDB_DATABASE);
                Statement statement = connection.createStatement()) {
            statement.execute("SET search_path TO " + GAUSSDB_SCHEMA);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    // Builds a deterministically ordered table query.
    private String getQuerySQL(String schema, String tableName) {
        return String.format(SOURCE_SQL_TEMPLATE, schema, tableName);
    }

    // Reads all rows for strict source-to-sink comparisons.
    private List<List<Object>> query(String sql) {
        try (Connection connection = getJdbcConnection(GAUSSDB_DATABASE)) {
            ResultSet resultSet = connection.createStatement().executeQuery(sql);
            List<List<Object>> result = new ArrayList<>();
            int columnCount = resultSet.getMetaData().getColumnCount();
            while (resultSet.next()) {
                ArrayList<Object> objects = new ArrayList<>();
                for (int i = 1; i <= columnCount; i++) {
                    Object object = resultSet.getObject(i);
                    if (object instanceof byte[]) {
                        object = new String((byte[]) object, StandardCharsets.UTF_8);
                    }
                    objects.add(object);
                }
                log.debug("Print gaussdb-CDC query, sql: {}, data: {}", sql, objects);
                result.add(objects);
            }
            return result;
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    // Opens a PostgreSQL-compatible JDBC connection to the requested database.
    private Connection getJdbcConnection(String database) throws SQLException {
        return DriverManager.getConnection(
                "jdbc:postgresql://"
                        + OPENGAUSS_CONTAINER.getHost()
                        + ":"
                        + OPENGAUSS_CONTAINER.getMappedPort(OPENGAUSS_PORT)
                        + "/"
                        + database,
                USERNAME,
                PASSWORD);
    }
}
