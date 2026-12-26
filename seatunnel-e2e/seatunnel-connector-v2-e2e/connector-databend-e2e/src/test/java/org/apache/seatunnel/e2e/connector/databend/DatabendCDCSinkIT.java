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

package org.apache.seatunnel.e2e.connector.databend;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.container.TestContainerId;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.databend.DatabendContainer;
import org.testcontainers.lifecycle.Startables;

import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.client.builder.AwsClientBuilder;
import com.amazonaws.services.s3.AmazonS3;
import com.amazonaws.services.s3.AmazonS3ClientBuilder;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public class DatabendCDCSinkIT extends TestSuiteBase implements TestResource {
    private static final Logger LOG = LoggerFactory.getLogger(DatabendCDCSinkIT.class);
    private static final String DATABEND_DOCKER_IMAGE = "datafuselabs/databend:nightly";
    private static final String DATABEND_CONTAINER_HOST = "databend";
    private static final int PORT = 8000;
    private static final String DATABASE = "default";
    private static final String DATABEND_CDC_JOB_CONFIG = "/databend/fake_to_databend_cdc.conf";
    private static final String DATABEND_CDC_EXISTING_KEY_JOB_CONFIG =
            "/databend/fake_to_databend_cdc_existing_key.conf";
    private static final String DATABEND_CDC_ONE_MERGE_JOB_CONFIG =
            "/databend/fake_to_databend_cdc_one_merge.conf";
    private static final int MAX_JOB_SUBMIT_ATTEMPTS = 2;
    private static final int JOB_SUBMIT_RETRY_INTERVAL_SECONDS = 10;
    private DatabendContainer container;
    private GenericContainer<?> minioContainer;
    private Connection connection;

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.FLINK_1_15},
            disabledReason =
                    "Flaky on GitHub-hosted Flink 1.15.3: the CDC job can exit successfully"
                            + " while sink_table remains empty")
    public void testDatabendSinkCDC(TestContainer container) throws Exception {
        // Run the CDC test job
        Container.ExecResult execResult = executeDatabendCdcJob(container, DATABEND_CDC_JOB_CONFIG);
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        Awaitility.await()
                .atMost(180, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            try (Statement stmt = connection.createStatement();
                                    ResultSet rs =
                                            stmt.executeQuery(
                                                    "SELECT COUNT(*) as count FROM sink_table")) {
                                if (rs.next()) {
                                    int count = rs.getInt("count");
                                    LOG.info(
                                            "Current record count in sink_table: {}, expecting 3",
                                            count);
                                    Assertions.assertEquals(
                                            3, count, "Expected 3 records in sink_table");
                                }
                            }
                        });

        // Verify the sink results
        try (Statement statement = connection.createStatement()) {

            // First check how many records we have
            try (ResultSet countRs =
                    statement.executeQuery("SELECT COUNT(*) as count FROM sink_table")) {
                if (countRs.next()) {
                    int count = countRs.getInt("count");
                    LOG.info("Found {} records in sink_table", count);
                }
            }

            // Then get all records for debugging
            try (ResultSet allRs = statement.executeQuery("SELECT * FROM sink_table ORDER BY id")) {
                LOG.info("All records in sink_table:");
                while (allRs.next()) {
                    LOG.info(
                            "Record: id={}, name={}, position={}, age={}, score={}",
                            allRs.getInt("id"),
                            allRs.getString("name"),
                            allRs.getString("position"),
                            allRs.getInt("age"),
                            allRs.getDouble("score"));
                }
            }

            // Finally check with expected results
            try (ResultSet resultSet =
                    statement.executeQuery("SELECT * FROM sink_table ORDER BY id")) {

                List<List<Object>> expectedRecords =
                        Arrays.asList(
                                Arrays.asList(1, "Alice", "Engineer", 30, 95.5),
                                Arrays.asList(3, "Charlie", "Engineer", 35, 92.5),
                                Arrays.asList(4, "David", "Designer", 28, 88.0));

                List<List<Object>> actualRecords = new ArrayList<>();

                while (resultSet.next()) {
                    List<Object> row = new ArrayList<>();
                    row.add(resultSet.getInt("id"));
                    row.add(resultSet.getString("name"));
                    row.add(resultSet.getString("position"));
                    row.add(resultSet.getInt("age"));
                    row.add(resultSet.getDouble("score"));
                    actualRecords.add(row);
                }

                LOG.info("Expected records: {}", expectedRecords);
                LOG.info("Actual records: {}", actualRecords);

                Assertions.assertEquals(
                        expectedRecords.size(),
                        actualRecords.size(),
                        "Record count mismatch. Expected: "
                                + expectedRecords.size()
                                + ", Actual: "
                                + actualRecords.size());
                for (int i = 0; i < expectedRecords.size(); i++) {
                    Assertions.assertEquals(
                            expectedRecords.get(i),
                            actualRecords.get(i),
                            "Record at index " + i + " does not match");
                }
            }
        }
        clearSinkTable();
    }

    /**
     * Writes BYTES values through the Databend sink in append mode, into a table the sink creates.
     * It runs in this suite because this suite uses the nightly image, where BINARY is a real type;
     * the v1.2.71 image of DatabendIT parses BINARY as STRING. databend-jdbc 0.3.7 sends a byte[]
     * parameter as the raw bytes, which the server parses as hex: written that way, the first row
     * fails with "Illegal hex string" and the text "CAFE" is stored as the two bytes CA FE.
     */
    @TestTemplate
    public void testDatabendSinkWritesBinaryBytes(TestContainer container) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS binary_sink_table");
        }

        Container.ExecResult execResult =
                container.executeJob("/databend/fake_binary_to_databend.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

        try (ResultSet columns =
                connection.getMetaData().getColumns(null, DATABASE, "binary_sink_table", null)) {
            List<String> types = new ArrayList<>();
            while (columns.next()) {
                types.add(
                        columns.getString("COLUMN_NAME")
                                + "="
                                + columns.getString("TYPE_NAME").toLowerCase(Locale.ROOT));
            }
            Assertions.assertEquals(
                    Arrays.asList(
                            "id=int",
                            "payload=binary",
                            "hex_digit_bytes=binary",
                            "empty_bytes=binary"),
                    types);
        }

        List<String> stored = new ArrayList<>();
        try (Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery(
                                "SELECT id, HEX(payload), HEX(hex_digit_bytes), HEX(empty_bytes)"
                                        + " FROM binary_sink_table ORDER BY id")) {
            while (resultSet.next()) {
                stored.add(
                        resultSet.getInt(1)
                                + "="
                                + resultSet.getString(2)
                                + ","
                                + resultSet.getString(3)
                                + ","
                                + resultSet.getString(4));
            }
        }
        LOG.info("Stored binary values: {}", stored);
        // The driver's batch insert stores an empty value as NULL, so the empty byte array is NULL.
        Assertions.assertEquals(
                Arrays.asList("1=00ff10,43414645,null", "2=null,null,null"), stored);
    }

    /**
     * Reads BINARY values through the Databend source. The catalog used to declare a BINARY column
     * TINYINT while the reader carried on the hex text the driver returns, so the bytes type and
     * value rules of the Assert sink did not hold.
     */
    @TestTemplate
    public void testDatabendSourceReadsBinaryBytes(TestContainer container) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS binary_source_table");
            statement.execute(
                    "CREATE TABLE binary_source_table"
                            + " (id INT, payload VARBINARY, hex_digit_bytes VARBINARY)");
            statement.execute(
                    "INSERT INTO binary_source_table VALUES"
                            + " (1, FROM_HEX('00ff10'), FROM_HEX('43414645'))");
        }

        Container.ExecResult execResult =
                container.executeJob("/databend/databend_binary_to_assert.conf");
        Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());
    }

    @TestTemplate
    public void testDatabendSinkRejectsNonHexBinaryFormat(TestContainer container)
            throws Exception {
        // With binary_format=base64 in the url, the driver would load the hex text the sink sends
        // as base64: the text CAFE, sent for the bytes CA FE, would be stored as 08 01 44. The job
        // must stop instead.
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS binary_sink_base64_table");
        }

        Container.ExecResult execResult =
                container.executeJob("/databend/fake_binary_to_databend_base64.conf");
        String output = execResult.getStdout() + execResult.getStderr();
        Assertions.assertNotEquals(0, execResult.getExitCode(), output);
        Assertions.assertTrue(
                checkFired(container, output, "the url sets binary_format=base64"),
                "expected the binary_format check in the job output or server logs:\n" + output);
    }

    @TestTemplate
    public void testDatabendSourceRejectsNonHexBinaryOutput(TestContainer container)
            throws Exception {
        // Under binary_output_format = base64 these three zero bytes arrive as "AAAA", which is
        // also valid hex and would be read as the two bytes AA AA. The job must stop instead.
        try (Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS binary_base64_source_table");
            statement.execute(
                    "CREATE TABLE binary_base64_source_table (id INT, payload VARBINARY)");
            statement.execute(
                    "INSERT INTO binary_base64_source_table VALUES (1, FROM_HEX('000000'))");
        }

        Container.ExecResult execResult =
                container.executeJob("/databend/databend_binary_base64_to_assert.conf");
        String output = execResult.getStdout() + execResult.getStderr();
        Assertions.assertNotEquals(0, execResult.getExitCode(), output);
        Assertions.assertTrue(
                checkFired(container, output, "binary_output_format is 'base64'"),
                "expected the binary_output_format check in the job output or server logs:\n"
                        + output);
    }

    /**
     * On Flink the check's exception can stay in the task manager log: the failed task is restarted
     * and the client reports a later exception instead, so the server logs are searched too.
     */
    private static boolean checkFired(TestContainer container, String jobOutput, String message) {
        return jobOutput.contains(message) || container.getServerLogs().contains(message);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.FLINK_1_15},
            disabledReason =
                    "Flaky on GitHub-hosted Flink 1.15.3: the CDC job can exit successfully"
                            + " while sink_table remains empty")
    public void testInsertOverwritesAnExistingKey(TestContainer container) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(
                    "INSERT INTO sink_table VALUES"
                            + " (5, 'old', 'old', 1, 1.0), (6, 'old', 'old', 1, 1.0)");
        }
        try {
            Container.ExecResult execResult =
                    executeDatabendCdcJob(container, DATABEND_CDC_EXISTING_KEY_JOB_CONFIG);
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            Arrays.asList("5:new", "6:new", "7:new"),
                                            readIdsAndNames()));
        } finally {
            clearSinkTable();
        }
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {TestContainerId.FLINK_1_15},
            disabledReason =
                    "Flaky on GitHub-hosted Flink 1.15.3: the CDC job can exit successfully"
                            + " while sink_table remains empty")
    public void testLatestEventOfAKeyWinsInOneMerge(TestContainer container) throws Exception {
        StringBuilder values = new StringBuilder();
        List<String> expected = new ArrayList<>();
        for (int id = 10; id < 30; id++) {
            values.append(id == 10 ? "" : ", ")
                    .append(String.format("(%d, 'old', 'old', 1, 1.0)", id));
            expected.add(id + ":new");
        }
        try (Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO sink_table VALUES " + values);
        }
        try {
            Container.ExecResult execResult =
                    executeDatabendCdcJob(container, DATABEND_CDC_ONE_MERGE_JOB_CONFIG);
            Assertions.assertEquals(0, execResult.getExitCode(), execResult.getStderr());

            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .ignoreExceptions()
                    .untilAsserted(() -> Assertions.assertEquals(expected, readIdsAndNames()));
        } finally {
            clearSinkTable();
        }
    }

    private List<String> readIdsAndNames() throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Statement statement = connection.createStatement();
                ResultSet resultSet =
                        statement.executeQuery("SELECT id, name FROM sink_table ORDER BY id")) {
            while (resultSet.next()) {
                rows.add(resultSet.getInt("id") + ":" + resultSet.getString("name"));
            }
        }
        return rows;
    }

    private Container.ExecResult executeDatabendCdcJob(TestContainer container, String jobConfig)
            throws Exception {
        Container.ExecResult execResult = null;
        for (int attempt = 1; attempt <= MAX_JOB_SUBMIT_ATTEMPTS; attempt++) {
            execResult = container.executeJob(jobConfig);
            if (execResult.getExitCode() == 0 || !isFlinkResourceNotReady(execResult)) {
                return execResult;
            }
            if (attempt < MAX_JOB_SUBMIT_ATTEMPTS) {
                LOG.warn(
                        "Databend CDC job failed because Flink resources were not ready,"
                                + " retrying job submission ({}/{})",
                        attempt,
                        MAX_JOB_SUBMIT_ATTEMPTS);
                TimeUnit.SECONDS.sleep(JOB_SUBMIT_RETRY_INTERVAL_SECONDS);
            }
        }
        return execResult;
    }

    private boolean isFlinkResourceNotReady(Container.ExecResult execResult) {
        String stderr = execResult.getStderr();
        return stderr != null
                && (stderr.contains("NoResourceAvailableException")
                        || stderr.contains("Could not acquire the minimum required resources"));
    }

    private void clearSinkTable() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE sink_table");
        }
    }

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        this.minioContainer =
                // Docker Hub's minio/minio repository no longer serves anonymous/unauthenticated
                // pulls; use a public mirror of MinIO RELEASE.2025-04-22T22-12-26Z instead.
                // Pinned to the same release used by the other MinIO containers in this test
                // suite instead of :latest, so an upstream MinIO release can't silently change
                // this test's behavior underneath it.
                new GenericContainer<>(
                                "ghcr.io/teableio/minio@sha256:a1ea29fa28355559ef137d71fc570e508a214ec84ff8083e39bc5428980b015e")
                        .withNetwork(NETWORK)
                        .withNetworkAliases("minio")
                        .withEnv("MINIO_ROOT_USER", "minioadmin")
                        .withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                        .withCommand("server", "/data")
                        .withExposedPorts(9000);

        this.minioContainer.setWaitStrategy(
                Wait.defaultWaitStrategy().withStartupTimeout(Duration.ofSeconds(60)));

        this.minioContainer.start();

        // The bucket must exist before Databend boots against it; retry the
        // creation until it succeeds instead of a fixed sleep followed by a
        // single attempt that can silently miss a slow MinIO startup.
        Awaitility.given()
                .ignoreExceptions()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .until(() -> createMinIOBucketWithAWSSDK("databend"));
        this.container =
                new DatabendContainer(DATABEND_DOCKER_IMAGE)
                        .withNetwork(NETWORK)
                        .withNetworkAliases(DATABEND_CONTAINER_HOST)
                        .withUsername("root")
                        .withPassword("")
                        .withEnv("STORAGE_TYPE", "s3")
                        .withEnv("STORAGE_S3_ENDPOINT_URL", "http://minio:9000")
                        .withEnv("STORAGE_S3_ACCESS_KEY_ID", "minioadmin")
                        .withEnv("STORAGE_S3_SECRET_ACCESS_KEY", "minioadmin")
                        .withEnv("STORAGE_S3_BUCKET", "databend")
                        .withEnv("STORAGE_S3_REGION", "us-east-1")
                        .withEnv("STORAGE_S3_ENABLE_VIRTUAL_HOST_STYLE", "false")
                        .withEnv("STORAGE_S3_FORCE_PATH_STYLE", "true")
                        .withUrlParam("ssl", "false");

        Startables.deepStart(Stream.of(this.container)).join();
        LOG.info("Databend container started");
        Awaitility.given()
                .ignoreExceptions()
                .atMost(360, TimeUnit.SECONDS)
                .untilAsserted(this::initConnection);

        this.initializeDatabendTable();
    }

    private void initializeDatabendTable() {
        try (Statement statement = connection.createStatement(); ) {
            // Create sink table
            String createTableSql =
                    "CREATE TABLE IF NOT EXISTS sink_table ("
                            + "  id INT, "
                            + "  name STRING, "
                            + "  position STRING, "
                            + "  age INT, "
                            + "  score DOUBLE"
                            + ")";
            statement.execute(createTableSql);
        } catch (SQLException e) {
            throw new RuntimeException("Initializing Databend table failed!", e);
        }
    }

    /**
     * using AWS SDK create MinIO bucket
     *
     * @param bucketName bucket
     * @return success or not
     */
    private boolean createMinIOBucketWithAWSSDK(String bucketName) {
        try {
            LOG.info("using AWS SDK to create MinIO bucket: {}", bucketName);

            AwsClientBuilder.EndpointConfiguration endpointConfig =
                    new AwsClientBuilder.EndpointConfiguration(
                            String.format(
                                    "http://%s:%s",
                                    minioContainer.getHost(), minioContainer.getMappedPort(9000)),
                            "us-east-1");

            AWSCredentials credentials = new BasicAWSCredentials("minioadmin", "minioadmin");
            AWSCredentialsProvider credentialsProvider =
                    new AWSStaticCredentialsProvider(credentials);

            AmazonS3 s3Client =
                    AmazonS3ClientBuilder.standard()
                            .withEndpointConfiguration(endpointConfig)
                            .withCredentials(credentialsProvider)
                            .withPathStyleAccessEnabled(true)
                            .disableChunkedEncoding()
                            .build();

            boolean bucketExists = s3Client.doesBucketExistV2(bucketName);
            if (bucketExists) {
                LOG.info("bucket {} exist，no need to create", bucketName);
                return true;
            }

            s3Client.createBucket(bucketName);
            LOG.info("create MinIO bucket success: {}", bucketName);
            return true;
        } catch (Exception e) {
            LOG.error("using AWS SDK to create MinIO failed", e);
            return false;
        }
    }

    private void initConnection() throws SQLException {
        final Properties info = new Properties();
        info.put("user", "root"); // Default Databend user
        info.put("password", ""); // Default Databend password is empty
        System.out.println("maped port is: " + container.getMappedPort(8000));
        System.out.println("mapped host: is: " + container.getHost());

        String jdbcUrl =
                String.format(
                        "jdbc:databend://%s:%d/%s?ssl=false",
                        container.getHost(), container.getMappedPort(8000), DATABASE);

        this.connection = DriverManager.getConnection(jdbcUrl, info);
    }

    @AfterAll
    @Override
    public void tearDown() throws Exception {

        if (this.connection != null) {
            try {
                this.connection.close();
                LOG.info("Database connection closed");

                this.connection = null;
            } catch (SQLException e) {
                LOG.error("Error closing database connection", e);
            }
        }

        if (minioContainer != null) {
            minioContainer.stop();
            LOG.info("Minio container stopped");
        }

        // Add a longer sleep to ensure all heartbeat threads are properly terminated
        Thread.sleep(10000);

        if (this.container != null) {
            this.container.stop();
            LOG.info("Container stopped");
        }

        if (this.minioContainer != null) {
            this.minioContainer.stop();
            LOG.info("MinIO container stopped");
        }
    }
}
