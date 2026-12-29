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

package org.apache.seatunnel.e2e.connector.nebulagraph;

import org.apache.seatunnel.e2e.common.TestResource;
import org.apache.seatunnel.e2e.common.TestSuiteBase;
import org.apache.seatunnel.e2e.common.container.EngineType;
import org.apache.seatunnel.e2e.common.container.TestContainer;
import org.apache.seatunnel.e2e.common.junit.DisabledOnContainer;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.TestTemplate;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import com.vesoft.nebula.client.graph.NebulaPoolConfig;
import com.vesoft.nebula.client.graph.data.HostAddress;
import com.vesoft.nebula.client.graph.data.ResultSet;
import com.vesoft.nebula.client.graph.net.NebulaPool;
import com.vesoft.nebula.client.graph.net.Session;

import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class NebulaGraphIT extends TestSuiteBase implements TestResource {

    private static final Duration BATCH_JOB_TIMEOUT = Duration.ofMinutes(3);
    private static final String VERSION = "v3.8.0";
    private static final String EDGE_CONFIG = "/nebulagraph/fake_to_nebulagraph_edge_insert.conf";

    private GenericContainer<?> metad;
    private GenericContainer<?> storaged;
    private GenericContainer<?> graphd;
    private NebulaPool adminPool;
    private Session adminSession;

    @BeforeAll
    @Override
    public void startUp() throws Exception {
        metad =
                new GenericContainer<>(DockerImageName.parse("vesoft/nebula-metad:" + VERSION))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("metad0")
                        .withExposedPorts(19559)
                        .withCommand(
                                "--meta_server_addrs=metad0:9559",
                                "--local_ip=metad0",
                                "--ws_ip=metad0",
                                "--port=9559",
                                "--ws_http_port=19559",
                                "--data_path=/data/meta",
                                "--logtostderr=true")
                        .waitingFor(Wait.forHttp("/status").forPort(19559))
                        .withStartupTimeout(Duration.ofMinutes(3));
        storaged =
                new GenericContainer<>(DockerImageName.parse("vesoft/nebula-storaged:" + VERSION))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("storaged0")
                        .withCommand(
                                "--meta_server_addrs=metad0:9559",
                                "--local_ip=storaged0",
                                "--ws_ip=storaged0",
                                "--port=9779",
                                "--ws_http_port=19779",
                                "--data_path=/data/storage",
                                "--logtostderr=true");
        graphd =
                new GenericContainer<>(DockerImageName.parse("vesoft/nebula-graphd:" + VERSION))
                        .withNetwork(NETWORK)
                        .withNetworkAliases("graphd")
                        .withExposedPorts(9669, 19669)
                        .withCommand(
                                "--meta_server_addrs=metad0:9559",
                                "--local_ip=graphd",
                                "--ws_ip=graphd",
                                "--port=9669",
                                "--ws_http_port=19669",
                                "--logtostderr=true")
                        .waitingFor(Wait.forHttp("/status").forPort(19669))
                        .withStartupTimeout(Duration.ofMinutes(3));

        metad.start();
        // Storaged waits for host registration, so it cannot use an HTTP startup wait here.
        storaged.start();
        graphd.start();

        NebulaPoolConfig poolConfig = new NebulaPoolConfig().setMaxConnSize(1).setTimeout(30000);
        HostAddress graphdAddress = new HostAddress(graphd.getHost(), graphd.getMappedPort(9669));
        // graphd's "/status" HTTP endpoint (waited on above via the container's own wait
        // strategy) can start answering slightly before its raw graph RPC port (9669) is ready
        // to serve connections, so the very first NebulaPool#init call can transiently throw
        // IOErrorException even though the container itself started successfully. Retry pool
        // creation on a fresh NebulaPool instance instead of failing the whole suite on that
        // narrow startup race; closing a pool that failed to initialize avoids leaking its
        // connections across attempts.
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(
                        () -> {
                            NebulaPool candidatePool = new NebulaPool();
                            try {
                                if (!candidatePool.init(Arrays.asList(graphdAddress), poolConfig)) {
                                    candidatePool.close();
                                    return false;
                                }
                            } catch (Exception e) {
                                candidatePool.close();
                                return false;
                            }
                            adminPool = candidatePool;
                            return true;
                        });
        adminSession = adminPool.getSession("root", "nebula", false);
        execute("ADD HOSTS \"storaged0\":9779");

        Awaitility.await()
                .atMost(90, TimeUnit.SECONDS)
                .pollInterval(2, TimeUnit.SECONDS)
                .until(() -> execute("SHOW HOSTS").toString().contains("ONLINE"));

        execute("CREATE SPACE IF NOT EXISTS seatunnel(vid_type = FIXED_STRING(64))");
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(() -> succeeds("USE seatunnel"));
        execute("CREATE TAG IF NOT EXISTS person(name string, age int)");
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(() -> succeeds("DESCRIBE TAG person"));
        execute("CREATE EDGE IF NOT EXISTS follows(strength int)");
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .until(
                        () ->
                                succeeds(
                                        "INSERT EDGE follows(strength) "
                                                + "VALUES \"schema-probe\"->\"schema-probe\"@0:(0)"));
        execute("DELETE EDGE follows \"schema-probe\"->\"schema-probe\"@0");
    }

    @TestTemplate
    public void writesAndUpdatesVertices(TestContainer container) throws Exception {
        execute("DELETE VERTEX \"person-1\", \"person-2\"");

        Container.ExecResult insert =
                executeBatchJob(container, "/nebulagraph/fake_to_nebulagraph_insert.conf");
        assertEquals(0, insert.getExitCode(), insert.getStderr());

        ResultSet inserted =
                execute(
                        "FETCH PROP ON person \"person-1\" "
                                + "YIELD properties(vertex).name AS name, properties(vertex).age AS age");
        assertEquals("Alice", inserted.rowValues(0).get("name").asString());
        assertEquals(30L, inserted.rowValues(0).get("age").asLong());

        Container.ExecResult update =
                executeBatchJob(container, "/nebulagraph/fake_to_nebulagraph_update.conf");
        assertEquals(0, update.getExitCode(), update.getStderr());

        ResultSet updated =
                execute(
                        "FETCH PROP ON person \"person-1\" "
                                + "YIELD properties(vertex).age AS age");
        assertEquals(31L, updated.rowValues(0).get("age").asLong());
    }

    @TestTemplate
    public void writesDirectedRankedEdgesAndOverwritesOnlyMatchingKey(TestContainer container)
            throws Exception {
        String firstEdge = "\"left\"->\"right\"@4";
        String otherRank = "\"left\"->\"right\"@5";
        String reverse = "\"right\"->\"left\"@4";
        execute("DELETE EDGE follows " + firstEdge + "," + otherRank + "," + reverse);

        Container.ExecResult insert =
                executeBatchJob(container, EDGE_CONFIG, "jobMode=BATCH", "edgeType=follows");
        assertEquals(0, insert.getExitCode(), insert.getStdout() + insert.getStderr());
        assertEdgeStrength(firstEdge, 12);
        assertEdgeStrength(otherRank, 19);
        assertEdgeStrength(reverse, 22);

        Container.ExecResult overwrite =
                executeBatchJob(container, "/nebulagraph/fake_to_nebulagraph_edge_replay.conf");
        assertEquals(0, overwrite.getExitCode(), overwrite.getStdout() + overwrite.getStderr());
        assertEdgeStrength(firstEdge, 31);
        assertEdgeStrength(otherRank, 19);
        assertEdgeStrength(reverse, 22);
    }

    @TestTemplate
    public void reportsMissingEdgeTypeAsJobFailure(TestContainer container) throws Exception {
        Container.ExecResult result =
                executeBatchJob(
                        container, EDGE_CONFIG, "jobMode=BATCH", "edgeType=missing_edge_type");
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains("edges to NebulaGraph edge type 'missing_edge_type'"), output);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "This test inspects the Zeta client diagnostic")
    public void rejectsStreamingEdgeJob(TestContainer container) throws Exception {
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        Container.ExecResult result;
        try (JobSubmission job =
                new JobSubmission(
                        container, EDGE_CONFIG, jobId, "jobMode=STREAMING", "edgeType=follows")) {
            result = job.awaitResult(60);
        }
        String output = result.getStdout() + result.getStderr();
        assertNotEquals(0, result.getExitCode(), output);
        assertTrue(output.contains("NebulaGraph edge writes require BATCH mode"), output);
    }

    @TestTemplate
    @DisabledOnContainer(
            value = {},
            type = {EngineType.FLINK, EngineType.SPARK},
            disabledReason = "This test inspects Zeta job status and checkpoint REST APIs")
    public void vertexStreamingFlushesAtCheckpointAndCancels(TestContainer container)
            throws Exception {
        execute("DELETE VERTEX \"streaming-person\"");
        String jobId = String.valueOf(JobIdGenerator.newJobId());
        JobSubmission job =
                new JobSubmission(
                        container, "/nebulagraph/fake_to_nebulagraph_vertex_streaming.conf", jobId);
        try (job) {
            Awaitility.await()
                    .atMost(90, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                if (job.result.isDone()) {
                                    throw new IllegalStateException(
                                            "Vertex job ended before cancellation.");
                                }
                                assertEquals("RUNNING", container.getJobStatus(jobId));
                                assertTrue(container.getCompletedCheckpointCount(jobId) > 0);
                                ResultSet rows =
                                        execute(
                                                "FETCH PROP ON person \"streaming-person\" "
                                                        + "YIELD properties(vertex).age AS age");
                                assertEquals(1, rows.rowsSize());
                                assertEquals(30L, rows.rowValues(0).get("age").asLong());
                            });
        }
        Container.ExecResult result = job.awaitResult(90);
        assertEquals(0, result.getExitCode(), result.getStdout() + result.getStderr());
        assertEquals("CANCELED", container.getJobStatus(jobId));
    }

    private static Container.ExecResult executeBatchJob(
            TestContainer container, String config, String... variables) throws Exception {
        if (container.identifier().getEngineType() == EngineType.SEATUNNEL) {
            String jobId = String.valueOf(JobIdGenerator.newJobId());
            try (JobSubmission job = new JobSubmission(container, config, jobId, variables)) {
                return job.awaitResult(BATCH_JOB_TIMEOUT.getSeconds());
            }
        }
        // Spark and Flink do not implement job-ID cancellation. The test template tears down
        // their per-invocation containers, including the Spark client-mode driver.
        return assertTimeoutPreemptively(
                BATCH_JOB_TIMEOUT,
                () -> container.executeJob(config, Arrays.asList(variables)),
                () -> container.identifier() + " " + config + " " + Arrays.toString(variables));
    }

    /** Owns the submission and cancellation tasks for one test job. */
    private static final class JobSubmission implements AutoCloseable {
        private final ExecutorService executor =
                Executors.newFixedThreadPool(
                        2,
                        runnable -> {
                            Thread thread = new Thread(runnable, "nebulagraph-e2e-job");
                            thread.setDaemon(true);
                            return thread;
                        });
        private final TestContainer container;
        private final String jobId;
        private final Future<Container.ExecResult> result;

        private JobSubmission(
                TestContainer container, String config, String jobId, String... variables) {
            this.container = container;
            this.jobId = jobId;
            result = executor.submit(() -> container.executeJob(config, jobId, variables));
        }

        private Container.ExecResult awaitResult(long timeoutSeconds) throws Exception {
            return result.get(timeoutSeconds, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            // Shut down even if cancellation or joining fails, preserving that original failure.
            try (AutoCloseable shutdown = this::shutdownExecutor) {
                if (!result.isDone()) {
                    Future<Container.ExecResult> cancel =
                            executor.submit(() -> container.cancelJob(jobId));
                    Container.ExecResult response = cancel.get(30, TimeUnit.SECONDS);
                    assertEquals(0, response.getExitCode(), response.getStderr());
                }
                awaitResult(90);
            }
        }

        private void shutdownExecutor() throws InterruptedException {
            executor.shutdownNow();
            assertTrue(
                    executor.awaitTermination(10, TimeUnit.SECONDS),
                    "NebulaGraph E2E job or cancellation task did not terminate");
        }
    }

    private void assertEdgeStrength(String key, long strength) throws Exception {
        ResultSet result =
                execute(
                        "FETCH PROP ON follows "
                                + key
                                + " YIELD properties(edge).strength AS strength");
        assertEquals(1, result.rowsSize(), key);
        assertEquals(strength, result.rowValues(0).get("strength").asLong(), key);
    }

    @AfterAll
    @Override
    public void tearDown() {
        if (adminSession != null) {
            adminSession.release();
        }
        if (adminPool != null) {
            adminPool.close();
        }
        if (graphd != null) {
            graphd.stop();
        }
        if (storaged != null) {
            storaged.stop();
        }
        if (metad != null) {
            metad.stop();
        }
    }

    private ResultSet execute(String statement) {
        try {
            ResultSet result = adminSession.execute(statement);
            if (!result.isSucceeded()) {
                throw new IllegalStateException(
                        "NebulaGraph command failed: " + result.getErrorMessage());
            }
            return result;
        } catch (Exception e) {
            throw new IllegalStateException("Unable to execute NebulaGraph command.", e);
        }
    }

    private boolean succeeds(String statement) {
        try {
            return adminSession.execute(statement).isSucceeded();
        } catch (Exception e) {
            return false;
        }
    }
}
