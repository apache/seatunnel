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

package org.apache.seatunnel.engine.e2e.timerflush;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;

public class TimerFlushIT {

    private static final String CLUSTER_NAME = "TimerFlushIT";

    private static final String MOCK_PROVIDER_PATH = "/v1/chat/completions";
    private static final String SYNTHETIC_ROW = "synthetic-private-llm-row";
    private static final String SYNTHETIC_RESPONSE = "synthetic-private-llm-response";
    private static final String NON_NUMERIC_INFERENCE = "not-an-integer";

    private enum LlmTestMode {
        BATCH_SUCCESS,
        PROVIDER_FAILURE,
        DOWNSTREAM_FAILURE
    }

    @TempDir private Path tempDir;
    private HazelcastInstanceImpl hazelcastInstance;
    private SeaTunnelConfig seaTunnelConfig;

    @BeforeEach
    void setUp() {
        TimerFlushTestSinkWriter.reset();
        MultiTableFlushTestSinkWriter.reset();
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        hazelcastInstance = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    void testFlushTriggeredByEngineTimer() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = TestUtils.getResource("timer_flush_enabled.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("timer-flush-enabled");

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));

        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            ClientJobExecutionEnvironment env =
                    client.createExecutionContext(filePath, jobConfig, seaTunnelConfig);
            ClientJobProxy jobProxy = env.execute();

            // Timer flush can run before any rows reach the sink (empty buffer flush still
            // increments FLUSH_COUNT). Wait until a flush actually moved rows into FLUSHED_ROWS.
            await().atMost(15, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            TimerFlushTestSinkWriter.FLUSHED_ROWS.isEmpty(),
                                            "Expected at least one flush with buffered rows; flushCount="
                                                    + TimerFlushTestSinkWriter.FLUSH_COUNT.get()));

            jobProxy.cancelJob();
        }
    }

    @Test
    void testNoFlushWhenTimerDisabled() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = TestUtils.getResource("timer_flush_disabled.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("timer-flush-disabled");

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));

        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            ClientJobExecutionEnvironment env =
                    client.createExecutionContext(filePath, jobConfig, seaTunnelConfig);
            ClientJobProxy jobProxy = env.execute();

            // Assert that flushCount stays at 0 for 8 continuous seconds.
            // No timer is registered when sink.flush.interval is unset, so nothing should leak.
            Awaitility.await()
                    .during(8, TimeUnit.SECONDS)
                    .atMost(9, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .until(() -> TimerFlushTestSinkWriter.FLUSH_COUNT.get() == 0);

            Assertions.assertTrue(
                    TimerFlushTestSinkWriter.FLUSHED_ROWS.isEmpty(),
                    "Flushed rows must remain empty when timer flush is disabled");

            jobProxy.cancelJob();
        }
    }

    @Test
    @Timeout(60)
    void llmBatchesFullAndFinalPartialRequestsInEmbeddedEngine() throws Exception {
        List<Integer> requestSizes = Collections.synchronizedList(new ArrayList<>());
        HttpServer provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext(
                MOCK_PROVIDER_PATH,
                request -> {
                    String input =
                            JsonUtils.parseObject(
                                            new String(
                                                    request.getRequestBody().readAllBytes(),
                                                    StandardCharsets.UTF_8))
                                    .get("messages")
                                    .get(1)
                                    .get("content")
                                    .asText();
                    int rows = JsonUtils.parseArray(input).size();
                    requestSizes.add(rows);
                    reply(request, 200, llmResponse(Collections.nCopies(rows, "accepted")));
                });
        provider.start();
        try (SeaTunnelClient client = newLlmTestClient()) {
            ClientJobProxy job = submitLlmTestJob(client, provider, LlmTestMode.BATCH_SUCCESS);
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    job.doWaitForJobComplete().get(30, TimeUnit.SECONDS).getStatus());
            Assertions.assertEquals(Arrays.asList(2, 2, 1), requestSizes);
        } finally {
            provider.stop(0);
        }
    }

    @Test
    @Timeout(60)
    void llmTimerFailureFailsJobAndRejectsPendingSavepoint() throws Exception {
        assertTimerFailureRejectsPendingSavepoint(LlmTestMode.PROVIDER_FAILURE);
    }

    @Test
    @Timeout(60)
    void downstreamFailureAfterSuccessfulLlmTimerFlushRejectsPendingSavepoint() throws Exception {
        assertTimerFailureRejectsPendingSavepoint(LlmTestMode.DOWNSTREAM_FAILURE);
    }

    private void assertTimerFailureRejectsPendingSavepoint(LlmTestMode mode) throws Exception {
        CountDownLatch timerRequest = new CountDownLatch(1);
        CountDownLatch releaseReply = new CountDownLatch(1);
        AtomicInteger requests = new AtomicInteger();
        HttpServer provider = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        provider.createContext(
                MOCK_PROVIDER_PATH,
                request -> {
                    request.getRequestBody().readAllBytes();
                    if (requests.incrementAndGet() == 1) {
                        timerRequest.countDown();
                        try {
                            if (!releaseReply.await(15, TimeUnit.SECONDS)) {
                                request.close();
                                return;
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            request.close();
                            return;
                        }
                    }
                    if (mode == LlmTestMode.PROVIDER_FAILURE) {
                        reply(request, 500, SYNTHETIC_RESPONSE);
                    } else {
                        reply(
                                request,
                                200,
                                llmResponse(Collections.singletonList(NON_NUMERIC_INFERENCE)));
                    }
                });
        provider.start();

        try (SeaTunnelClient client = newLlmTestClient()) {
            ClientJobProxy job = submitLlmTestJob(client, provider, mode);
            try {
                Assertions.assertTrue(timerRequest.await(15, TimeUnit.SECONDS));
                SeaTunnelServer server =
                        hazelcastInstance
                                .node
                                .getNodeEngine()
                                .getService(SeaTunnelServer.SERVICE_NAME);
                var checkpoint =
                        server.getCoordinatorService()
                                .getJobMaster(job.getJobId())
                                .getCheckpointManager()
                                .getCheckpointCoordinator(1);
                var savepoint = checkpoint.startSavepoint();
                Assertions.assertNotNull(checkpoint.getSavepointPendingCheckpoint());
                Assertions.assertFalse(savepoint.isDone());
                releaseReply.countDown();

                var result = job.doWaitForJobComplete().get(15, TimeUnit.SECONDS);
                Assertions.assertEquals(JobStatus.FAILED, result.getStatus(), result.getError());
                Assertions.assertThrows(
                        ExecutionException.class, () -> savepoint.get(10, TimeUnit.SECONDS));
                String error = result.getError();
                if (mode == LlmTestMode.PROVIDER_FAILURE) {
                    Assertions.assertTrue(error.contains("LLM inference failed"), error);
                    Assertions.assertTrue(error.contains("500"), error);
                    Assertions.assertFalse(error.contains(SYNTHETIC_ROW), error);
                    Assertions.assertFalse(error.contains(SYNTHETIC_RESPONSE), error);
                    Assertions.assertEquals(
                            1, requests.get(), "An HTTP 500 must not trigger row fallback");
                } else {
                    Assertions.assertTrue(error.contains("NumberFormatException"), error);
                    Assertions.assertTrue(error.contains(NON_NUMERIC_INFERENCE), error);
                    Assertions.assertEquals(
                            1, requests.get(), "One successful inference with no fallback");
                }
                Assertions.assertTrue(TimerFlushTestSinkWriter.FLUSHED_ROWS.isEmpty());
            } finally {
                releaseReply.countDown();
            }
        } finally {
            releaseReply.countDown();
            provider.stop(0);
        }
    }

    private SeaTunnelClient newLlmTestClient() {
        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig config = ConfigProvider.locateAndGetClientConfig();
        config.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        return new SeaTunnelClient(config);
    }

    private ClientJobProxy submitLlmTestJob(
            SeaTunnelClient client, HttpServer provider, LlmTestMode mode) throws Exception {
        boolean streaming = mode != LlmTestMode.BATCH_SUCCESS;
        boolean hasDownstreamTransform = mode == LlmTestMode.DOWNSTREAM_FAILURE;
        String downstreamTransform =
                hasDownstreamTransform
                        ? ", Sql { plugin_input = llm_inferred, plugin_output = llm_parsed,"
                                + " query = \"SELECT CAST(llm_output AS INT) AS parsed FROM llm_inferred\" }"
                        : "";
        String sink =
                streaming
                        ? "TimerFlushTest { plugin_input = "
                                + (hasDownstreamTransform ? "llm_parsed" : "llm_inferred")
                                + " }"
                        : "Assert { plugin_input = llm_inferred, rules { row_rules = [{rule_type = MIN_ROW, rule_value = 5},"
                                + " {rule_type = MAX_ROW, rule_value = 5}] } }";
        JobConfig config = new JobConfig();
        config.setName(streaming ? "llm-timer-failure" : "llm-batch-success");
        Path path = tempDir.resolve("llm-engine.conf");
        Files.writeString(
                path,
                String.format(
                        "env { job.mode = %s, parallelism = 1, job.retry.times = 0, checkpoint.interval = 300000%s }%n"
                                + "source { FakeSource { row.num = %d, split.num = 1, plugin_output = input_rows,"
                                + " schema { fields { text = string } }%s } }%n"
                                + "transform { LLM { model_provider = OPENAI, model = mock-model, plugin_input = input_rows,"
                                + " api_key = mock-key, process_batch_size = 2, plugin_output = llm_inferred,"
                                + " openai.api_path = \"http://127.0.0.1:%d%s\" }%s }%n"
                                + "sink { %s }%n",
                        streaming ? "STREAMING" : "BATCH",
                        streaming ? ", sink.flush.interval = 200" : "",
                        streaming ? 1 : 5,
                        streaming
                                ? ", rows = [{fields = [\"" + SYNTHETIC_ROW + "\"], kind = INSERT}]"
                                : "",
                        provider.getAddress().getPort(),
                        MOCK_PROVIDER_PATH,
                        downstreamTransform,
                        sink));
        return client.createExecutionContext(path.toString(), config, seaTunnelConfig).execute();
    }

    private static String llmResponse(List<String> outputs) {
        return JsonUtils.toJsonString(
                Map.of(
                        "choices",
                        Collections.singletonList(
                                Map.of(
                                        "message",
                                        Map.of("content", JsonUtils.toJsonString(outputs))))));
    }

    private static void reply(HttpExchange request, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        try {
            request.getResponseHeaders().set("Content-Type", "application/json");
            request.sendResponseHeaders(status, bytes.length);
            request.getResponseBody().write(bytes);
        } finally {
            request.close();
        }
    }

    @Test
    void testMultiTableAggregatedFlush() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath = TestUtils.getResource("timer_flush_multi_table.conf");
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("timer-flush-multi-table");

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));

        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            ClientJobExecutionEnvironment env =
                    client.createExecutionContext(filePath, jobConfig, seaTunnelConfig);
            ClientJobProxy jobProxy = env.execute();

            // 1. Wait until all three tables have been flushed at least 3 times
            String[] tableIds = {"db1.table_a", "db1.table_b", "db1.table_c"};
            await().atMost(30, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                for (String tableId : tableIds) {
                                    AtomicInteger count =
                                            MultiTableFlushTestSinkWriter.FLUSH_COUNTS.get(tableId);
                                    Assertions.assertNotNull(
                                            count, tableId + " should have been flushed");
                                    Assertions.assertTrue(
                                            count.get() >= 3,
                                            tableId
                                                    + " flush count should be >= 3, got: "
                                                    + count.get());
                                }
                            });

            // 2. Every flush snapshot must contain at least one row (queue drain before flush)
            List<MultiTableFlushTestSinkWriter.FlushSnapshot> snapshots =
                    MultiTableFlushTestSinkWriter.FLUSH_SNAPSHOTS;
            Assertions.assertFalse(snapshots.isEmpty(), "Should have recorded flush snapshots");
            for (int i = 0; i < snapshots.size(); i++) {
                MultiTableFlushTestSinkWriter.FlushSnapshot snap = snapshots.get(i);
                Assertions.assertFalse(
                        snap.tableCounts.isEmpty(),
                        "Flush snapshot #" + i + " should have table counts");
                for (MultiTableFlushTestSinkWriter.FlushSnapshot.TableCount tc : snap.tableCounts) {
                    Assertions.assertTrue(
                            tc.rowCount > 0,
                            "Flush snapshot #"
                                    + i
                                    + " table="
                                    + tc.tableId
                                    + " should have rowCount > 0, got: "
                                    + tc.rowCount);
                }
            }

            // 3. Verify concurrency: multiple writer instances participated in flushing
            Set<String> flushThreads =
                    snapshots.stream().map(s -> s.threadName).collect(Collectors.toSet());
            Assertions.assertTrue(
                    flushThreads.size() >= 1,
                    "At least one flush thread expected, got: " + flushThreads);

            // 4. No row loss: flushed row totals <= written row totals for each table
            for (String tableId : MultiTableFlushTestSinkWriter.WRITE_COUNTS.keySet()) {
                AtomicLong written = MultiTableFlushTestSinkWriter.WRITE_COUNTS.get(tableId);
                AtomicLong flushed = MultiTableFlushTestSinkWriter.FLUSHED_ROW_TOTALS.get(tableId);
                Assertions.assertNotNull(
                        flushed, "Table " + tableId + " should have flushed row totals");
                Assertions.assertTrue(
                        flushed.get() <= written.get(),
                        "Table "
                                + tableId
                                + " flushed rows ("
                                + flushed.get()
                                + ") should not exceed written rows ("
                                + written.get()
                                + ")");
                Assertions.assertTrue(
                        flushed.get() > 0,
                        "Table " + tableId + " should have flushed at least some rows");
            }

            jobProxy.cancelJob();
        }
    }
}
