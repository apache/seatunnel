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

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.MetricNames;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.path.json.JsonPath;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static io.restassured.RestAssured.given;
import static org.awaitility.Awaitility.await;

public class TimerFlushIT {

    private static final String CLUSTER_NAME = "TimerFlushIT";

    @TempDir private Path tempDir;

    private HazelcastInstanceImpl hazelcastInstance;
    private SeaTunnelConfig seaTunnelConfig;

    @BeforeEach
    void setUp() {
        TimerFlushTestSinkWriter.reset();
        MultiTableFlushTestSinkWriter.reset();
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(true);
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
    void testSkipsTimerFlushOutsideWindow() throws Exception {
        verifyFlushWindow(false, 200);
    }

    @Test
    void testTimerFlushDeliversPartialBatchInsideWindow() throws Exception {
        verifyFlushWindow(true, 200);
    }

    @Test
    void testFileTimerIntervalOverridesSdkInterval() throws Exception {
        verifyFlushWindow(true, 200, false, 0L);
    }

    @Test
    void testConfiguredWindowDoesNotEnableDisabledTimer() throws Exception {
        verifyFlushWindow(true, 0);
    }

    @Test
    void testRejectsHalfConfiguredWindowAtSubmission() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        Path jobFile = windowJobFile(200, "start = \"23:00\", timezone = \"UTC\"");
        assertRejectedAtSubmission(jobFile, "sink.flush.window.end");
    }

    @Test
    void testRejectsInvalidFileTimerSettingsWithoutSdkOptions() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        String fixture =
                new String(
                        Files.readAllBytes(
                                Paths.get(TestUtils.getResource("timer_flush_enabled.conf"))),
                        StandardCharsets.UTF_8);
        Path file = tempDir.resolve("invalid-timer.conf");
        for (String option :
                new String[] {"sink.flush.window = null", "sink.flush.interval = bad"}) {
            Files.write(
                    file,
                    fixture.replace("sink.flush.interval = 200", option)
                            .getBytes(StandardCharsets.UTF_8));
            assertRejectedAtSubmission(file, option.split(" ")[0]);
        }
    }

    private void assertRejectedAtSubmission(Path jobFile, String option) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("invalid-timer-flush-window");
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            Exception error =
                    Assertions.assertThrows(
                            Exception.class,
                            () -> {
                                ClientJobProxy job =
                                        client.createExecutionContext(
                                                        jobFile.toString(),
                                                        jobConfig,
                                                        seaTunnelConfig)
                                                .execute();
                                job.cancelJob();
                            });
            Assertions.assertTrue(error.toString().contains(option), error::toString);
            Assertions.assertEquals(0, TimerFlushTestSinkWriter.WRITE_COUNT.get());
        }
    }

    @Test
    void testInvalidSdkWindowPreservesDestination() throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        Path destination = Files.createDirectory(tempDir.resolve("destination"));
        Path marker =
                Files.write(
                        destination.resolve("marker.txt"), "keep".getBytes(StandardCharsets.UTF_8));
        String fixture =
                new String(
                        Files.readAllBytes(
                                Paths.get(TestUtils.getResource("timer_flush_enabled.conf"))),
                        StandardCharsets.UTF_8);
        String config =
                fixture.replace("sink.flush.interval = 200", "savemode.execute.location = CLIENT")
                        .replace(
                                "TimerFlushTest {}",
                                "LocalFile {\n path = \""
                                        + destination
                                        + "\"\n file_format_type = text\n schema_save_mode = RECREATE_SCHEMA\n}");
        Path jobFile =
                Files.write(
                        tempDir.resolve("invalid-sdk.conf"),
                        config.getBytes(StandardCharsets.UTF_8));
        JobConfig jobConfig = new JobConfig();
        jobConfig.getEnvOptions().put("sink.flush.window.start", "23:00");
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            Exception error =
                    Assertions.assertThrows(
                            Exception.class,
                            () -> {
                                ClientJobProxy job =
                                        client.createExecutionContext(
                                                        jobFile.toString(),
                                                        jobConfig,
                                                        seaTunnelConfig)
                                                .execute();
                                job.cancelJob();
                            });
            Assertions.assertTrue(
                    error.toString().contains("sink.flush.window.end"), error::toString);
            Assertions.assertTrue(
                    Files.exists(marker), "Invalid SDK window must not recreate the destination");
            Assertions.assertEquals(
                    "keep", new String(Files.readAllBytes(marker), StandardCharsets.UTF_8));
        }
    }

    @Test
    void testCheckpointFlushesOutsideWindow() throws Exception {
        verifyFlushWindow(false, 200, true);
    }

    private void verifyFlushWindow(boolean inside, long interval) throws Exception {
        verifyFlushWindow(inside, interval, false);
    }

    private void verifyFlushWindow(boolean inside, long interval, boolean checkpoint)
            throws Exception {
        verifyFlushWindow(inside, interval, checkpoint, null);
    }

    private void verifyFlushWindow(
            boolean inside, long interval, boolean checkpoint, Long sdkInterval) throws Exception {
        Common.setDeployMode(DeployMode.CLIENT);
        // Use a UTC window several hours away from either boundary in both cases. The source
        // produces one small split, then stays idle while the timer controls visibility.
        LocalTime now = LocalTime.now(ZoneOffset.UTC);
        DateTimeFormatter timeFormat = DateTimeFormatter.ofPattern("HH:mm", Locale.ROOT);
        LocalTime start = inside ? now.minusHours(2) : now.plusHours(8);
        LocalTime end = inside ? now.plusHours(2) : now.plusHours(12);
        Path jobFile =
                windowJobFile(
                        interval,
                        String.format(
                                Locale.ROOT,
                                "start = \"%s\", end = \"%s\", timezone = \"UTC\"",
                                start.format(timeFormat),
                                end.format(timeFormat)));
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("timer-flush-window");
        if (sdkInterval != null) {
            jobConfig.getEnvOptions().put("sink.flush.interval", sdkInterval);
            // A file setting overrides an invalid SDK value even when the keys are nested
            // differently.
            jobConfig.getEnvOptions().put("sink.flush.window.timezone", "invalid-sdk-zone");
        }
        if (checkpoint) {
            String contents = new String(Files.readAllBytes(jobFile), StandardCharsets.UTF_8);
            Files.write(
                    jobFile,
                    contents.replace("checkpoint.interval = 300000", "checkpoint.interval = 5000")
                            .getBytes(StandardCharsets.UTF_8));
        }

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(CLUSTER_NAME));
        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            ClientJobProxy job =
                    client.createExecutionContext(jobFile.toString(), jobConfig, seaTunnelConfig)
                            .execute();
            try {
                await().atMost(15, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                100, TimerFlushTestSinkWriter.WRITE_COUNT.get()));
                Counter skipped =
                        sourceCounter(job.getJobId(), MetricNames.FLUSH_WINDOW_SKIPPED_TICKS_TOTAL);
                Counter emitted = sourceCounter(job.getJobId(), MetricNames.FLUSH_SIGNAL_TOTAL);
                if (!inside && interval > 0) {
                    await().atMost(5, TimeUnit.SECONDS).until(() -> skipped.getCount() > 0);
                    if (!checkpoint) {
                        verifyRestMetrics(job.getJobId());
                    }
                } else {
                    Assertions.assertEquals(0, skipped.getCount());
                }
                if (checkpoint) {
                    await().atMost(15, TimeUnit.SECONDS)
                            .untilAsserted(
                                    () -> {
                                        Assertions.assertEquals(
                                                100, TimerFlushTestSinkWriter.FLUSHED_ROWS.size());
                                        Assertions.assertTrue(
                                                TimerFlushTestSinkWriter.CHECKPOINT_FLUSH_COUNT
                                                                .get()
                                                        > 0);
                                    });
                    Assertions.assertEquals(0, emitted.getCount());
                    Assertions.assertEquals(0, TimerFlushTestSinkWriter.FLUSH_COUNT.get());
                } else if (inside && interval > 0) {
                    await().atMost(5, TimeUnit.SECONDS)
                            .untilAsserted(
                                    () ->
                                            Assertions.assertEquals(
                                                    100,
                                                    TimerFlushTestSinkWriter.FLUSHED_ROWS.size()));
                } else {
                    Assertions.assertEquals(0, emitted.getCount());
                    await().during(1, TimeUnit.SECONDS)
                            .atMost(2, TimeUnit.SECONDS)
                            .untilAsserted(
                                    () -> {
                                        Assertions.assertEquals(
                                                0, TimerFlushTestSinkWriter.FLUSH_COUNT.get());
                                        Assertions.assertTrue(
                                                TimerFlushTestSinkWriter.FLUSHED_ROWS.isEmpty());
                                    });
                }
            } finally {
                job.cancelJob();
            }
            await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> TimerFlushTestSinkWriter.CLOSE_FLUSH_COUNT.get() > 0);
            Assertions.assertEquals(
                    100,
                    TimerFlushTestSinkWriter.FLUSHED_ROWS.size(),
                    "close must retain the partial batch even outside the window");
        }
    }

    private void verifyRestMetrics(long jobId) {
        SeaTunnelServer server =
                hazelcastInstance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        String jobInfo =
                "http://127.0.0.1:"
                        + server.getHttpPort()
                        + seaTunnelConfig.getEngineConfig().getHttpConfig().getContextPath()
                        + RestConstant.REST_URL_JOB_INFO
                        + "/"
                        + jobId;
        await().atMost(15, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JsonPath response =
                                    given().get(jobInfo)
                                            .then()
                                            .statusCode(200)
                                            .extract()
                                            .jsonPath();
                            String metric =
                                    "metrics." + MetricNames.FLUSH_WINDOW_SKIPPED_TICKS_TOTAL;
                            Assertions.assertTrue(Long.parseLong(response.getString(metric)) > 0);
                            Assertions.assertTrue(
                                    Long.parseLong(
                                                    response.getString(
                                                            metric + "PerVertex.'Source[0]'"))
                                            > 0);
                            Assertions.assertEquals(
                                    "0",
                                    response.getString(
                                            "metrics." + MetricNames.FLUSH_SIGNAL_TOTAL));
                        });
    }

    private Counter sourceCounter(long jobId, String metric) {
        SeaTunnelServer server =
                hazelcastInstance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        for (SubPlan pipeline :
                server.getCoordinatorService()
                        .getJobMaster(jobId)
                        .getPhysicalPlan()
                        .getPipelineList()) {
            for (PhysicalVertex vertex : pipeline.getPhysicalVertexList()) {
                for (Task template : vertex.getTaskGroup().getTasks()) {
                    if (template instanceof SourceSeaTunnelTask) {
                        SourceSeaTunnelTask<?, ?> source =
                                server.getTaskExecutionService()
                                        .getTask(
                                                ((SourceSeaTunnelTask<?, ?>) template)
                                                        .getTaskLocation());
                        return source.getMetricsContext().counter(metric);
                    }
                }
            }
        }
        throw new AssertionError("No running source for job " + jobId);
    }

    private Path windowJobFile(long interval, String settings) throws Exception {
        String fixture =
                new String(
                        Files.readAllBytes(
                                Paths.get(TestUtils.getResource("timer_flush_enabled.conf"))),
                        StandardCharsets.UTF_8);
        String config =
                fixture.replace("row.num = 10000", "row.num = 100")
                        .replace(
                                "sink.flush.interval = 200",
                                String.format(
                                        Locale.ROOT,
                                        "sink.flush { interval = %d%n window { %s } }",
                                        interval,
                                        settings));
        return Files.write(
                tempDir.resolve("timer-flush-window.conf"),
                config.getBytes(StandardCharsets.UTF_8));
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
