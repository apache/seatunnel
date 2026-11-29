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

package org.apache.seatunnel.engine.e2e;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.checkpointpacing.CheckpointBarrierRecorder;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * E2E guard for the {@code checkpoint.min-pause} pacing gate of the Zeta checkpoint scheduler.
 *
 * <p>{@link
 * org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator#tryTriggerPendingCheckpoint}
 * admits a periodic checkpoint only when both the configured interval and the minimum pause since
 * the previous <em>completed</em> checkpoint have elapsed; otherwise it re-schedules the trigger
 * for the remaining delay. The pacing is an operator-visible storage-protection knob: it bounds how
 * often a pipeline may write a checkpoint regardless of how fast the interval is configured.
 *
 * <p>The boundary exercised here is a checkpoint interval (200ms) far below the minimum pause
 * (2500ms). With the gate in place the coordinator admits roughly one checkpoint per minimum-pause
 * period. If the gate is hoisted, dropped or evaluated against the trigger timestamp instead of the
 * completion timestamp, every checkpoint still succeeds and the job still reports RUNNING, so the
 * only observable difference is a checkpoint storm: roughly 12 checkpoints per second instead of
 * one per 2.5 seconds, i.e. an unbounded write amplification on the checkpoint storage that no
 * existing E2E detects (the checkpoint-count tests only require "at least N checkpoints").
 *
 * <p>The oracle is the sink task itself: the test-only sink records the arrival time of every
 * checkpoint barrier, and the coordinator cannot complete a checkpoint before its barrier reached
 * the task. Consecutive arrival gaps therefore measure the pacing window end to end, across the
 * real coordinator, barrier dispatch and storage path, rather than trusting an internal counter.
 * The fixtures are a plain {@code FakeSource} and a test-only file sink; no transform, SQL,
 * connector or format behavior is exercised.
 */
@Slf4j
public class CheckpointMinPausePacingIT {

    private static final String TEMPLATE_CONF =
            "stream_fake_to_checkpoint_pacing_probe_template.conf";

    private static final String DYNAMIC_PROBE_KEY = "dynamic_probe_key";

    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Must match {@code checkpoint.interval} in the template. */
    private static final long CHECKPOINT_INTERVAL_MS = 200L;

    /** Must match {@code checkpoint.min-pause} in the template. */
    private static final long MIN_PAUSE_MS = 2500L;

    /**
     * Tolerance for barrier travel, ACK and storage latency between the completion timestamp the
     * coordinator compares against and the arrival timestamp recorded by the sink. It is well below
     * the minimum pause, so a lost pacing gate (arrival gaps near the 200ms interval) still fails
     * loudly.
     */
    private static final long PACING_TOLERANCE_MS = 600L;

    /** Number of barrier arrivals needed to measure several consecutive pacing windows. */
    private static final int CHECKPOINTS_TO_OBSERVE = 6;

    private static final long OBSERVE_TIMEOUT_SECONDS = 120;

    private SeaTunnelConfig config;

    private HazelcastInstanceImpl node;

    private SeaTunnelClient engineClient;

    private ClientJobProxy jobProxy;

    private String probeKey;

    @BeforeEach
    public void startNode() {
        String testClusterName = TestUtils.getClusterName("CheckpointMinPausePacingIT");
        probeKey = "checkpoint-pacing-" + System.nanoTime();

        config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(testClusterName);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
        node = SeaTunnelServerStarter.createHazelcastInstance(config);
    }

    @AfterEach
    public void stopNode() {
        try {
            if (jobProxy != null) {
                JobStatus status = jobProxy.getJobStatus();
                if (status != null && !status.isEndState()) {
                    jobProxy.cancelJob();
                }
            }
        } catch (Exception e) {
            log.warn("Failed to cancel the streaming job during teardown", e);
        }
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
        if (probeKey != null) {
            CheckpointBarrierRecorder.clear(probeKey);
        }
    }

    @Test
    public void testPeriodicCheckpointsArePacedByMinPause() throws Exception {
        String testCaseName = "testPeriodicCheckpointsArePacedByMinPause";
        String outputDir =
                System.getProperty("user.dir")
                        + File.separator
                        + "target"
                        + File.separator
                        + "checkpoint-min-pause"
                        + File.separator
                        + testCaseName
                        + "-"
                        + System.nanoTime();
        Files.createDirectories(Paths.get(outputDir));
        String confPath = createTestConf(testCaseName, probeKey, outputDir);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(testCaseName);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(node.getConfig().getClusterName());
        engineClient = new SeaTunnelClient(clientConfig);

        Common.setDeployMode(DeployMode.CLUSTER);
        ClientJobExecutionEnvironment jobExecutionEnv =
                engineClient.createExecutionContext(confPath, jobConfig, config);
        jobProxy = jobExecutionEnv.execute();
        long jobId = jobProxy.getJobId();

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus()));

        // Wait until the sink observed enough barriers to measure several pacing windows. A broken
        // pacing gate makes this happen much faster, and the gap assertions below then fail.
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        CheckpointBarrierRecorder.size(probeKey)
                                                >= CHECKPOINTS_TO_OBSERVE,
                                        "only "
                                                + CheckpointBarrierRecorder.size(probeKey)
                                                + " checkpoint barriers reached the sink, expected at least "
                                                + CHECKPOINTS_TO_OBSERVE));

        List<long[]> records = CheckpointBarrierRecorder.records(probeKey);
        log.info(
                "Job {}: {} checkpoint barriers reached the sink within the pacing measurement"
                        + " window: {}",
                jobId,
                records.size(),
                records.stream().map(record -> record[0] + "@" + record[1]).toArray());

        Assertions.assertEquals(
                JobStatus.RUNNING,
                jobProxy.getJobStatus(),
                "the job must stay RUNNING while the pacing window is measured");
        Assertions.assertTrue(
                FileUtils.getFileLineNumberFromDir(outputDir) > 0,
                "the fixture must have consumed rows while the pacing window was measured");

        // Every checkpoint admitted by the coordinator completed, so the ids are consecutive and
        // strictly increasing. A gap here would mean a checkpoint was lost, which would make the
        // arrival-gap measurement below meaningless.
        for (int i = 1; i < records.size(); i++) {
            Assertions.assertEquals(
                    records.get(i - 1)[0] + 1,
                    records.get(i)[0],
                    "checkpoint ids must be consecutive: " + describe(records));
        }

        // Core contract: no two consecutive periodic checkpoints may be admitted closer than
        // min-pause after the previous one completed. The arrival gap is slightly larger than
        // min-pause because the completion timestamp is taken after the barrier arrived here, so a
        // lower bound of min-pause minus the tolerance is the exact assertion that the gate held.
        long minimumAllowedGap = MIN_PAUSE_MS - PACING_TOLERANCE_MS;
        for (int i = 1; i < records.size(); i++) {
            long gap = records.get(i)[1] - records.get(i - 1)[1];
            Assertions.assertTrue(
                    gap >= minimumAllowedGap,
                    String.format(
                            "checkpoint %d was admitted only %dms after checkpoint %d, but"
                                    + " checkpoint.min-pause is %dms (allowed gap >= %dms);"
                                    + " observations: %s",
                            records.get(i)[0],
                            gap,
                            records.get(i - 1)[0],
                            MIN_PAUSE_MS,
                            minimumAllowedGap,
                            describe(records)));
        }

        // The gate must also be what paces the job, not the configured interval: the observed gaps
        // have to be far above the interval and grow with min-pause, otherwise this test would pass
        // on a scheduler that simply fires every `checkpoint.interval` and happens to be slow.
        long firstArrival = records.get(0)[1];
        long lastArrival = records.get(records.size() - 1)[1];
        double averageGap = (double) (lastArrival - firstArrival) / (records.size() - 1);
        Assertions.assertTrue(
                averageGap >= MIN_PAUSE_MS - PACING_TOLERANCE_MS,
                String.format(
                        "average checkpoint spacing %.0fms is below checkpoint.min-pause %dms;"
                                + " observations: %s",
                        averageGap, MIN_PAUSE_MS, describe(records)));
        Assertions.assertTrue(
                averageGap >= CHECKPOINT_INTERVAL_MS * 5,
                String.format(
                        "average checkpoint spacing %.0fms is too close to checkpoint.interval"
                                + " %dms, the min-pause gate did not pace the job: %s",
                        averageGap, CHECKPOINT_INTERVAL_MS, describe(records)));

        // A paced scheduler must not starve checkpointing either: the recorded window already
        // proves progress, but the job must still be RUNNING and checkpointing when we stop it.
        Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus());
        jobProxy.cancelJob();
        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, jobProxy.waitForJobComplete()));
    }

    private static String createTestConf(String testCaseName, String probeKey, String outputDir)
            throws Exception {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_PROBE_KEY, probeKey);
        valueMap.put(DYNAMIC_OUTPUT_PATH, outputDir);
        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + System.nanoTime()
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    private static String describe(List<long[]> records) {
        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < records.size(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            builder.append("id=")
                    .append(records.get(i)[0])
                    .append(" at ")
                    .append(records.get(i)[1]);
        }
        return builder.append(']').toString();
    }
}
