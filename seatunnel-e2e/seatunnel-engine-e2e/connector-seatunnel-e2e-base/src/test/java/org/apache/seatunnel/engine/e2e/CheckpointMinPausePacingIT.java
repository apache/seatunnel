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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.e2e.checkpointpacing.CheckpointBarrierRecorder;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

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
 * only observable difference is a checkpoint storm: up to about five checkpoints per second (the
 * 200ms interval, before other delays) instead of one per 2.5 seconds, i.e. an unbounded write
 * amplification on the checkpoint storage that no existing E2E detects (the checkpoint-count tests
 * only require "at least N checkpoints").
 *
 * <p>The oracle is the pair of engine timestamps of a {@code CompletedCheckpoint}, read back from
 * the checkpoint monitor history: the trigger timestamp the coordinator stamped when it admitted
 * checkpoint N+1, minus the completed timestamp it stamped when checkpoint N's last task
 * acknowledged it. That is exactly the pair {@code tryTriggerPendingCheckpoint} compares, so a gate
 * anchored on the previous trigger instead of the previous completion is detected. The test-only
 * sink deliberately holds every real {@code snapshotState} for {@link #SNAPSHOT_HOLD_MS}, because
 * the completion timestamp is stamped on the final ACK: the hold makes the completion observably
 * later than the trigger (by more than {@link #PACING_TOLERANCE_MS}), so the completion anchor
 * cannot be confused with the trigger anchor by an arrival-gap measurement. Barrier arrivals are
 * still recorded to prove the job keeps checkpointing, that the observed ids are consecutive, and
 * that every observed sample actually completed before the job is cancelled. The fixtures are a
 * plain {@code FakeSource} and a test-only file sink; no transform, SQL, connector or format
 * behavior is exercised.
 */
@Slf4j
public class CheckpointMinPausePacingIT {

    private static final String TEMPLATE_CONF =
            "stream_fake_to_checkpoint_pacing_probe_template.conf";

    private static final String DYNAMIC_PROBE_KEY = "dynamic_probe_key";

    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    private static final String DYNAMIC_SNAPSHOT_HOLD_MILLIS = "dynamic_snapshot_hold_millis";

    /** Must match {@code checkpoint.interval} in the template. */
    private static final long CHECKPOINT_INTERVAL_MS = 200L;

    /** Must match {@code checkpoint.min-pause} in the template. */
    private static final long MIN_PAUSE_MS = 2500L;

    /**
     * Tolerance for scheduling jitter and clock granularity between the trigger and completed
     * timestamps the coordinator itself compares. It is well below the minimum pause, so a lost
     * pacing gate (a checkpoint admitted close to the previous completion) still fails loudly.
     */
    private static final long PACING_TOLERANCE_MS = 600L;

    /**
     * Deliberate hold of every real {@code snapshotState}, configured through {@code
     * snapshot_hold_millis} in the template. It must exceed {@link #PACING_TOLERANCE_MS} so a
     * completion is clearly later than its trigger, and it must stay far below {@code
     * checkpoint.timeout}. Without the hold, "triggered at T, completed at T+small" and "completed
     * at T, triggered at T+2500" would look the same to an arrival-gap oracle within the tolerance.
     */
    private static final long SNAPSHOT_HOLD_MS = 1500L;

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

        // The pacing gate compares against the completed timestamp, which the coordinator stamps
        // on the final task ACK, i.e. after the sink's deliberately held snapshotState returned.
        // Wait until the engine's own completed checkpoint monitor reports every checkpoint the
        // sink observed, so the samples compared below really completed before the job is
        // cancelled.
        AtomicReference<Map<Long, CheckpointInfo>> completedByCheckpointId =
                new AtomicReference<>();
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Map<Long, CheckpointInfo> completed = completedCheckpoints(jobId);
                            completedByCheckpointId.set(completed);
                            List<Long> notCompleted = new ArrayList<>();
                            for (long[] record : records) {
                                if (!completed.containsKey(record[0])) {
                                    notCompleted.add(record[0]);
                                }
                            }
                            Assertions.assertTrue(
                                    notCompleted.isEmpty(),
                                    "checkpoints observed by the sink but not completed by the"
                                            + " engine: "
                                            + notCompleted);
                        });
        Map<Long, CheckpointInfo> completed = completedByCheckpointId.get();
        List<CheckpointInfo> completedSamples =
                records.stream()
                        .map(record -> completed.get(record[0]))
                        .sorted(Comparator.comparingLong(CheckpointInfo::getCheckpointId))
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                records.size(),
                completedSamples.size(),
                "every observed checkpoint must have a completed entry: " + describe(records));

        Assertions.assertEquals(
                JobStatus.RUNNING,
                jobProxy.getJobStatus(),
                "the job must stay RUNNING while the pacing window is measured");
        Assertions.assertTrue(
                FileUtils.getFileLineNumberFromDir(outputDir) > 0,
                "the fixture must have consumed rows while the pacing window was measured");

        // Every checkpoint admitted by the coordinator completed, so the ids are consecutive and
        // strictly increasing. A gap here would mean a checkpoint was lost, which would make the
        // pacing measurement below meaningless.
        for (int i = 1; i < records.size(); i++) {
            Assertions.assertEquals(
                    records.get(i - 1)[0] + 1,
                    records.get(i)[0],
                    "checkpoint ids must be consecutive: " + describe(records));
        }

        // Acknowledge the hold: the completion must be clearly later than the trigger, otherwise a
        // gate anchored on the previous trigger could not be told apart from one anchored on the
        // previous completion within the tolerance.
        for (CheckpointInfo sample : completedSamples) {
            long completionDelay = sample.getCompletedTimestamp() - sample.getTriggerTimestamp();
            Assertions.assertTrue(
                    completionDelay > PACING_TOLERANCE_MS,
                    String.format(
                            "checkpoint %d completed %dms after it was triggered, which does not"
                                    + " exceed the %dms tolerance: the snapshot hold was not applied"
                                    + " and the completion-anchored oracle would be ambiguous;"
                                    + " completed checkpoints: %s",
                            sample.getCheckpointId(),
                            completionDelay,
                            PACING_TOLERANCE_MS,
                            describeCompleted(completedSamples)));
        }

        // Core contract: checkpoint N+1 may be triggered no earlier than min-pause after the
        // previous checkpoint completed. Both timestamps are the ones the coordinator itself
        // records on its CompletedCheckpoint, so a selector wrongly anchored on the previous
        // trigger (which would leave only min-pause minus the completion delay here) fails even
        // when arrival gaps look plausible.
        long minimumPauseAfterCompletion = MIN_PAUSE_MS - PACING_TOLERANCE_MS;
        for (int i = 1; i < completedSamples.size(); i++) {
            CheckpointInfo previous = completedSamples.get(i - 1);
            CheckpointInfo next = completedSamples.get(i);
            long pauseAfterCompletion =
                    next.getTriggerTimestamp() - previous.getCompletedTimestamp();
            Assertions.assertTrue(
                    pauseAfterCompletion >= minimumPauseAfterCompletion,
                    String.format(
                            "checkpoint %d was triggered %dms after checkpoint %d completed, but"
                                    + " checkpoint.min-pause is %dms (allowed pause >= %dms);"
                                    + " completed checkpoints: %s",
                            next.getCheckpointId(),
                            pauseAfterCompletion,
                            previous.getCheckpointId(),
                            MIN_PAUSE_MS,
                            minimumPauseAfterCompletion,
                            describeCompleted(completedSamples)));
        }

        // Secondary guard: a checkpoint storm (the gate removed entirely) also shows up as arrival
        // gaps close to the 200ms interval, across the real barrier dispatch path. This bound alone
        // cannot prove the anchor - the completion delay is included in the gap - so the
        // completion-anchored assertion above is the one that establishes the gate's anchor.
        long minimumAllowedGap = MIN_PAUSE_MS - PACING_TOLERANCE_MS;
        for (int i = 1; i < records.size(); i++) {
            long gap = records.get(i)[1] - records.get(i - 1)[1];
            Assertions.assertTrue(
                    gap >= minimumAllowedGap,
                    String.format(
                            "checkpoint %d was observed by the sink only %dms after checkpoint %d,"
                                    + " but checkpoint.min-pause is %dms (allowed gap >= %dms);"
                                    + " observations: %s",
                            records.get(i)[0],
                            gap,
                            records.get(i - 1)[0],
                            MIN_PAUSE_MS,
                            minimumAllowedGap,
                            describe(records)));
        }

        // Secondary sanity checks, implied by the per-pair bounds above: the observed arrival
        // spacing must also stay far above the configured interval, which catches a storm even if
        // every completion were slow. They are not the anchor proof.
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
                                + " %dms: %s",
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
        valueMap.put(DYNAMIC_SNAPSHOT_HOLD_MILLIS, String.valueOf(SNAPSHOT_HOLD_MS));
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

    /**
     * Reads the job's completed checkpoints from the engine's checkpoint monitor, keyed by
     * checkpoint id.
     *
     * <p>The monitor builds each entry from the {@code CompletedCheckpoint} the coordinator
     * publishes after the final task acknowledgement, so both timestamps are the engine's own
     * pacing contract - not a timestamp the test takes after a file write.
     */
    private Map<Long, CheckpointInfo> completedCheckpoints(long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointMonitorService monitorService = server.getCheckpointMonitorService();
        Assertions.assertNotNull(monitorService, "the checkpoint monitor service must be started");
        return monitorService
                .getHistory(jobId, null, CHECKPOINTS_TO_OBSERVE * 4, CheckpointStatus.COMPLETED)
                .stream()
                .collect(
                        Collectors.toMap(
                                entry -> entry.getCheckpointInfo().getCheckpointId(),
                                CheckpointHistoryEntry::getCheckpointInfo,
                                (left, right) -> right));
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

    private static String describeCompleted(List<CheckpointInfo> checkpoints) {
        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < checkpoints.size(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            CheckpointInfo checkpoint = checkpoints.get(i);
            builder.append("id=")
                    .append(checkpoint.getCheckpointId())
                    .append(" triggered=")
                    .append(checkpoint.getTriggerTimestamp())
                    .append(" completed=")
                    .append(checkpoint.getCompletedTimestamp());
        }
        return builder.append(']').toString();
    }
}
