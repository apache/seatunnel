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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.checkpointtimeout.CheckpointTimeoutGate;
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
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * E2E guard for the {@code checkpoint.timeout} contract of the Zeta checkpoint coordinator.
 *
 * <p>A checkpoint only advances the pipeline's recovery point once every task acknowledged the
 * barrier. A task can legitimately take a long time inside {@code SinkWriter#snapshotState}: a slow
 * external system, a stuck flush, a garbage-collection pause. The coordinator therefore arms a
 * timer for every triggered checkpoint and, when the barrier stays unacknowledged past {@code
 * checkpoint.timeout}, it must fail that checkpoint and cancel the pipeline so the job can be
 * restored from the last <em>completed</em> checkpoint. Without that timer the job keeps reporting
 * {@code RUNNING} while no checkpoint can ever complete again - the recovery point silently ages
 * and every later barrier waits behind the stuck one.
 *
 * <p>The test proves the timer path end to end: the fixture parks one checkpoint inside {@code
 * snapshotState} for longer than the configured timeout, and the test requires that (1) while the
 * barrier is still unacknowledged the checkpoint is registered as in progress, the job stays {@code
 * RUNNING}, no checkpoint has failed and the pipeline has not been restored; (2) the timeout then
 * aborts that checkpoint - it is recorded as {@code FAILED} with the checkpoint-expired reason, not
 * as completed - and the pipeline is cancelled; (3) the restored writer receives exactly the last
 * completed checkpoint's writer state, so the expired checkpoint was never used as a recovery
 * point; (4) after the test releases the parked barrier, the late acknowledgment cannot publish the
 * expired checkpoint and cannot tear the restored pipeline down; (5) checkpoint ids keep moving
 * forward (the restored pipeline's first completed checkpoint is above the expired id), and the job
 * stays {@code RUNNING} until it is cancelled to {@code CANCELED}.
 *
 * <p>Failure modes guarded here are silent: a missing or late timeout leaves a streaming job
 * uncheckpointable but healthy-looking, and a timeout that accepts the late acknowledgment (or
 * restores from the partially acknowledged barrier) silently moves the recovery point past state
 * that was never persisted. Existing E2E coverage asserts checkpoint intervals, retention,
 * single-flight and savepoint behavior, but none makes a periodic checkpoint expire and none
 * asserts which checkpoint the pipeline restores from afterwards. The fixtures are a plain {@code
 * FakeSource} and a test-only stateful sink; no transform, SQL, connector or format behavior is
 * exercised.
 */
@Slf4j
public class CheckpointTimeoutRecoveryIT {

    private static final String TEMPLATE_CONF =
            "checkpoint-timeout/stream_fake_to_timeout_sink.conf";

    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";

    private static final long OBSERVE_TIMEOUT_SECONDS = 120L;

    /** Below the fixture's {@code checkpoint.timeout = 2000}, so no failure may exist yet. */
    private static final long PRE_TIMEOUT_WINDOW_MILLIS = 800L;

    private SeaTunnelConfig config;

    private HazelcastInstanceImpl node;

    private SeaTunnelClient engineClient;

    private ClientJobProxy jobProxy;

    private String holdKey;

    @BeforeEach
    public void startNode() {
        String testClusterName = TestUtils.getClusterName("CheckpointTimeoutRecoveryIT");
        holdKey = "checkpoint-timeout-" + System.nanoTime();
        CheckpointTimeoutGate.reset(holdKey);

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
            // Never leave a failure with the fixture parked inside snapshotState: the checkpoint
            // cannot settle until its snapshot call returns.
            CheckpointTimeoutGate.window(holdKey).releaseHeldSnapshot();
        } catch (Exception e) {
            log.warn("Failed to release the checkpoint timeout gate during teardown", e);
        }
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
        if (holdKey != null) {
            CheckpointTimeoutGate.reset(holdKey);
        }
    }

    @Test
    public void testCheckpointTimeoutRestoresFromLastCompletedCheckpoint() throws Exception {
        String testCaseName = "testCheckpointTimeoutRestoresFromLastCompletedCheckpoint";
        String confPath = createTestConf(testCaseName, holdKey);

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
        CheckpointTimeoutGate.Window gate = CheckpointTimeoutGate.window(holdKey);

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus()));

        // (1) Wait for a completed checkpoint whose writer state already contains rows, so a
        // restore point and a later state comparison are both meaningful.
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            List<CheckpointInfo> completed = completed(jobId);
                            Assertions.assertFalse(
                                    completed.isEmpty(),
                                    "no periodic checkpoint completed before the timeout window");
                            CheckpointInfo latest = completed.get(0);
                            String state = gate.snapshotState(latest.getCheckpointId());
                            Assertions.assertNotNull(
                                    state,
                                    "completed checkpoint "
                                            + latest.getCheckpointId()
                                            + " never reached the sink");
                            Assertions.assertTrue(
                                    rowsOf(state) > 0,
                                    "the sink state of the latest completed checkpoint is empty");
                        });

        // (2) Hold the next checkpoint unacknowledged for longer than checkpoint.timeout.
        gate.armNextSnapshotHold();
        Assertions.assertTrue(
                gate.awaitHoldEntered(60, TimeUnit.SECONDS),
                "the checkpoint barrier never reached the sink's snapshotState");
        long heldId = gate.heldCheckpointId();
        Assertions.assertTrue(gate.isHolding(), "the hold returned before the test observed it");

        CheckpointInfo restorePoint = latestCompletedBelow(jobId, heldId);
        Assertions.assertNotNull(
                restorePoint, "no checkpoint completed before the held checkpoint " + heldId);
        long restorePointRows = rowsOf(gate.snapshotState(restorePoint.getCheckpointId()));
        Assertions.assertTrue(
                restorePointRows > 0,
                "the last completed checkpoint " + restorePoint.getCheckpointId() + " has no rows");
        log.info(
                "Holding checkpoint {} of job {} unacknowledged (last completed checkpoint {}, rows"
                        + " {})",
                heldId,
                jobId,
                restorePoint.getCheckpointId(),
                restorePointRows);

        // (3) Before the timeout expires: the checkpoint is in progress, nothing failed and the
        // pipeline is still the original one. This window makes the timeout the only trigger for
        // the failure observed next.
        Thread.sleep(PRE_TIMEOUT_WINDOW_MILLIS);
        Assertions.assertEquals(
                JobStatus.RUNNING,
                jobProxy.getJobStatus(),
                "the job left RUNNING before checkpoint.timeout elapsed");
        Assertions.assertEquals(
                CheckpointType.CHECKPOINT_TYPE,
                inProgressType(jobId, heldId),
                "the held checkpoint must be registered as an in-progress periodic checkpoint");
        Assertions.assertNull(
                failedInfo(jobId, heldId),
                "checkpoint " + heldId + " failed before checkpoint.timeout elapsed");
        Assertions.assertEquals(
                0, gate.restoreCalls(), "the pipeline restored before checkpoint.timeout elapsed");

        // (4) The timeout must fire while the barrier is still unacknowledged: the checkpoint is
        // recorded as failed with the expiry reason, never as completed.
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            CheckpointInfo failed = failedInfo(jobId, heldId);
                            Assertions.assertNotNull(
                                    failed,
                                    "checkpoint "
                                            + heldId
                                            + " did not expire while its barrier stayed"
                                            + " unacknowledged");
                            Assertions.assertEquals(CheckpointStatus.FAILED, failed.getStatus());
                            Assertions.assertTrue(
                                    failed.getFailureReason() != null
                                            && failed.getFailureReason()
                                                    .toLowerCase()
                                                    .contains("expired"),
                                    "the failed checkpoint must carry the checkpoint-expired"
                                            + " reason, but was: "
                                            + failed.getFailureReason());
                        });
        Assertions.assertTrue(
                gate.isHolding(),
                "the checkpoint was acknowledged before the timeout could be observed");
        log.info("Checkpoint {} of job {} expired while its barrier was still held", heldId, jobId);

        // (5) Release the parked barrier. The late acknowledgment belongs to the failed checkpoint
        // and must not publish it, nor prevent the pipeline from restoring.
        gate.releaseHeldSnapshot();
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        gate.isHoldReturned(),
                                        "the released snapshotState did not return"));

        Assertions.assertTrue(
                gate.awaitRestoreEntered(60, TimeUnit.SECONDS),
                "the pipeline did not restore after the checkpoint timeout");
        Assertions.assertEquals(
                CheckpointTimeoutGate.STATE_PREFIX + restorePointRows,
                gate.restoredStates().get(0),
                "the restored writer must come from the last completed checkpoint, not from the"
                        + " expired one");
        log.info(
                "Pipeline restored from checkpoint {} (rows {}) after checkpoint {} expired",
                restorePoint.getCheckpointId(),
                restorePointRows,
                heldId);

        // (6) Checkpointing resumes above the expired id; the expired id must never be published
        // and its late acknowledgment must not disturb the restored pipeline.
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            CheckpointInfo resumed =
                                    completed(jobId).stream()
                                            .filter(info -> info.getCheckpointId() > heldId)
                                            .min(
                                                    Comparator.comparingLong(
                                                            CheckpointInfo::getCheckpointId))
                                            .orElse(null);
                            Assertions.assertNotNull(
                                    resumed,
                                    "no checkpoint completed above the expired checkpoint "
                                            + heldId);
                            Assertions.assertEquals(
                                    CheckpointStatus.COMPLETED, resumed.getStatus());
                            Assertions.assertTrue(
                                    rowsOf(gate.snapshotState(resumed.getCheckpointId()))
                                            >= restorePointRows,
                                    "the resumed checkpoint lost the restored rows");
                        });
        Assertions.assertEquals(
                1,
                gate.restoreCalls(),
                "the checkpoint timeout restored the pipeline more than once");
        Assertions.assertFalse(
                completed(jobId).stream().anyMatch(info -> info.getCheckpointId() == heldId),
                "the expired checkpoint was published as completed: " + describe(completed(jobId)));
        Assertions.assertEquals(
                heldId,
                latestFailed(jobId),
                "the expired checkpoint must remain the latest failed checkpoint");
        Assertions.assertTrue(
                sumFailed(jobId) >= 1L,
                "the checkpoint monitor must account the expired checkpoint as failed");
        Assertions.assertTrue(
                sumRestored(jobId) >= 1L,
                "the checkpoint monitor must account the pipeline restore");

        // (7) A stability window: if the late acknowledgment of the expired barrier were accepted,
        // it would surface as a completed checkpoint with the expired id or as another restore.
        Thread.sleep(3000L);
        Assertions.assertFalse(
                completed(jobId).stream().anyMatch(info -> info.getCheckpointId() == heldId),
                "the late acknowledgment published the expired checkpoint");
        Assertions.assertEquals(
                1,
                gate.restoreCalls(),
                "the expired checkpoint caused an additional pipeline restore");
        Assertions.assertEquals(
                JobStatus.RUNNING,
                jobProxy.getJobStatus(),
                "the job must keep running after the checkpoint timeout");

        jobProxy.cancelJob();
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.CANCELED, jobProxy.getJobStatus()));
    }

    private static String createTestConf(String testCaseName, String holdKey) throws Exception {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_HOLD_KEY, holdKey);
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

    private CheckpointMonitorService monitor() {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointMonitorService monitorService = server.getCheckpointMonitorService();
        Assertions.assertNotNull(monitorService, "the checkpoint monitor service must be started");
        return monitorService;
    }

    private CheckpointOverview overview(long jobId) {
        return monitor().getOverview(jobId).orElse(null);
    }

    private List<CheckpointInfo> completed(long jobId) {
        return history(jobId, CheckpointStatus.COMPLETED);
    }

    private List<CheckpointInfo> history(long jobId, CheckpointStatus status) {
        return monitor().getHistory(jobId, null, 100, status).stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .collect(Collectors.toList());
    }

    private CheckpointInfo failedInfo(long jobId, long checkpointId) {
        return history(jobId, CheckpointStatus.FAILED).stream()
                .filter(info -> info.getCheckpointId() == checkpointId)
                .findFirst()
                .orElse(null);
    }

    private CheckpointInfo latestCompletedBelow(long jobId, long checkpointId) {
        return completed(jobId).stream()
                .filter(info -> info.getCheckpointId() < checkpointId)
                .max(Comparator.comparingLong(CheckpointInfo::getCheckpointId))
                .orElse(null);
    }

    private long latestFailed(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return -1L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getLatestFailed)
                .filter(Objects::nonNull)
                .mapToLong(CheckpointInfo::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    private CheckpointType inProgressType(long jobId, long checkpointId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return null;
        }
        for (PipelineCheckpointOverview pipeline : overview.getPipelines().values()) {
            for (InProgressCheckpoint inProgress : pipeline.getInProgress()) {
                if (inProgress.getCheckpointId() == checkpointId) {
                    return inProgress.getCheckpointType();
                }
            }
        }
        return null;
    }

    private long sumFailed(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return 0L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getCounts)
                .mapToLong(counts -> counts.getFailed())
                .sum();
    }

    private long sumRestored(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return 0L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getCounts)
                .mapToLong(counts -> counts.getRestored())
                .sum();
    }

    private static long rowsOf(String state) {
        Assertions.assertNotNull(state, "no sink state for the requested checkpoint");
        Assertions.assertTrue(
                state.startsWith(CheckpointTimeoutGate.STATE_PREFIX),
                "unexpected sink state: " + state);
        return Long.parseLong(state.substring(CheckpointTimeoutGate.STATE_PREFIX.length()));
    }

    private static String describe(List<CheckpointInfo> checkpoints) {
        StringBuilder builder = new StringBuilder("[");
        for (int i = 0; i < checkpoints.size(); i++) {
            if (i > 0) {
                builder.append(", ");
            }
            CheckpointInfo checkpoint = checkpoints.get(i);
            builder.append("id=")
                    .append(checkpoint.getCheckpointId())
                    .append(" type=")
                    .append(checkpoint.getCheckpointType())
                    .append(" status=")
                    .append(checkpoint.getStatus());
        }
        return builder.append(']').toString();
    }
}
