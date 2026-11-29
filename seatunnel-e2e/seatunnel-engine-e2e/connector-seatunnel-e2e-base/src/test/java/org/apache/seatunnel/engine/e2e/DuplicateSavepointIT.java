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
import org.apache.seatunnel.engine.e2e.savepointdedupe.SavepointDedupeGate;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * E2E guard for the duplicate-savepoint contract of the Zeta checkpoint coordinator.
 *
 * <p>A savepoint request is not something a client sends exactly once: an operator can double-click
 * the UI, a CLI wrapper can retry after a timeout, and two controllers can race. {@code
 * CheckpointCoordinator#startSavepoint} therefore keeps the in-flight savepoint in {@code
 * savepointPendingCheckpoint} and returns its future to any request that arrives before it settles,
 * so different savepoint requests are served by one savepoint operation. That coalescing is the
 * only thing that keeps a duplicate request from creating a second final checkpoint on a
 * coordinator that is already suspended, which would either fail the job with a checkpoint error or
 * leave it with two savepoints for the same run.
 *
 * <p>The test holds the savepoint barrier inside the test sink's {@code snapshotState} - so the
 * first savepoint operation is provably in flight and unacknowledged - and then issues a second
 * savepoint request from another thread. Contract: both requests must complete successfully without
 * an exception, the job must end exactly once in {@code SAVEPOINT_DONE}, the sink must see exactly
 * one savepoint snapshot (no second savepoint barrier, no periodic checkpoint behind the
 * savepoint), the checkpoint monitor must record exactly one {@code SAVEPOINT} entry - the held id
 * - and no pipeline may be restored.
 *
 * <p>Failure modes guarded here are silent: if the duplicate is not coalesced, the second request
 * either fails after the first one suspended the coordinator (a spurious client error for a
 * perfectly valid request), or creates a second pending savepoint that the coordinator rejects
 * while the job is left in a non-terminal {@code DOING_SAVEPOINT}. Existing E2E coverage exercises
 * a savepoint against a pending periodic checkpoint ({@code SavepointDuringInFlightCheckpointIT})
 * and cancellation during a savepoint, but none sends a second savepoint while the first one is
 * still unacknowledged. The fixtures are a plain {@code FakeSource} and a test-only stateful sink;
 * no transform, SQL, connector or format behavior is exercised.
 */
@Slf4j
public class DuplicateSavepointIT {

    private static final String TEMPLATE_CONF =
            "savepoint-dedupe/stream_fake_to_savepoint_dedupe_sink.conf";

    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";

    private static final long OBSERVE_TIMEOUT_SECONDS = 120L;

    private SeaTunnelConfig config;

    private HazelcastInstanceImpl node;

    private SeaTunnelClient engineClient;

    private ClientJobProxy jobProxy;

    private ExecutorService savepointRequests;

    private String holdKey;

    @BeforeEach
    public void startNode() {
        String testClusterName = TestUtils.getClusterName("DuplicateSavepointIT");
        holdKey = "savepoint-dedupe-" + System.nanoTime();
        SavepointDedupeGate.reset(holdKey);

        config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(testClusterName);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(4);
        node = SeaTunnelServerStarter.createHazelcastInstance(config);
        savepointRequests = Executors.newFixedThreadPool(2);
    }

    @AfterEach
    public void stopNode() {
        try {
            // Never leave a failure with the fixture parked inside snapshotState: the savepoint
            // cannot settle until its snapshot call returns.
            SavepointDedupeGate.window(holdKey).releaseHeldSnapshot();
        } catch (Exception e) {
            log.warn("Failed to release the savepoint dedupe gate during teardown", e);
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
        if (savepointRequests != null) {
            savepointRequests.shutdownNow();
        }
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
        if (holdKey != null) {
            SavepointDedupeGate.reset(holdKey);
        }
    }

    @Test
    public void testConcurrentSavepointRequestsShareOneSavepoint() throws Exception {
        String testCaseName = "testConcurrentSavepointRequestsShareOneSavepoint";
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
        SavepointDedupeGate.Window gate = SavepointDedupeGate.window(holdKey);

        Awaitility.await()
                .atMost(2, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus()));

        // (1) A durable periodic checkpoint first, so the savepoint is the second checkpoint and
        // its id can be distinguished from the baseline.
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        completed(jobId).isEmpty(),
                                        "no periodic checkpoint completed before the savepoint"));
        CheckpointInfo baseline = completed(jobId).get(0);
        long baselineId = baseline.getCheckpointId();
        Assertions.assertNotNull(
                gate.snapshotState(baselineId),
                "the completed periodic checkpoint must have reached the sink");

        // (2) Hold the next checkpoint - which will be the savepoint - inside snapshotState.
        gate.armNextSnapshotHold();
        Future<?> firstRequest = savepointRequests.submit(() -> engineClient.savePointJob(jobId));
        Assertions.assertTrue(
                gate.awaitHoldEntered(60, TimeUnit.SECONDS),
                "the savepoint barrier never reached the sink's snapshotState");
        long savepointId = gate.heldCheckpointId();
        Assertions.assertEquals(
                baselineId + 1,
                savepointId,
                "the held checkpoint must be the savepoint that directly follows the periodic"
                        + " baseline");
        Assertions.assertTrue(
                gate.isHolding(),
                "the test only got control after the savepoint snapshot returned");
        Assertions.assertEquals(
                JobStatus.DOING_SAVEPOINT,
                jobProxy.getJobStatus(),
                "the job must be DOING_SAVEPOINT while the savepoint barrier is unacknowledged");
        CheckpointType heldType = inProgressType(jobId, savepointId);
        Assertions.assertNotNull(heldType, "the held checkpoint must be registered as in progress");
        Assertions.assertTrue(
                heldType.isSavepoint(),
                "the held checkpoint must be the savepoint, but was " + heldType);
        log.info(
                "Holding savepoint checkpoint {} of job {} (periodic baseline {}) while a"
                        + " duplicate savepoint request is issued",
                savepointId,
                jobId,
                baselineId);

        // (3) A second savepoint request while the first one is genuinely in flight.
        Future<?> secondRequest = savepointRequests.submit(() -> engineClient.savePointJob(jobId));
        Thread.sleep(2000L);
        Assertions.assertFalse(
                firstRequest.isDone(),
                "the first savepoint request settled while its barrier was still held");
        Assertions.assertFalse(
                secondRequest.isDone(),
                "the duplicate savepoint request must share the in-flight savepoint instead of"
                        + " settling on its own");
        Assertions.assertEquals(
                2,
                gate.snapshotStates().size(),
                "a second savepoint checkpoint was created while the first one was unacknowledged: "
                        + gate.snapshotStates().keySet());

        // (4) Release the barrier: both requests must now settle successfully and the job must end
        // once, in SAVEPOINT_DONE.
        gate.releaseHeldSnapshot();
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        gate.isHoldReturned(),
                                        "the released savepoint snapshotState did not return"));
        // get() rethrows a failed savepoint request as ExecutionException, which fails the test.
        firstRequest.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        secondRequest.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.SAVEPOINT_DONE, jobProxy.getJobStatus()));

        // (5) Exactly one savepoint checkpoint for the run, and no second barrier after it.
        List<CheckpointInfo> completed = completed(jobId);
        List<CheckpointInfo> savepoints =
                completed.stream()
                        .filter(info -> info.getCheckpointType().isSavepoint())
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                1,
                savepoints.size(),
                "exactly one savepoint must be recorded for the run: " + describe(completed));
        Assertions.assertEquals(
                savepointId,
                savepoints.get(0).getCheckpointId(),
                "the recorded savepoint must be the barrier the two requests shared");
        Assertions.assertEquals(
                savepointId,
                latestSavepointId(jobId),
                "the coordinator must retain the shared savepoint as the job's latest savepoint");
        Assertions.assertEquals(
                2,
                completed.size(),
                "no checkpoint may be created after the savepoint: " + describe(completed));
        Assertions.assertEquals(
                baselineId,
                completed.stream()
                        .filter(info -> !info.getCheckpointType().isSavepoint())
                        .mapToLong(CheckpointInfo::getCheckpointId)
                        .max()
                        .orElse(-1L),
                "the periodic baseline must remain the only non-savepoint checkpoint");
        Set<Long> snapshotIds = gate.snapshotStates().keySet();
        Assertions.assertEquals(
                2,
                snapshotIds.size(),
                "the sink must have seen exactly the periodic checkpoint and one savepoint, but saw "
                        + snapshotIds);
        Assertions.assertTrue(
                snapshotIds.contains(savepointId),
                "the savepoint checkpoint did not reach the sink once: " + snapshotIds);

        // (6) The duplicate must not have restarted the pipeline or left checkpoint state behind.
        Assertions.assertEquals(
                0,
                gate.restoreCalls(),
                "a duplicate savepoint request must not restore the pipeline");
        CheckpointOverview overview = overview(jobId);
        Assertions.assertNotNull(overview);
        Assertions.assertEquals(
                0, pipelineRestored(jobId), "no pipeline may be restored by the savepoint");
        Assertions.assertEquals(
                0, inProgressCount(jobId), "the savepoint must not stay in progress");
        Assertions.assertEquals(
                0, failedCount(jobId), "no checkpoint may fail during the savepoint");

        // A stability window: a second savepoint settled late would surface as a new checkpoint or
        // a job state change here.
        Thread.sleep(2000L);
        Assertions.assertEquals(
                1,
                completed(jobId).stream()
                        .filter(info -> info.getCheckpointType().isSavepoint())
                        .count(),
                "a duplicate savepoint checkpoint appeared after the job reached SAVEPOINT_DONE");
        Assertions.assertEquals(JobStatus.SAVEPOINT_DONE, jobProxy.getJobStatus());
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
        return monitor().getHistory(jobId, null, 100, CheckpointStatus.COMPLETED).stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .collect(Collectors.toList());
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

    private long latestSavepointId(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return -1L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getLatestSavepoint)
                .filter(Objects::nonNull)
                .mapToLong(CheckpointInfo::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    private long inProgressCount(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return 0L;
        }
        return overview.getPipelines().values().stream()
                .mapToLong(pipeline -> pipeline.getCounts().getInProgress())
                .sum();
    }

    private long failedCount(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return 0L;
        }
        return overview.getPipelines().values().stream()
                .mapToLong(pipeline -> pipeline.getCounts().getFailed())
                .sum();
    }

    private long pipelineRestored(long jobId) {
        CheckpointOverview overview = overview(jobId);
        if (overview == null) {
            return 0L;
        }
        return overview.getPipelines().values().stream()
                .mapToLong(pipeline -> pipeline.getCounts().getRestored())
                .sum();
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
