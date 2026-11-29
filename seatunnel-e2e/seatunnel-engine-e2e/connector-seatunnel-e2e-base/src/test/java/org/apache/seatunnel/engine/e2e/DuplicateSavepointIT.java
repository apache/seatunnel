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
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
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
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.PendingCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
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
 * savepoint request from another thread. Because the periodic checkpoint timer keeps running, the
 * gate is re-armable: a periodic checkpoint that wins the hold is released so its checkpoint
 * completes normally and the test keeps observing the accepted periodic prefix until the barrier
 * actually held is the savepoint. The duplicate is admitted by the coordinator itself, so the test
 * owns the acknowledgment instead of sleeping: {@code startSavepoint} returns the in-flight
 * savepoint future only because the duplicate was coalesced into it. Contract: both client requests
 * must complete successfully without an exception, the duplicate must share the very same completed
 * savepoint, the job must end exactly once in {@code SAVEPOINT_DONE}, the checkpoint monitor must
 * record exactly one {@code SAVEPOINT} entry - the held id - with no checkpoint after it, the sink
 * must see one call per barrier and the savepoint barrier exactly once, and no pipeline may be
 * restored.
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
        // the first savepoint, the duplicate client request and the duplicate admission probe
        // are all in flight at the same time
        savepointRequests = Executors.newFixedThreadPool(4);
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

        // (1) Periodic checkpoints must be running before the savepoint, otherwise "the next
        // barrier is a savepoint" is not a precondition at all. Any number of periodic checkpoints
        // may legitimately complete before the savepoint; the accepted prefix is captured when the
        // savepoint barrier is actually held (step 3), not here.
        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        completed(jobId).isEmpty(),
                                        "no periodic checkpoint completed before the savepoint"));
        long baselineId =
                completed(jobId).stream()
                        .mapToLong(CheckpointInfo::getCheckpointId)
                        .max()
                        .orElse(-1L);
        Assertions.assertTrue(
                gate.snapshotStates().containsKey(baselineId),
                "the completed periodic checkpoint must have reached the sink");

        // (2) Arm the gate and request the savepoint. The periodic timer is still active, so a
        // legitimately scheduled periodic checkpoint may win the gate before the savepoint barrier
        // arrives. That is a valid precondition, not a defect: release that hold, re-arm and keep
        // observing until the barrier that is actually held is the savepoint.
        // The epoch is captured before arming: the sink may consume the arm and park before this
        // test thread reaches the observation loop, and that first hold must still be the one the
        // loop recognizes.
        int epochBeforeArm = gate.holdEpoch();
        gate.armNextSnapshotHold();
        Future<?> firstRequest = savepointRequests.submit(() -> engineClient.savePointJob(jobId));
        long savepointId = awaitSavepointHeld(gate, jobId, epochBeforeArm);
        int savepointHoldEpoch = gate.holdEpoch();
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

        // (3) Capture the complete accepted periodic prefix. No checkpoint can be in flight while
        // the sink is parked inside snapshotState, so the completed history at this instant is the
        // whole periodic prefix the engine legitimately produced before the savepoint, and the
        // savepoint must be the next checkpoint id after it.
        List<Long> acceptedPeriodicIds =
                completed(jobId).stream()
                        .filter(info -> !info.getCheckpointType().isSavepoint())
                        .map(CheckpointInfo::getCheckpointId)
                        .sorted()
                        .collect(Collectors.toList());
        Assertions.assertTrue(
                acceptedPeriodicIds.contains(baselineId),
                "the periodic baseline vanished from the accepted prefix: " + acceptedPeriodicIds);
        Assertions.assertTrue(
                savepointId > acceptedPeriodicIds.get(acceptedPeriodicIds.size() - 1),
                "the savepoint must follow the accepted periodic prefix "
                        + acceptedPeriodicIds
                        + " but had id "
                        + savepointId);
        log.info(
                "Holding savepoint checkpoint {} of job {} after accepted periodic prefix {} while a"
                        + " duplicate savepoint request is issued",
                savepointId,
                jobId,
                acceptedPeriodicIds);

        // (4) A duplicate savepoint request while the first one is genuinely in flight. The
        // duplicate is admitted by the coordinator itself, so the test owns the acknowledgment
        // instead of sleeping: startSavepoint returns the in-flight savepoint future immediately
        // when it coalesces, and blocks until pendingCounter drops when it does not.
        CheckpointCoordinator coordinator = coordinator(jobId);
        PendingCheckpoint pending = coordinator.getSavepointPendingCheckpoint();
        Assertions.assertNotNull(
                pending, "the in-flight savepoint must be visible to the coordinator");
        Assertions.assertEquals(
                savepointId,
                pending.getCheckpointId(),
                "the coordinator must hold the savepoint that the sink is parked on");
        PassiveCompletableFuture<CompletedCheckpoint> inFlightFuture =
                pending.getCompletableFuture();
        Future<?> secondRequest = savepointRequests.submit(() -> engineClient.savePointJob(jobId));
        Future<PassiveCompletableFuture<CompletedCheckpoint>> duplicateAdmission =
                savepointRequests.submit(coordinator::startSavepoint);
        PassiveCompletableFuture<CompletedCheckpoint> duplicateFuture;
        try {
            duplicateFuture = duplicateAdmission.get(60, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            Assertions.fail(
                    "the duplicate savepoint request was not admitted while the first savepoint was"
                            + " held: the coordinator waited for the in-flight checkpoint instead of"
                            + " coalescing the duplicate into it");
            return;
        }
        Assertions.assertTrue(
                gate.isHolding(),
                "the duplicate admission acknowledgment must be observed while the savepoint barrier"
                        + " is still held");
        Assertions.assertFalse(
                duplicateFuture.isDone(),
                "the duplicate must share the in-flight savepoint instead of settling on its own");
        Assertions.assertEquals(
                savepointId,
                coordinator.getSavepointPendingCheckpoint().getCheckpointId(),
                "the duplicate must not have created a second pending savepoint");
        Assertions.assertFalse(
                firstRequest.isDone(),
                "the first savepoint request settled while its barrier was still held");
        Assertions.assertFalse(
                secondRequest.isDone(),
                "the duplicate savepoint request must share the in-flight savepoint instead of"
                        + " settling on its own");
        Assertions.assertEquals(
                1,
                Collections.frequency(gate.snapshotCallIds(), savepointId),
                "a second savepoint barrier was created while the first one was unacknowledged: "
                        + gate.snapshotCallIds());

        // (5) Release the barrier: both client requests and the duplicate admission must now settle
        // successfully, share the very same completed savepoint, and the job must end once, in
        // SAVEPOINT_DONE.
        gate.releaseHeldSnapshot();
        Assertions.assertTrue(
                gate.awaitHoldReturned(savepointHoldEpoch, 30, TimeUnit.SECONDS),
                "the released savepoint snapshotState did not return");
        // get() rethrows a failed savepoint request as ExecutionException, which fails the test.
        firstRequest.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        secondRequest.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        CompletedCheckpoint completedSavepoint =
                duplicateFuture.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Assertions.assertSame(
                inFlightFuture.get(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                completedSavepoint,
                "the duplicate request must be served by the same savepoint operation");
        Assertions.assertEquals(savepointId, completedSavepoint.getCheckpointId());

        Awaitility.await()
                .atMost(OBSERVE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.SAVEPOINT_DONE, jobProxy.getJobStatus()));

        // (6) Exactly one savepoint for the run, and no checkpoint of any kind after it. The
        // accepted periodic prefix is asserted instead of a fixed total, so any number of
        // legitimately scheduled periodic checkpoints before the savepoint is allowed.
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
        List<Long> completedPeriodicIds =
                completed.stream()
                        .filter(info -> !info.getCheckpointType().isSavepoint())
                        .map(CheckpointInfo::getCheckpointId)
                        .sorted()
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                acceptedPeriodicIds,
                completedPeriodicIds,
                "a periodic checkpoint completed after the savepoint hold was accepted: "
                        + describe(completed));
        Assertions.assertTrue(
                completed.stream().allMatch(info -> info.getCheckpointId() <= savepointId),
                "no checkpoint may be created after the savepoint: " + describe(completed));

        // The sink side is asserted per call, not per checkpoint id: the ordered call log proves
        // that the savepoint barrier reached the sink exactly once and that every other barrier is
        // part of the accepted periodic prefix.
        List<Long> snapshotCalls = gate.snapshotCallIds();
        Assertions.assertEquals(
                1,
                Collections.frequency(snapshotCalls, savepointId),
                "the sink must have seen the savepoint barrier exactly once, but saw "
                        + snapshotCalls);
        Assertions.assertEquals(
                snapshotCalls.size(),
                new HashSet<>(snapshotCalls).size(),
                "the sink saw the same barrier more than once: " + snapshotCalls);
        Set<Long> expectedSinkIds = new HashSet<>(acceptedPeriodicIds);
        expectedSinkIds.add(savepointId);
        Assertions.assertEquals(
                expectedSinkIds,
                new HashSet<>(snapshotCalls),
                "the sink must have seen exactly the accepted periodic prefix and one savepoint, but"
                        + " saw "
                        + snapshotCalls);

        // (7) The duplicate must not have restarted the pipeline or left checkpoint state behind.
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

    /**
     * Observes the gate until the barrier that is actually held is the savepoint.
     *
     * <p>A periodic checkpoint that wins the gate is released so its checkpoint can complete as
     * usual and the gate is re-armed in the same handoff; only the savepoint hold is kept. This
     * keeps the test's precondition honest under the still-active periodic timer instead of
     * assuming that the next barrier after arming must be the savepoint.
     *
     * <p>{@code epochBeforeArm} is the gate's hold epoch sampled <em>before</em> the caller armed
     * the gate. Sampling it afterwards would lose a hold that consumed the arm and parked in
     * between, because the observed epoch would then already include that hold and the loop would
     * wait for a hold one epoch later that never arrives.
     */
    private long awaitSavepointHeld(SavepointDedupeGate.Window gate, long jobId, int epochBeforeArm)
            throws Exception {
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(OBSERVE_TIMEOUT_SECONDS);
        int observedEpoch = epochBeforeArm;
        while (System.nanoTime() < deadlineNanos) {
            Assertions.assertTrue(
                    gate.awaitHeld(observedEpoch, 60, TimeUnit.SECONDS),
                    "no checkpoint barrier reached the sink's snapshotState");
            long heldId = gate.heldCheckpointId();
            int heldEpoch = gate.holdEpoch();
            CheckpointType heldType = awaitInProgressType(jobId, heldId, 10, TimeUnit.SECONDS);
            Assertions.assertNotNull(
                    heldType,
                    "the held checkpoint " + heldId + " must be registered as in progress");
            if (heldType.isSavepoint()) {
                return heldId;
            }
            log.info(
                    "checkpoint {} won the gate before the savepoint (type {}); releasing it and"
                            + " re-arming the gate",
                    heldId,
                    heldType);
            // Release the observed hold and arm the next barrier in one atomic handoff, so an
            // arrival during the handoff is parked for the next iteration instead of slipping
            // through the gate unheld.
            gate.releaseAndRearmNextHold(heldEpoch);
            Assertions.assertTrue(
                    gate.awaitHoldReturned(heldEpoch, 60, TimeUnit.SECONDS),
                    "the released checkpoint " + heldId + " did not return from snapshotState");
            observedEpoch = heldEpoch;
        }
        return Assertions.fail("the savepoint barrier never reached the sink");
    }

    private CheckpointType awaitInProgressType(
            long jobId, long checkpointId, long timeout, TimeUnit unit) throws Exception {
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        CheckpointType type = inProgressType(jobId, checkpointId);
        while (type == null && System.nanoTime() < deadlineNanos) {
            Thread.sleep(20L);
            type = inProgressType(jobId, checkpointId);
        }
        return type;
    }

    private CheckpointCoordinator coordinator(long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster, "the job master must be running");
        Map<Integer, PipelineCheckpointOverview> pipelines = overview(jobId).getPipelines();
        Assertions.assertEquals(
                1, pipelines.size(), "the fixture is a single-pipeline streaming job");
        Integer pipelineId = pipelines.keySet().iterator().next();
        return jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);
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
