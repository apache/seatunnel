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
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.interruptedsavepoint.SavepointBarrierHoldGate;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Guards the engine contract for a savepoint that is in flight when the active master is lost.
 *
 * <p>A stop-with-savepoint moves the job into {@link JobStatus#DOING_SAVEPOINT}, then fans the
 * request out to every pipeline's {@code CheckpointCoordinator} and waits for the final
 * checkpoints. That state is persisted in {@code runningJobStateIMap}, so a master switch while the
 * savepoint barriers are still travelling through the DAG is a genuinely reachable boundary: the
 * surviving master finds a non-terminal job whose persisted status is {@code DOING_SAVEPOINT} and
 * has no savepoint-in-progress bookkeeping of its own, because the coordinators that held it died
 * with the previous master.
 *
 * <p>The contract this test pins down is that such an interruption must not leak into the recovered
 * job: (1) the surviving master must take the job over and drive it back to {@code RUNNING} instead
 * of leaving it in {@code DOING_SAVEPOINT} or {@code PENDING}; (2) the interrupted savepoint must
 * never be published as stored savepoint data, so a later restore cannot pick up a torn recovery
 * point; (3) periodic checkpointing must resume on the new master with a checkpoint id beyond every
 * id the old master allocated; and (4) the job must stay operable, i.e. it can still be cancelled
 * to a terminal state afterwards.
 *
 * <p>Reaching the boundary needs more than {@code DOING_SAVEPOINT} plus a checkpoint id counter
 * that moved past the last completed checkpoint: {@code StateStoreCheckpointIDCounter} stores the
 * <em>next</em> id, so it is already past the last completed checkpoint right after an ordinary
 * periodic checkpoint, and {@code DOING_SAVEPOINT} is set before the savepoint id is even
 * allocated. Instead, the sink of the job is the test-only {@code SavepointBarrierHoldSink}: its
 * writer reports the id of the checkpoint barrier it received and withholds the acknowledgement
 * until the test releases it. The test only proceeds once the parked barrier id equals the
 * savepoint id the coordinator allocated for this request, so the master is killed with the
 * <em>specific</em> savepoint barrier received by a task and not acknowledged, not merely with the
 * job in {@code DOING_SAVEPOINT}.
 *
 * <p>Existing coverage misses this boundary. {@code SavepointRestoreIT}, {@code
 * SavepointClusterRestartRestoreIT}, {@code MultiPipelineSavepointRestoreIT} and {@code
 * SavepointBusySourceBarrierIT} only ever observe a savepoint that runs to completion on a healthy
 * master. {@code SavepointPreconditionRecoveryIT} covers a savepoint rejected before it starts, and
 * {@code CheckpointCoordinatorFailoverIT} covers master switches around checkpoints and the close
 * handshake, but never while the job is {@code DOING_SAVEPOINT}. The unit-level {@code
 * SavePointBusySourceTest} stays inside one in-process server and never switches masters.
 *
 * <p>The savepoint is triggered through the active master's {@link CoordinatorService#savePoint},
 * which is the exact server-side path the client's savepoint operation invokes. The client request
 * itself is deliberately not used here: when its target member disappears Hazelcast may complete
 * the invocation exceptionally at an arbitrary point, which would make the test race the client's
 * transport instead of the engine's failover handling. Everything else (job submission, checkpoint
 * observation, savepoint data, cancellation) goes through the real {@link SeaTunnelClient}.
 */
@Slf4j
public class InterruptedSavepointFailoverIT {

    private static final String CONF_TEMPLATE_FILE =
            "stream_fake_to_savepoint_barrier_hold_template.conf";

    /** Template placeholder replaced by the hold key of this test run. */
    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";

    /** The job has exactly one FakeSource -> hold-sink pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /** Generous bound for job state transitions and checkpoint progress on slow CI runners. */
    private static final long STATE_TIMEOUT_SECONDS = 180;

    /**
     * Bound for the first general checkpoint the surviving master completes beyond the old owner's
     * id boundary. It has to cover the case where the restored coordinator has a checkpoint in
     * progress that expires (the configured checkpoint timeout) before the next one completes, so
     * it is deliberately longer than {@link #STATE_TIMEOUT_SECONDS}.
     */
    private static final long NEW_CHECKPOINT_TIMEOUT_SECONDS = 300;

    /**
     * Bound for the savepoint barrier to be parked at the sink. It covers the savepoint allocation
     * plus one release round in the unlikely case a periodic checkpoint barrier got parked first.
     */
    private static final long SAVEPOINT_BARRIER_TIMEOUT_SECONDS = 120;

    /**
     * Bound for the master's checkpoint overview to expose the savepoint checkpoint it is executing
     * while a barrier is parked at the sink. The overview is published before the barrier is
     * dispatched, so this only has to cover the publication of an already recorded entry.
     */
    private static final long SAVEPOINT_ID_VISIBILITY_TIMEOUT_MILLIS = 5000L;

    /** Bound for the final cancellation in the test teardown. */
    private static final long CLEANUP_CANCEL_TIMEOUT_SECONDS = 60;

    @Test
    public void testSavepointInterruptedByMasterFailoverIsNotPublished() throws Exception {
        String testCaseName = "testSavepointInterruptedByMasterFailoverIsNotPublished";
        String testClusterName = "InterruptedSavepointFailoverIT_" + testCaseName;
        String holdKey = testCaseName + "_" + System.nanoTime();

        DeployMode previousDeployMode = Common.getDeployMode();

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        Long jobId = null;

        try {
            SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
            SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
            SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalMaster1.getCluster().getMembers().size()));

            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl survivingMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;

            Common.setDeployMode(DeployMode.CLUSTER);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy jobProxy =
                    engineClient
                            .createExecutionContext(
                                    createJobConfig(testCaseName, holdKey),
                                    jobConfig,
                                    masterNode1Config)
                            .execute();
            jobId = jobProxy.getJobId();

            final SeaTunnelClient client = engineClient;
            final ClientJobProxy job = jobProxy;
            final long finalJobId = jobId;
            final HazelcastInstanceImpl finalActiveMaster = activeMaster;
            final HazelcastInstanceImpl finalSurvivingMaster = survivingMaster;

            // 1. The job runs and has completed at least one periodic checkpoint, so the
            //    savepoint below is taken on top of a known recovery point. The counter stores the
            //    next id, which is exactly the baseline the savepoint allocation has to move past.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertNotNull(
                                        latestCheckpoint(client, finalJobId),
                                        "a periodic checkpoint should complete before the"
                                                + " savepoint is requested");
                            });
            long lastCompletedCheckpointId = latestCheckpoint(client, finalJobId).getCheckpointId();
            long baselineNextCheckpointId = checkpointCounter(finalActiveMaster, finalJobId);
            Assertions.assertTrue(
                    baselineNextCheckpointId > lastCompletedCheckpointId,
                    "the persisted checkpoint counter holds the next checkpoint id, so it must be"
                            + " beyond the last completed checkpoint "
                            + lastCompletedCheckpointId
                            + " but was "
                            + baselineNextCheckpointId);

            // 2. Arm the gate only now: the first periodic checkpoint above had to complete on its
            //    own, and from here on the sink parks the next checkpoint barrier it receives. Any
            //    barrier it parks from now on was allocated at or after the baseline, so the
            //    savepoint cannot be older than the baseline.
            SavepointBarrierHoldGate.arm(holdKey);

            // 3. Request the savepoint through the active master's coordinator service, which is
            //    the server-side entry point of the client's savepoint operation.
            PassiveCompletableFuture<Void> savepointFuture =
                    getCoordinatorService(finalActiveMaster).savePoint(finalJobId);

            // 4. Wait until the SPECIFIC savepoint barrier is parked at the sink: the barrier id
            //    reported by the fixture must equal the savepoint id the master records as in
            //    progress for this request. Only then is a savepoint barrier provably in flight.
            long savepointCheckpointId =
                    awaitSavepointBarrierHeld(
                            finalActiveMaster,
                            finalJobId,
                            holdKey,
                            baselineNextCheckpointId,
                            savepointFuture);

            Assertions.assertEquals(
                    JobStatus.DOING_SAVEPOINT,
                    job.getJobStatus(),
                    "the job must be in DOING_SAVEPOINT while its savepoint barrier is held");
            Assertions.assertFalse(
                    savepointFuture.isDone(),
                    "the savepoint request must not have completed while its barrier is held");
            Assertions.assertTrue(
                    savepointCheckpointId >= baselineNextCheckpointId,
                    "the savepoint must be allocated from the checkpoint counter at or after the"
                            + " baseline "
                            + baselineNextCheckpointId
                            + " but was "
                            + savepointCheckpointId);

            // 5. Record the old master's id boundary while the savepoint barrier is held. The
            //    counter moves exactly past the held savepoint id, and no other checkpoint can be
            //    allocated or completed while this barrier is unacknowledged, so every id up to
            //    this boundary belongs to the old master and nothing at or above it can be an
            //    old-master checkpoint.
            long oldOwnerNextCheckpointId = checkpointCounter(finalActiveMaster, finalJobId);
            Assertions.assertEquals(
                    savepointCheckpointId + 1,
                    oldOwnerNextCheckpointId,
                    "the checkpoint counter must have advanced exactly past the held savepoint id "
                            + savepointCheckpointId);
            JobPipelineCheckpointData lastOldOwnerCheckpoint = latestCheckpoint(client, finalJobId);
            Assertions.assertNotNull(
                    lastOldOwnerCheckpoint,
                    "the last completed checkpoint of the old master must still be readable");
            Assertions.assertTrue(
                    lastOldOwnerCheckpoint.getCheckpointId() < savepointCheckpointId,
                    "no checkpoint of the old master can be newer than the held savepoint id "
                            + savepointCheckpointId
                            + " but the latest stored one was "
                            + lastOldOwnerCheckpoint.getCheckpointId());
            Assertions.assertTrue(
                    savepointData(client, finalJobId).isEmpty(),
                    "an in-flight savepoint must not be readable as a stored savepoint yet");

            // WARN on purpose: the module's test logging keeps the root logger at WARN, and these
            // ids are the evidence that the interrupted checkpoint was the requested savepoint.
            log.warn(
                    "Parked the specific savepoint barrier {} at the sink; killing the active master"
                            + " {} now: jobId={}, lastCompletedCheckpointId={}, baselineNextCheckpointId={},"
                            + " oldOwnerNextCheckpointId={}, savepointRequestDone={}",
                    savepointCheckpointId,
                    finalActiveMaster.getCluster().getLocalMember().getAddress(),
                    finalJobId,
                    lastCompletedCheckpointId,
                    baselineNextCheckpointId,
                    oldOwnerNextCheckpointId,
                    savepointFuture.isDone());
            activeMaster.shutdown();
            if (activeMaster == masterNode1) {
                masterNode1 = null;
            } else {
                masterNode2 = null;
            }

            // 6. The surviving master takes the cluster over; the dedicated worker keeps running.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            finalSurvivingMaster.getCluster().getMembers().size()));

            // 7. The old master is gone, so the held barrier can never be completed by it. Let the
            //    parked task go: its acknowledgement now belongs to a master that no longer exists.
            SavepointBarrierHoldGate.release(holdKey);

            // 8. The recovered job must leave DOING_SAVEPOINT and run again instead of getting
            //    stuck in the interrupted savepoint state.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus()));
            log.warn(
                    "Job {} is RUNNING again on the surviving master {}",
                    finalJobId,
                    finalSurvivingMaster.getCluster().getLocalMember().getAddress());

            // 9. The surviving master must complete a NEW general checkpoint beyond every id the
            //    old owner allocated, not merely one newer than the value sampled before the
            //    savepoint: a checkpoint the old master completed just before the shutdown, or an
            //    id it allocated for a periodic trigger, cannot satisfy this bound.
            Awaitility.await()
                    .atMost(NEW_CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobPipelineCheckpointData latest =
                                        latestCheckpoint(client, finalJobId);
                                Assertions.assertNotNull(
                                        latest,
                                        "a checkpoint should complete after the master switch");
                                Assertions.assertTrue(
                                        latest.getCheckpointId() >= oldOwnerNextCheckpointId,
                                        "the surviving master must complete a general checkpoint"
                                                + " with an id at or beyond "
                                                + oldOwnerNextCheckpointId
                                                + " (the next id the old owner would have"
                                                + " allocated) but the latest stored checkpoint was "
                                                + latest.getCheckpointId());
                            });
            JobPipelineCheckpointData newCheckpoint = latestCheckpoint(client, finalJobId);
            Assertions.assertNotNull(
                    newCheckpoint,
                    "the new general checkpoint of the surviving master is readable");
            log.warn(
                    "Surviving master completed general checkpoint {} of job {}, at or beyond the old"
                            + " owner's next id {}",
                    newCheckpoint.getCheckpointId(),
                    finalJobId,
                    oldOwnerNextCheckpointId);

            // 10. The interrupted savepoint must not be published.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                List<JobPipelineCheckpointData> storedSavepoints =
                                        savepointData(client, finalJobId);
                                Assertions.assertNotNull(
                                        storedSavepoints,
                                        "savepoint data should be readable after the failover");
                                Assertions.assertTrue(
                                        storedSavepoints.isEmpty(),
                                        "the interrupted savepoint must not be stored");
                            });

            // 11. The recovered job must stay operable: it can still be cancelled to a terminal
            //     state, and the interrupted savepoint still must not surface afterwards.
            cancelJobBounded(client, finalJobId);
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            job.getJobStatus(),
                                            "the recovered job must reach a terminal state after"
                                                    + " the cancel request"));
            Assertions.assertTrue(
                    savepointData(client, finalJobId).isEmpty(),
                    "cancelling the recovered job must not expose the interrupted savepoint");
        } finally {
            // The gate owns the parked task thread: release it before any member is torn down,
            // otherwise a parked task could delay the shutdown of the whole cluster.
            SavepointBarrierHoldGate.clear(holdKey);
            cancelJobQuietly(engineClient, jobId);
            closeClientQuietly(engineClient);
            shutdownQuietly(masterNode1);
            shutdownQuietly(masterNode2);
            shutdownQuietly(workerNode);
            restoreDeployModeQuietly(previousDeployMode);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /**
     * Creates the job config from the template, binding the hold sink to the gate of this run.
     *
     * @return path of the rendered job config file
     */
    private static String createJobConfig(String testCaseName, String holdKey) throws IOException {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_HOLD_KEY, holdKey);
        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                CONF_TEMPLATE_FILE, valueMap, targetConfigFilePath);
        return targetConfigFilePath;
    }

    private static CoordinatorService getCoordinatorService(HazelcastInstanceImpl masterNode) {
        return getSeaTunnelServer(masterNode).getCoordinatorService();
    }

    private static SeaTunnelServer getSeaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Returns the master node whose coordinator service is active, i.e. the one that owns the job
     * master and that must be killed to switch the cluster to the other master.
     */
    private static HazelcastInstanceImpl awaitActiveMaster(HazelcastInstanceImpl... masters) {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        isAnyCoordinatorActive(masters),
                                        "No master node has an active coordinator service"));
        for (HazelcastInstanceImpl master : masters) {
            if (getSeaTunnelServer(master).getCoordinatorService().isCoordinatorActive()) {
                return master;
            }
        }
        throw new AssertionError("No active master found");
    }

    private static boolean isAnyCoordinatorActive(HazelcastInstanceImpl... masters) {
        for (HazelcastInstanceImpl master : masters) {
            if (getSeaTunnelServer(master).getCoordinatorService().isCoordinatorActive()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Waits until the sink parks the barrier of the savepoint that was requested, and returns that
     * savepoint checkpoint id.
     *
     * <p>The gate is armed before the savepoint request and parks the first barrier that reaches
     * the sink. That barrier is normally the savepoint one. It can, in a narrow race, be a periodic
     * checkpoint that was allocated between the counter baseline and the savepoint allocation; such
     * a barrier is not the savepoint barrier, so it is released again (which also lets the waiting
     * savepoint allocate its id) and the next parked barrier is examined.
     */
    private static long awaitSavepointBarrierHeld(
            HazelcastInstanceImpl master,
            long jobId,
            String holdKey,
            long baselineNextCheckpointId,
            PassiveCompletableFuture<Void> savepointFuture) {
        long deadlineNanos =
                System.nanoTime() + TimeUnit.SECONDS.toNanos(SAVEPOINT_BARRIER_TIMEOUT_SECONDS);
        while (true) {
            long remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime());
            if (remainingMillis <= 0) {
                Assertions.fail(
                        "no savepoint barrier was parked at the sink within "
                                + SAVEPOINT_BARRIER_TIMEOUT_SECONDS
                                + "s; parked barrier id="
                                + SavepointBarrierHoldGate.heldCheckpointId(holdKey)
                                + ", holding writers="
                                + SavepointBarrierHoldGate.holdingWriters(holdKey)
                                + ", savepoint request done="
                                + savepointFuture.isDone());
            }
            long heldCheckpointId =
                    SavepointBarrierHoldGate.awaitHeldCheckpointId(
                            holdKey, 0L, Math.min(remainingMillis, 1000L));
            if (heldCheckpointId < 0) {
                continue;
            }
            Long savepointCheckpointId =
                    awaitInProgressSavepointCheckpointId(
                            master, jobId, SAVEPOINT_ID_VISIBILITY_TIMEOUT_MILLIS);
            if (savepointCheckpointId != null && savepointCheckpointId == heldCheckpointId) {
                return heldCheckpointId;
            }
            log.warn(
                    "The checkpoint barrier parked at the sink (id={}) is not the savepoint barrier"
                            + " (in-progress savepoint id={}, baseline next id={}); releasing it and"
                            + " waiting for the savepoint barrier",
                    heldCheckpointId,
                    savepointCheckpointId,
                    baselineNextCheckpointId);
            SavepointBarrierHoldGate.releaseCurrent(holdKey);
        }
    }

    /**
     * Waits up to {@code timeoutMillis} for the checkpoint id of the savepoint checkpoint that is
     * in progress, or returns {@code null} when there is none (because the savepoint has not been
     * allocated yet, since another checkpoint is still pending).
     */
    private static Long awaitInProgressSavepointCheckpointId(
            HazelcastInstanceImpl master, long jobId, long timeoutMillis) {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            Long inProgressSavepointId = readInProgressSavepointCheckpointId(master, jobId);
            if (inProgressSavepointId != null) {
                return inProgressSavepointId;
            }
            if (System.nanoTime() >= deadlineNanos) {
                return null;
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
    }

    /**
     * Reads the checkpoint id of the savepoint checkpoint the active master is currently executing,
     * or {@code null} when no savepoint checkpoint is in progress.
     *
     * <p>The checkpoint overview is the master's own record of the checkpoints it triggered, so the
     * entry carries the checkpoint type: only a {@code SAVEPOINT_TYPE} entry identifies the barrier
     * of a savepoint request, while a periodic checkpoint that happened to be in flight is {@code
     * CHECKPOINT_TYPE}. The overview is published through the checkpoint overview state store
     * before the barrier of that checkpoint is dispatched, and transient lookup failures are
     * reported as {@code null} so callers simply retry.
     */
    private static Long readInProgressSavepointCheckpointId(
            HazelcastInstanceImpl master, long jobId) {
        try {
            CheckpointMonitorService monitorService =
                    getSeaTunnelServer(master).getCheckpointMonitorService();
            if (monitorService == null) {
                return null;
            }
            CheckpointOverview overview = monitorService.getOverview(jobId).orElse(null);
            if (overview == null) {
                return null;
            }
            PipelineCheckpointOverview pipeline = overview.getPipelines().get(PIPELINE_ID);
            if (pipeline == null) {
                return null;
            }
            for (InProgressCheckpoint checkpoint : pipeline.getInProgress()) {
                if (checkpoint.getCheckpointType() != null
                        && checkpoint.getCheckpointType().isSavepoint()) {
                    return checkpoint.getCheckpointId();
                }
            }
            return null;
        } catch (RuntimeException e) {
            log.debug("Checkpoint overview is not readable yet: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Returns the latest restore-eligible checkpoint of the job's single pipeline, or {@code null}
     * while it is unavailable (for example while the cluster is electing a new master). Returning
     * {@code null} instead of throwing keeps this helper usable inside an Awaitility block:
     * Awaitility only retries on {@link AssertionError}, so a transport exception would otherwise
     * abort the poll on its first invocation.
     */
    private static JobPipelineCheckpointData latestCheckpoint(SeaTunnelClient client, long jobId) {
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            return checkpoints == null || checkpoints.isEmpty() ? null : checkpoints.get(0);
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    private static List<JobPipelineCheckpointData> savepointData(
            SeaTunnelClient client, long jobId) {
        try {
            return client.getJobClient().getCheckpointData(jobId, RestoreMode.SAVEPOINT);
        } catch (Exception e) {
            log.debug("Savepoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Reads the per-pipeline checkpoint id counter. It stores the id the next checkpoint will get,
     * so a value of {@code savepointId + 1} proves the savepoint allocation is the newest one.
     */
    private static long checkpointCounter(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = getSeaTunnelServer(masterNode);
        CounterStateStore<String> checkpointCounterStore =
                server.getEngineContext().getStateStores().checkpointCounterStore();
        Long counter =
                checkpointCounterStore.get(
                        StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, PIPELINE_ID));
        return counter == null ? 0L : counter;
    }

    /**
     * Cancels the job on a test-owned daemon executor and waits at most {@link
     * #CLEANUP_CANCEL_TIMEOUT_SECONDS}, propagating a timeout on the main path.
     *
     * <p>{@link org.apache.seatunnel.engine.client.job.ClientJobProxy#cancelJob()} joins the
     * coordinator response without any test-controlled timeout. Running it here keeps a failover
     * that leaves the cancel response pending from blocking the terminal assertion and the
     * teardown.
     */
    private static void cancelJobBounded(SeaTunnelClient client, long jobId) throws Exception {
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "interrupted-savepoint-failover-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cancelExecutor
                    .submit(
                            () -> {
                                client.getJobClient().cancelJob(jobId);
                                return null;
                            })
                    .get(CLEANUP_CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    /** Cancels the job with a bounded wait, so a stuck cancellation cannot block the teardown. */
    private static void cancelJobQuietly(SeaTunnelClient client, Long jobId) {
        if (client == null || jobId == null) {
            return;
        }
        try {
            cancelJobBounded(client, jobId);
        } catch (Throwable t) {
            log.warn(
                    "Failed to cancel job {} during teardown: {}",
                    jobId,
                    ExceptionUtils.getMessage(t));
        }
    }

    private static void closeClientQuietly(SeaTunnelClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (Throwable t) {
            log.warn("Failed to close the engine client during teardown: {}", t.getMessage());
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Throwable t) {
            log.warn("Failed to shut down a cluster member during teardown: {}", t.getMessage());
        }
    }

    private static void restoreDeployModeQuietly(DeployMode previousDeployMode) {
        try {
            Common.setDeployMode(previousDeployMode);
        } catch (Throwable t) {
            log.warn("Failed to restore the deploy mode during teardown: {}", t.getMessage());
        }
    }
}
