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
import org.apache.seatunnel.engine.e2e.checkpointnotify.GateCheckpointNotifySink;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Guards the job lifecycle contract behind apache/seatunnel#14366 (same monitor cycle as #14370): a
 * cancellation that is requested while a checkpoint completion notification fails must still drive
 * the job to a terminal state and give its slots back.
 *
 * <p>The engine completes a periodic checkpoint under the checkpoint coordinator monitor ({@code
 * CheckpointCoordinator#completePendingCheckpoint} is synchronized) and reports the completion to
 * the tasks with {@code CheckpointFinishedOperation}. When that report fails, the coordinator calls
 * {@code SubPlan#handleCheckpointError} to cancel the pipeline. A cancellation requested at the
 * same moment walks the opposite direction: {@code SubPlan#cancelPipeline} holds the SubPlan
 * monitor and waits for the coordinator monitor. A pre-fix engine ends up in a permanent monitor
 * cycle: the cancellation never returns, the job never becomes CANCELED and its fixed slots are
 * never released, so no follow-up job can run on them.
 *
 * <p>The {@link GateCheckpointNotifySink} fixture parks the first real checkpoint completion report
 * on a test gate (the master waits for the RPC while holding the coordinator monitor), lets the
 * cancellation arrive, and then fails the report on command. The test observes the monitor cycle
 * with {@code ThreadMXBean#findDeadlockedThreads} for diagnostics only; the real contract
 * assertions are engine-level: the job reaches CANCELED, the cancellation call returns, and a
 * follow-up job can run on the released fixed slots.
 */
@Slf4j
public class CancelRacesCheckpointNotifyFailureIT {

    private static final String GATED_JOB_CONFIG_FILE =
            "cancel_races_checkpoint_notify_streaming_gate_sink.conf";

    private static final String RECOVERY_JOB_CONFIG_FILE =
            "cancel_races_checkpoint_notify_recovery_console.conf";

    private static final String TEST_CASE_NAME = "CancelRacesCheckpointNotifyFailureIT";

    /**
     * Exactly the slot demand of the gated job (source task, sink writer task and sink aggregated
     * committer task on a parallelism-1 pipeline), so the cancelled job owns the whole fixed pool
     * and the follow-up job can only run if the slots were really released.
     */
    private static final int SLOT_POOL_SIZE = 3;

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private boolean originalDynamicSlot;
    private int originalSlotNum;

    @BeforeEach
    void setupCluster() {
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        originalDynamicSlot =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig().isDynamicSlot();
        originalSlotNum = seaTunnelConfig.getEngineConfig().getSlotServiceConfig().getSlotNum();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(TEST_CASE_NAME));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A fixed pool sized exactly to the gated job's slot demand makes the resource contract
        // observable: the cancelled job holds the whole pool, so the follow-up job can only run
        // if the engine really released the slots.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_POOL_SIZE);
        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        // The job submission races the worker's slot registration on a fresh node, so wait until
        // the coordinator service is active and the ResourceManager actually sees the whole fixed
        // pool as free before submitting.
        ResourceManager resourceManager = getCoordinatorService(node).getResourceManager();
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    getCoordinatorService(node).isCoordinatorActive(),
                                    "the coordinator service must be active");
                            Assertions.assertEquals(
                                    SLOT_POOL_SIZE,
                                    resourceManager.getUnassignedSlots(null).size(),
                                    "the fixed slot pool must be fully registered");
                        });
    }

    @AfterEach
    void teardownCluster() {
        GateCheckpointNotifySink.reset();
        if (engineClient != null) {
            engineClient.close();
        }
        if (node != null) {
            node.shutdown();
        }
        // The engine config is a JVM-wide singleton shared by every engine IT in this fork, so
        // restore the slot service settings this test changed.
        seaTunnelConfig
                .getEngineConfig()
                .getSlotServiceConfig()
                .setDynamicSlot(originalDynamicSlot);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(originalSlotNum);
    }

    @Test
    public void testCancelReachesTerminalStateWhenCheckpointNotifyFails() throws Exception {
        GateCheckpointNotifySink.reset();
        CountDownLatch commitGate = new CountDownLatch(1);
        // Arm the gate before submission so the FIRST real checkpoint completion report parks on
        // it while the master holds the checkpoint coordinator monitor inside notifyCompleted.
        GateCheckpointNotifySink.armGate(commitGate);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(TEST_CASE_NAME));
        engineClient = new SeaTunnelClient(clientConfig);

        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(TEST_CASE_NAME + "_gated");
        ClientJobExecutionEnvironment jobExecutionEnv =
                engineClient.createExecutionContext(
                        TestUtils.getResource(GATED_JOB_CONFIG_FILE), jobConfig, seaTunnelConfig);
        ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

        try {
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING,
                                            clientJobProxy.getJobStatus(),
                                            "the gated job must start running"));
            // A real checkpoint is now in the completion-notification phase and the master is
            // waiting for its RPC while holding the checkpoint coordinator monitor.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            GateCheckpointNotifySink.ENTERED_COMMITS.get() >= 1,
                                            "the first checkpoint completion report must reach "
                                                    + "the sink commit"));
            // Give the master a moment to be parked inside the in-flight RPC join.
            Thread.sleep(2000);

            // Request the cancellation off the test thread: on the pre-fix engine this call never
            // returns because its coordinator thread ends up in the monitor cycle.
            CompletableFuture<Void> cancelFuture =
                    CompletableFuture.runAsync(clientJobProxy::cancelJob);

            // Give the cancellation time to reach the checkpoint coordinator monitor while the
            // master is parked in the in-flight completion report.
            Thread.sleep(2000);
            log.info(
                    "cancel requested with gate held, entered commits: {}",
                    GateCheckpointNotifySink.ENTERED_COMMITS.get());

            // Fail the parked completion report. The coordinator now has to run the pipeline
            // cancellation while this cancellation request holds the SubPlan monitor: this is
            // where a pre-fix engine deadlocks.
            GateCheckpointNotifySink.releaseGateWithFailure();

            // Diagnostic only: a pre-fix engine shows the monitor cycle here, a fixed one makes
            // progress. Never thrown, the contract assertions below are the real verdict.
            AtomicReference<String> deadlockInfo =
                    new AtomicReference<>("no monitor cycle seen (engine made progress)");
            long deadline = System.currentTimeMillis() + 10_000L;
            while (System.currentTimeMillis() < deadline) {
                String cycle = findCoordinatorDeadlockCycle();
                if (cycle != null) {
                    deadlockInfo.set(cycle);
                    break;
                }
                Thread.sleep(500);
            }
            log.info("monitor cycle check: {}", deadlockInfo.get());

            // The contract under guard: the job must still reach a terminal state through the
            // requested cancellation. A pre-fix engine deadlocks instead: the cancel thread holds
            // the SubPlan monitor while waiting for the checkpoint coordinator monitor, the
            // coordinator thread holds the coordinator monitor while waiting for the SubPlan
            // monitor, and the job stays CANCELING forever. Whether the fixed engine then reports
            // CANCELED (the cancellation won) or FAILED (the checkpoint error won) is a legitimate
            // race outcome per SubPlan#getPipelineEndState, and a job whose state was already
            // cleaned up while the client polls reports UNKNOWABLE; none of those may hang.
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = clientJobProxy.getJobStatus();
                                Assertions.assertTrue(
                                        status.isEndState(),
                                        String.format(
                                                "job must reach a terminal state after the"
                                                        + " failing checkpoint notify, but was %s;"
                                                        + " %s",
                                                status, deadlockInfo.get()));
                            });
            cancelFuture.get(60, TimeUnit.SECONDS);

            // The fixed slots must be released again: a fresh job on the three-slot pool has to
            // finish even though the cancelled job never completed a pipeline on its own.
            JobConfig recoveryJobConfig = new JobConfig();
            recoveryJobConfig.setName(TEST_CASE_NAME + "_recovery");
            ClientJobExecutionEnvironment recoveryEnv =
                    engineClient.createExecutionContext(
                            TestUtils.getResource(RECOVERY_JOB_CONFIG_FILE),
                            recoveryJobConfig,
                            seaTunnelConfig);
            ClientJobProxy recoveryJobProxy = recoveryEnv.execute();
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED,
                                            recoveryJobProxy.getJobStatus(),
                                            "the follow-up job must run on the released slots"));
        } finally {
            GateCheckpointNotifySink.releaseGateWithFailure();
            try {
                // Cleanup only; bounded so a pre-fix engine that keeps the cancel thread parked
                // cannot hang the test teardown.
                CompletableFuture.runAsync(clientJobProxy::cancelJob).get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                log.warn("cleanup cancel did not complete in time", e);
            }
        }
    }

    /**
     * Returns a human readable description of a monitor cycle that involves a coordinator service
     * thread, or null when no such cycle exists.
     */
    private String findCoordinatorDeadlockCycle() {
        ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
        long[] deadlockedThreads = threadMxBean.findDeadlockedThreads();
        if (deadlockedThreads == null || deadlockedThreads.length == 0) {
            return null;
        }
        ThreadInfo[] deadlockedThreadInfos =
                threadMxBean.getThreadInfo(deadlockedThreads, true, true);
        return Arrays.stream(deadlockedThreadInfos)
                        .filter(threadInfo -> threadInfo != null)
                        .filter(
                                threadInfo ->
                                        threadInfo
                                                .getThreadName()
                                                .contains("seatunnel-coordinator"))
                        .map(this::describeThread)
                        .collect(Collectors.joining("\n"))
                        .isEmpty()
                ? null
                : Arrays.stream(deadlockedThreadInfos)
                        .filter(threadInfo -> threadInfo != null)
                        .filter(
                                threadInfo ->
                                        threadInfo
                                                .getThreadName()
                                                .contains("seatunnel-coordinator"))
                        .map(this::describeThread)
                        .collect(Collectors.joining("\n"));
    }

    private String describeThread(ThreadInfo threadInfo) {
        return String.format(
                "%s waits for %s (held by %s) while holding %s",
                threadInfo.getThreadName(),
                threadInfo.getLockName(),
                threadInfo.getLockOwnerName(),
                Arrays.toString(threadInfo.getLockedMonitors()));
    }

    private static CoordinatorService getCoordinatorService(HazelcastInstanceImpl node) {
        return getSeaTunnelServer(node).getCoordinatorService();
    }

    private static SeaTunnelServer getSeaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }
}
