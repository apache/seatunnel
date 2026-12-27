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
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end regression coverage for a savepoint restore that cannot be admitted because the fixed
 * slot pool is already taken while the scheduling strategy is {@code REJECT}.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A restore is a normal job admission
 * once the client has resolved the source savepoint, so under {@code REJECT} a restore that cannot
 * get slots must end as a terminal {@code FAILED} carrying the resource error, exactly like a fresh
 * submission: the client must not be left waiting on a job that will never be scheduled, the failed
 * {@link JobMaster} must be removed from the coordinator instead of lingering as a zombie, the
 * attempt must not touch the stored savepoint, and it must not poison the job id for a later retry
 * once capacity is available. The client-side restore path and the savepoint payload add several
 * steps that a fresh-submit-only admission guard would not cover.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SplitClusterFaultToleranceIT} and
 * the pending-job tests drive {@code REJECT} with a fresh submission. {@code
 * SaturatedSlotPoolRestoreIT} saturates a fixed pool but fails a running pipeline in place, so the
 * restore never crosses admission, and the savepoint-admission coverage of the pending queue runs
 * with the default {@code WAIT} strategy, where the correct answer is to stay {@code PENDING}. No
 * test submits a savepoint restore against a full pool under {@code REJECT} and then retries it
 * after freeing the pool.
 *
 * <p><b>How the contract is pinned.</b> An in-JVM master/worker cluster runs with {@code
 * dynamic-slot=false}, {@code slot-num=2} and {@code schedule-strategy=REJECT}. A streaming job
 * creates a real savepoint and stops. A second streaming job then owns both fixed slots. While the
 * pool is saturated, the same savepoint is restored: the submission must resolve, the job must
 * reach {@code FAILED} (not stay {@code PENDING}/{@code RUNNING}), the coordinator must drop its
 * {@code JobMaster}, and the savepoint must still be stored. After the holder is cancelled and the
 * pool is empty again, the identical restore must be admitted, reach {@code RUNNING}, and continue
 * the checkpoint id sequence above the savepoint id, which proves the retry used the savepoint
 * rather than starting a fresh job.
 */
@Slf4j
public class RejectedSavepointRestoreIT {

    /** Streaming fixture with two fixed-slot task groups at parallelism 1. */
    private static final String CONF_FILE = "stream_fake_to_console_savepoint_reject.conf";

    /** Fixed slots on the only worker; one streaming job owns the whole pool. */
    private static final int SLOT_NUM = 2;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;

    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180L;

    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 120L;

    private static final long CONTROL_CALL_TIMEOUT_SECONDS = 180L;

    @Test
    public void testRejectedSavepointRestoreIsTerminalAndRetryable() throws Exception {
        String testClusterName = "RejectedSavepointRestoreIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        try {
            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = TestUtils.getResource(CONF_FILE);
            JobConfig sourceJobConfig = new JobConfig();
            sourceJobConfig.setName("savepoint-restore-reject-source");
            JobConfig holderJobConfig = new JobConfig();
            holderJobConfig.setName("savepoint-restore-reject-holder");

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            // Establish a real recovery point on a running job, then release its slots.
            ClientJobProxy sourceProxy =
                    engineClient
                            .createExecutionContext(
                                    confPath, sourceJobConfig, getSeaTunnelConfig(testClusterName))
                            .execute();
            long savepointSourceJobId = sourceProxy.getJobId();
            awaitJobStatus(sourceProxy, JobStatus.RUNNING);
            awaitLatestCheckpointAbove(masterNode, savepointSourceJobId, 0L);
            savepointWithinBudget(engineClient, savepointSourceJobId);
            awaitJobStatus(sourceProxy, JobStatus.SAVEPOINT_DONE);
            awaitJobMasterRemoved(masterNode, savepointSourceJobId);
            long savepointId = awaitLatestSavepointId(jobClient, savepointSourceJobId);
            awaitEmptyPool(workerNode);
            log.warn(
                    "Source job {} completed savepoint {} and released the pool",
                    savepointSourceJobId,
                    savepointId);

            // Occupy the whole fixed pool with a second, unrelated streaming job.
            ClientJobProxy holderProxy =
                    engineClient
                            .createExecutionContext(
                                    confPath, holderJobConfig, getSeaTunnelConfig(testClusterName))
                            .execute();
            long holderJobId = holderProxy.getJobId();
            awaitJobStatus(holderProxy, JobStatus.RUNNING);
            awaitSaturatedPool(workerNode);
            log.warn("Holder job {} owns the whole fixed slot pool", holderJobId);

            // Restore the savepoint while no slot is free under the REJECT strategy.
            ClientJobProxy rejectedProxy =
                    engineClient
                            .restoreExecutionContext(
                                    confPath,
                                    sourceJobConfig,
                                    getSeaTunnelConfig(testClusterName),
                                    savepointSourceJobId)
                            .execute();
            Assertions.assertEquals(
                    savepointSourceJobId,
                    rejectedProxy.getJobId(),
                    "A savepoint restore must keep the source job id");
            awaitJobStatus(rejectedProxy, JobStatus.FAILED);
            // The restore must have been rejected by the scheduler for the missing slot, not by an
            // unrelated early restore failure that happens to end in FAILED as well. The terminal
            // result carries the coordinator's own failure reason and joins a separate completion
            // RPC, so it is read under the same control-call deadline as the other client calls.
            JobResult rejectedResult =
                    callWithinBudget(
                            "terminal result read",
                            savepointSourceJobId,
                            rejectedProxy::waitForJobCompleteV2);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    rejectedResult.getStatus(),
                    "The resource-rejected restore must resolve as FAILED");
            Assertions.assertNotNull(
                    rejectedResult.getError(),
                    "A restore rejected for lack of slots must report a failure reason");
            Assertions.assertTrue(
                    rejectedResult.getError().contains("NoEnoughResourceException"),
                    "The rejected restore must fail on the missing slot, but the error was: "
                            + rejectedResult.getError());
            awaitJobMasterRemoved(masterNode, savepointSourceJobId);
            Assertions.assertTrue(
                    savepointIds(jobClient, savepointSourceJobId).contains(savepointId),
                    "A rejected restore must keep the savepoint it was started from, but the"
                            + " stored savepoints are "
                            + savepointIds(jobClient, savepointSourceJobId));
            awaitSaturatedPool(workerNode);
            log.warn(
                    "Restore of savepoint {} was rejected as FAILED and left the pool untouched",
                    savepointId);

            // Free the pool, then the identical restore must be admitted and resume the savepoint.
            cancelWithinBudget(jobClient, holderJobId);
            awaitJobStatus(holderProxy, JobStatus.CANCELED);
            awaitJobMasterRemoved(masterNode, holderJobId);
            awaitEmptyPool(workerNode);

            ClientJobProxy retriedProxy =
                    engineClient
                            .restoreExecutionContext(
                                    confPath,
                                    sourceJobConfig,
                                    getSeaTunnelConfig(testClusterName),
                                    savepointSourceJobId)
                            .execute();
            awaitJobStatus(retriedProxy, JobStatus.RUNNING);
            awaitLatestCheckpointAbove(masterNode, savepointSourceJobId, savepointId);
            Assertions.assertTrue(
                    savepointIds(jobClient, savepointSourceJobId).contains(savepointId),
                    "The retried restore must still see the savepoint it resumed from");

            cancelWithinBudget(jobClient, savepointSourceJobId);
            awaitJobStatus(retriedProxy, JobStatus.CANCELED);
            awaitJobMasterRemoved(masterNode, savepointSourceJobId);
            awaitEmptyPool(workerNode);
        } finally {
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (workerNode != null) {
                        workerNode.shutdown();
                    }
                } finally {
                    if (masterNode != null) {
                        masterNode.shutdown();
                    }
                }
            }
        }
    }

    private static void savepointWithinBudget(SeaTunnelClient engineClient, long jobId)
            throws Exception {
        runControlCallWithinBudget(
                "stop-with-savepoint", jobId, () -> engineClient.savePointJob(jobId));
    }

    private static void cancelWithinBudget(JobClient jobClient, long jobId) throws Exception {
        runControlCallWithinBudget("cancel", jobId, () -> jobClient.cancelJob(jobId));
    }

    private static void runControlCallWithinBudget(
            String callName, long jobId, ControlCall controlCall) throws Exception {
        callWithinBudget(
                callName,
                jobId,
                () -> {
                    controlCall.run();
                    return null;
                });
    }

    /**
     * Runs a control call on a test-owned daemon executor and returns its value, failing the test
     * when the call does not return within {@link #CONTROL_CALL_TIMEOUT_SECONDS}.
     *
     * <p>The client terminal-result read joins a coordinator RPC, so an unanswered request must not
     * leave the fixture waiting forever: a timeout has to fail the test so the regression is
     * diagnosable instead of looking like a hung build.
     */
    private static <T> T callWithinBudget(String callName, long jobId, Callable<T> call)
            throws Exception {
        ExecutorService controlExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "rejected-savepoint-restore-" + callName + "-" + jobId);
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<T> control = controlExecutor.submit(call);
            try {
                return control.get(CONTROL_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                control.cancel(true);
                throw new AssertionError(
                        "The "
                                + callName
                                + " for job "
                                + jobId
                                + " did not return within "
                                + CONTROL_CALL_TIMEOUT_SECONDS
                                + " s",
                        timeout);
            }
        } finally {
            controlExecutor.shutdownNow();
        }
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobProxy.getJobStatus(),
                                        "Waiting for job status " + expected));
    }

    private static void awaitLatestCheckpointAbove(
            HazelcastInstanceImpl masterNode, long jobId, long minimumExclusive) {
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        latestCompletedCheckpointId(masterNode, jobId)
                                                > minimumExclusive,
                                        "Waiting for a completed checkpoint above "
                                                + minimumExclusive
                                                + ", latest is "
                                                + latestCompletedCheckpointId(masterNode, jobId)));
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(masterNode, jobId),
                                        "The terminal job's master must be dropped by the"
                                                + " coordinator"));
    }

    private static long awaitLatestSavepointId(JobClient jobClient, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        savepointIds(jobClient, jobId).isEmpty(),
                                        "No savepoint data was stored for job " + jobId));
        return savepointIds(jobClient, jobId).stream()
                .mapToLong(Long::longValue)
                .max()
                .orElseThrow(() -> new AssertionError("No savepoint data was stored"));
    }

    private static List<Long> savepointIds(JobClient jobClient, long jobId) {
        return jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT).stream()
                .map(JobPipelineCheckpointData::getCheckpointId)
                .collect(Collectors.toList());
    }

    private static long latestCompletedCheckpointId(HazelcastInstanceImpl masterNode, long jobId) {
        CheckpointOverview overview = checkpointOverview(masterNode, jobId);
        if (overview == null) {
            return -1L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getLatestCompleted)
                .filter(info -> info != null)
                .mapToLong(CheckpointInfo::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    private static CheckpointOverview checkpointOverview(
            HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        if (server.getEngineContext() == null) {
            return null;
        }
        return server.getEngineContext()
                .getStateStores()
                .auxiliary()
                .checkpointOverviewStateStore()
                .get(jobId);
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static void awaitSaturatedPool(HazelcastInstanceImpl worker) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(worker);
                            Assertions.assertEquals(
                                    SLOT_NUM,
                                    profile.getAssignedSlots().length,
                                    "The fixed pool must be fully assigned");
                            Assertions.assertEquals(
                                    0,
                                    profile.getUnassignedSlots().length,
                                    "No fixed slot may stay unassigned while the job holds the"
                                            + " whole pool");
                            Assertions.assertEquals(
                                    0L,
                                    profile.getUnassignedResource().getHeapMemory().getBytes(),
                                    "The pool must have no unassigned heap left: "
                                            + profile.getUnassignedResource());
                        });
    }

    private static void awaitEmptyPool(HazelcastInstanceImpl worker) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(worker);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "A terminal job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    SLOT_NUM,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                        });
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl worker) {
        SeaTunnelServer server = seaTunnelServer(worker);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expected) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, node.getCluster().getMembers().size()));
    }

    private static void awaitWorkersRegistered(
            HazelcastInstanceImpl masterNode, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(masterNode);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(java.util.Collections.emptyMap()),
                                    "Waiting for every worker to register its slots");
                        });
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.REJECT);
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /** A synchronous client control call. */
    private interface ControlCall {
        void run() throws Exception;
    }
}
