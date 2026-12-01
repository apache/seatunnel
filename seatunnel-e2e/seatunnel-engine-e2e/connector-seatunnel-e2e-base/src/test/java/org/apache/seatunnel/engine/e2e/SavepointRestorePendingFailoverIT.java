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
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.pendingrestore.PendingRestoreProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * End-to-end regression coverage for the durability of a <b>savepoint restore request that is still
 * waiting for resources when the active master is lost</b>.
 *
 * <p><b>Contract under test.</b> A client savepoint restore reuses the source job id and carries
 * {@code isStartWithSavePoint=true} in the {@link
 * org.apache.seatunnel.engine.core.job.JobImmutableInformation} that the coordinator stores in the
 * cluster-wide job-info IMap. When the restored job cannot be dispatched immediately it sits in the
 * {@code ScheduleStrategy.WAIT} pending queue, and the active master may fail over while it waits.
 * The recovering master rebuilds every live job through {@code
 * CoordinatorService#restoreJobFromMasterActiveSwitch} and re-enqueues it as a pending restore. The
 * restored job must still be the <em>same restore attempt</em>: it may start only when capacity is
 * available, it must resume the sink and source from the savepoint state instead of deploying a
 * fresh writer, it must keep the source job id, and its checkpoint sequence must continue after the
 * savepoint id. The pending queue count must also stay stable, so the failover neither drops the
 * request nor duplicates it.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The restore intent is not a property
 * of the client connection: it only survives the switch inside the persisted immutable job
 * information, and {@code JobMaster#init(..., restart = true)} has to derive the checkpoint restore
 * mode from it again. A regression that reconstructs the job from "whatever is running" (for
 * example dropping the restore flag, or treating a never-started restore as a plain job) produces a
 * job that still reports {@code RUNNING} and still writes rows, so nothing fails loudly: the sink
 * is created with zero restored rows, the source re-reads data that was already committed before
 * the savepoint, and only the output stream shows the duplicate replay. The symmetric regression
 * also matters: a recovering master that re-applies the pending request without its capacity
 * constraint would admit the restore on top of the job that is still holding the slots.
 *
 * <p><b>Why the existing coverage does not reach it.</b>
 *
 * <ul>
 *   <li>{@code SavepointRestoreIT}, {@code SavepointClusterRestartRestoreIT}, {@code
 *       MultiPipelineSavepointRestoreIT} and {@code SavepointRestoreRetryIT} restore on a healthy
 *       active master with free capacity, so the restore is dispatched immediately and never
 *       crosses a master switch while pending.
 *   <li>{@code SplitClusterPendingJobLifecycleFailoverIT} covers plain pending jobs across a master
 *       failover, but those submissions carry no checkpoint state; nothing in them proves that the
 *       restore mode and the savepoint state survive the switch.
 *   <li>{@code SavepointRestoreMasterFailoverIT} and {@code StaleCheckpointRestoreFailoverIT}
 *       switch the master around restores that <em>already started</em> and have their own
 *       checkpoints, a different restore-point selection problem ({@code masterFailoverRestore}
 *       prefers the job's own newest checkpoint).
 *   <li>{@code SavepointPreconditionRecoveryIT}, {@code SavepointBusySourceBarrierIT} and the
 *       savepoint-timeout test all keep the master stable for the whole savepoint request.
 *   <li>No existing E2E asserts that a queued restore request is neither lost nor dispatched
 *       without capacity when the active master dies, or that the eventual start resumes from the
 *       savepoint rather than from scratch.
 * </ul>
 *
 * <p><b>How the contract is pinned.</b> Two masters and one worker with a fixed two-slot pool
 * ({@code dynamic-slot=false}, {@code slot-num=2}) run an in-JVM Zeta cluster. A streaming {@code
 * FakeSource -> PendingRestoreProbeTest} job first completes checkpoints and is stopped with a
 * savepoint. A second, unbounded job then occupies both slots, so the restore of the first job is
 * queued; the test kills the active master while it is queued and requires that the surviving
 * master still reports it as {@code PENDING} in the pending queue for a full observation window. A
 * new worker then provides capacity. The test-only sink reports every writer creation, every writer
 * restore (with the rows count carried by the state) and every checkpoint snapshot, so the test can
 * require that exactly one writer is created, exactly one writer is restored from the savepoint's
 * row count, the rows continue past that count, the periodic checkpoint id after the restore is
 * greater than the savepoint id, and the savepoint record itself is still selectable.
 */
@Slf4j
public class SavepointRestorePendingFailoverIT {

    /** Savepoint source and restore fixture: one STREAMING FakeSource -> probe sink pipeline. */
    private static final String RESTORE_CONF = "pending-restore/stream_fake_to_probe_sink.conf";

    /** Capacity holder: the same pipeline shape, unbounded, with periodic checkpoints disabled. */
    private static final String HOLDER_CONF =
            "pending-restore/stream_fake_to_probe_sink_holder.conf";

    /** The fixture has exactly one pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /**
     * Fixed slots of one worker. One parallel-1 pipeline needs exactly two: the split-enumerator
     * task group plus the chained source/sink task group. The holder therefore saturates the pool,
     * which is what keeps the restore pending.
     */
    private static final int WORKER_SLOT_NUM = 2;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180L;

    /**
     * How long the restored job must stay visibly pending after the failover. The new master has no
     * capacity to give, so any dispatch inside this window means the request was admitted without
     * capacity.
     */
    private static final long PENDING_OBSERVATION_SECONDS = 10L;

    @Test
    public void testQueuedSavepointRestoreSurvivesMasterFailover() throws Exception {
        String testCaseName = "testQueuedSavepointRestoreSurvivesMasterFailover";
        String testClusterName = "SavepointRestorePendingFailoverIT_" + System.nanoTime();
        String probeKey = "pending-restore-probe-" + System.nanoTime();
        String holderProbeKey = "pending-restore-holder-" + System.nanoTime();
        Path confDir = Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime());
        Files.createDirectories(confDir);
        Path restoreConfFile = confDir.resolve("restore.conf");
        Path holderConfFile = confDir.resolve("holder.conf");

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy restoredJob = null;
        ClientJobProxy holderJob = null;

        try {
            Map<String, String> restoreValues = new HashMap<>();
            restoreValues.put("probe_key", probeKey);
            TestUtils.createTestConfigFileFromTemplate(
                    RESTORE_CONF, restoreValues, restoreConfFile.toString());
            Map<String, String> holderValues = new HashMap<>();
            holderValues.put("probe_key", holderProbeKey);
            TestUtils.createTestConfigFileFromTemplate(
                    HOLDER_CONF, holderValues, holderConfFile.toString());

            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            clusterConfig(testClusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            clusterConfig(testClusterName));
            workerNode1 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            clusterConfig(testClusterName));
            awaitClusterSize(masterNode1, 3);
            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            awaitWorkersRegistered(activeMaster, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();
            SeaTunnelConfig clientEngineConfig = clusterConfig(testClusterName);

            // ---- Phase 1: run the source job and stop it with a savepoint -------------------
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobProxy sourceJob =
                    engineClient
                            .createExecutionContext(
                                    restoreConfFile.toString(), jobConfig, clientEngineConfig)
                            .execute();
            long jobId = sourceJob.getJobId();
            awaitJobStatus(sourceJob, JobStatus.RUNNING);

            PendingRestoreProbe.Recorder recorder = PendingRestoreProbe.recorder(probeKey);
            Assertions.assertEquals(
                    1,
                    recorder.createCount(),
                    "The source job must start with exactly one writer created from scratch");
            awaitSnapshotCount(recorder, 2);

            JobPipelineCheckpointData periodicBeforeSavepoint =
                    awaitCheckpoint(
                            jobClient,
                            jobId,
                            RestoreMode.CHECKPOINT,
                            0L,
                            "periodic checkpoint before the savepoint");
            awaitSavepoint(engineClient, jobId);
            awaitJobStatus(sourceJob, JobStatus.SAVEPOINT_DONE);

            JobPipelineCheckpointData savepoint =
                    awaitCheckpoint(
                            jobClient,
                            jobId,
                            RestoreMode.SAVEPOINT,
                            periodicBeforeSavepoint.getCheckpointId(),
                            "savepoint");
            long savepointId = savepoint.getCheckpointId();
            PendingRestoreProbe.Snapshot savepointSnapshot =
                    recorder.snapshots().get(recorder.snapshots().size() - 1);
            Assertions.assertEquals(
                    savepointId,
                    savepointSnapshot.getCheckpointId(),
                    "The last writer snapshot must be the savepoint checkpoint that stops the job");
            long savepointRows = savepointSnapshot.getRows();
            Assertions.assertTrue(
                    savepointRows > 0,
                    "The savepoint must carry a non-empty sink state, but the writer snapshotted "
                            + savepointRows
                            + " rows");

            // The restore submission is a no-op while the finished JobMaster is still resident, so
            // wait for the terminal cleanup before asking the coordinator to restore the job id.
            awaitJobMasterReleased(activeMaster, jobId);

            // ---- Phase 2: a second job saturates the fixed pool ----------------------------
            JobConfig holderConfig = new JobConfig();
            holderConfig.setName(testCaseName + "-holder");
            holderJob =
                    engineClient
                            .createExecutionContext(
                                    holderConfFile.toString(), holderConfig, clientEngineConfig)
                            .execute();
            awaitJobStatus(holderJob, JobStatus.RUNNING);

            // ---- Phase 3: the savepoint restore has to wait in the pending queue -----------
            JobConfig restoreJobConfig = new JobConfig();
            restoreJobConfig.setName(testCaseName);
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    restoreConfFile.toString(),
                                    restoreJobConfig,
                                    clientEngineConfig,
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the source job id");
            awaitJobStatus(restoredJob, JobStatus.PENDING);
            assertPendingQueueContainsJob(activeMaster, jobId, 1);
            Assertions.assertEquals(
                    1,
                    recorder.openCount(),
                    "A pending restore must not deploy a writer before it owns resources");

            // ---- Phase 4: the active master dies while the restore is queued ---------------
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            activeMaster.shutdown();
            awaitElectionCompleted(standbyMaster, 2);
            HazelcastInstanceImpl recoveredActive =
                    waitAndFindActiveMaster(masterNode1, masterNode2);
            Assertions.assertSame(
                    standbyMaster, recoveredActive, "The standby master must take over");

            ClientJobProxy restoredAfterFailover =
                    engineClient.createJobClient().getJobProxy(jobId);
            assertPendingQueueContainsJob(recoveredActive, jobId, 1);
            Awaitility.await()
                    .during(PENDING_OBSERVATION_SECONDS, TimeUnit.SECONDS)
                    .atMost(PENDING_OBSERVATION_SECONDS + 15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                assertPendingQueueContainsJob(recoveredActive, jobId, 1);
                                Assertions.assertEquals(
                                        JobStatus.PENDING,
                                        restoredAfterFailover.getJobStatus(),
                                        "The recovered master must not dispatch a resource-less"
                                                + " restore");
                            });
            Assertions.assertEquals(
                    1,
                    recorder.openCount(),
                    "The restore attempt must still be undeployed after the master failover");

            // ---- Phase 5: new capacity admits the restore --------------------------------
            workerNode2 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            clusterConfig(testClusterName));
            awaitClusterSize(recoveredActive, 3);
            awaitWorkersRegistered(recoveredActive, 2);
            awaitJobStatus(restoredAfterFailover, JobStatus.RUNNING);
            assertPendingQueueNotContainsJob(recoveredActive, jobId);

            // The holder must still own the pool it had before the failover; otherwise this run
            // would not prove that the restore waited for *new* capacity.
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    jobClient.getJobProxy(holderJob.getJobId()).getJobStatus(),
                    "The holder job must survive the master failover in RUNNING state");

            // ---- Phase 6: the restored job resumed from the savepoint, not from scratch ----
            // A from-scratch redeployment opens a second writer created without state, so this
            // has to fail even before the restore open is observed.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            recorder.createCount(),
                                            "The restored attempt must not create a second fresh"
                                                    + " writer"));
            awaitRestoreOpen(recorder);
            Assertions.assertEquals(
                    1,
                    recorder.restoreCount(),
                    "The restored attempt must recreate the writer from the checkpoint state");
            long restoredRows = recorder.restoredRows().get(0);
            Assertions.assertEquals(
                    savepointRows,
                    restoredRows,
                    "The restored writer must resume from the savepoint's writer state");
            log.warn(
                    "Job {} restored from savepoint {} with {} rows after the pending restore"
                            + " crossed a master failover",
                    jobId,
                    savepointId,
                    restoredRows);

            awaitRowsBeyond(recorder, restoredRows + 20);

            JobPipelineCheckpointData checkpointAfterRestore =
                    awaitCheckpoint(
                            jobClient,
                            jobId,
                            RestoreMode.CHECKPOINT,
                            savepointId,
                            "periodic checkpoint of the restored job");
            Assertions.assertTrue(
                    checkpointAfterRestore.getCheckpointId() > savepointId,
                    "The restored job must continue the checkpoint sequence after the savepoint,"
                            + " savepoint="
                            + savepointId
                            + ", checkpoint="
                            + checkpointAfterRestore.getCheckpointId());

            List<JobPipelineCheckpointData> restorePoints =
                    jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
            Assertions.assertEquals(
                    1,
                    restorePoints.size(),
                    "Exactly one savepoint must remain selectable after the restore: "
                            + restorePoints);
            Assertions.assertEquals(savepointId, restorePoints.get(0).getCheckpointId());
            awaitJobStatus(restoredAfterFailover, JobStatus.RUNNING);

            restoredJob = null;
        } finally {
            if (restoredJob != null) {
                cancelQuietly(restoredJob);
            }
            if (holderJob != null) {
                cancelQuietly(holderJob);
            }
            if (engineClient != null) {
                engineClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
            if (workerNode1 != null) {
                workerNode1.shutdown();
            }
            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
            PendingRestoreProbe.remove(probeKey);
            PendingRestoreProbe.remove(holderProbeKey);
        }
    }

    /**
     * Returns a fresh engine configuration for one member of the test cluster: fixed slots, the
     * WAIT scheduler (so the restore is queued instead of rejected) and no REST endpoint (the
     * member-restart path of the test would otherwise contend for the fixed default port).
     */
    private static SeaTunnelConfig clusterConfig(String testClusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOT_NUM);
        config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        return config;
    }

    private static void awaitSavepoint(SeaTunnelClient engineClient, long jobId)
            throws InterruptedException, ExecutionException {
        // SeaTunnelClient#savePointJob blocks until the savepoint resolves. Run it on a worker so a
        // stuck DOING_SAVEPOINT state surfaces as a bounded test failure.
        CompletableFuture<Void> savepoint =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepoint.get(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job "
                            + jobId
                            + " did not complete within "
                            + CHECKPOINT_TIMEOUT_SECONDS
                            + "s",
                    e);
        }
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize, node.getCluster().getMembers().size()));
    }

    /**
     * Waits until the surviving cluster has elected the standby master and restored its coordinator
     * state; the member count drops to two because the old active master is gone.
     */
    private static void awaitElectionCompleted(
            HazelcastInstanceImpl standbyMaster, int clusterSize) {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    standbyMaster.getLifecycleService().isRunning(),
                                    "The standby master must still be running");
                            Assertions.assertEquals(
                                    clusterSize, standbyMaster.getCluster().getMembers().size());
                            Assertions.assertTrue(
                                    isCoordinatorActive(standbyMaster),
                                    "The standby master must become active after the failover");
                        });
    }

    private static void awaitWorkersRegistered(HazelcastInstanceImpl master, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(master);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the worker to register its fixed slots");
                        });
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status for job " + job.getJobId()));
    }

    /**
     * Waits until terminal cleanup has dropped the finished job's {@link JobMaster}. Submitting a
     * restore earlier is a no-op because the coordinator answers it from the still-resident master,
     * which would silently turn the test into a different scenario.
     */
    private static void awaitJobMasterReleased(HazelcastInstanceImpl master, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(master, jobId),
                                        "The finished job master must be released before the"
                                                + " restore is submitted"));
    }

    private static void awaitSnapshotCount(
            PendingRestoreProbe.Recorder recorder, int expectedSnapshots) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.snapshots().size() >= expectedSnapshots,
                                        "The pipeline must checkpoint at least "
                                                + expectedSnapshots
                                                + " times, but snapshotted "
                                                + recorder.snapshots()));
    }

    private static void awaitRestoreOpen(PendingRestoreProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        recorder.restoreCount(),
                                        "The restored pipeline must open its writer from the"
                                                + " checkpoint state"));
    }

    private static void awaitRowsBeyond(PendingRestoreProbe.Recorder recorder, long minimumRows) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.currentRows() > minimumRows,
                                        "The restored writer must keep consuming rows beyond "
                                                + minimumRows
                                                + ", but it has "
                                                + recorder.currentRows()));
    }

    /**
     * Waits until the latest checkpoint of the single pipeline for the given restore mode is above
     * {@code minExclusiveCheckpointId} and returns it.
     */
    private static JobPipelineCheckpointData awaitCheckpoint(
            JobClient jobClient,
            long jobId,
            RestoreMode restoreMode,
            long minExclusiveCheckpointId,
            String description) {
        AtomicReference<JobPipelineCheckpointData> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> checkpoints =
                                    jobClient.getCheckpointData(jobId, restoreMode);
                            JobPipelineCheckpointData newest =
                                    checkpoints.stream()
                                            .filter(data -> data.getPipelineId() == PIPELINE_ID)
                                            .max(
                                                    Comparator.comparingLong(
                                                            JobPipelineCheckpointData
                                                                    ::getCheckpointId))
                                            .orElse(null);
                            Assertions.assertNotNull(
                                    newest,
                                    "No "
                                            + restoreMode
                                            + " checkpoint for "
                                            + description
                                            + " of job "
                                            + jobId
                                            + ": "
                                            + checkpoints);
                            Assertions.assertTrue(
                                    newest.getCheckpointId() > minExclusiveCheckpointId,
                                    "Waiting for a "
                                            + description
                                            + " checkpoint above id "
                                            + minExclusiveCheckpointId
                                            + " but the latest is "
                                            + newest.getCheckpointId());
                            latest.set(newest);
                        });
        return latest.get();
    }

    private static HazelcastInstanceImpl waitAndFindActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] = findActiveMaster(masterNode1, masterNode2);
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "Should find the active master after coordinator initialization");
                        });
        return activeMasterRef[0];
    }

    private static HazelcastInstanceImpl findActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        if (isCoordinatorActive(masterNode1)) {
            return masterNode1;
        }
        if (isCoordinatorActive(masterNode2)) {
            return masterNode2;
        }
        return null;
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl masterNode) {
        if (masterNode == null || !masterNode.getLifecycleService().isRunning()) {
            return false;
        }
        SeaTunnelServer server = seaTunnelServer(masterNode);
        try {
            return server.getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void assertPendingQueueContainsJob(
            HazelcastInstanceImpl masterNode,
            long expectedJobIdInQueue,
            int minExpectedPendingCount) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        Awaitility.await()
                .atMost(20, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    server.getCoordinatorService().isCoordinatorActive(),
                                    "Coordinator should be active when asserting pending queue");
                            Assertions.assertTrue(
                                    server.getCoordinatorService().getPendingJobCount()
                                            >= minExpectedPendingCount,
                                    "Pending queue count should be at least "
                                            + minExpectedPendingCount);
                            Assertions.assertTrue(
                                    server.getCoordinatorService()
                                            .getPendingJobQueue()
                                            .contains(expectedJobIdInQueue),
                                    "Expected pending job should remain in pending queue");
                        });
    }

    private static void assertPendingQueueNotContainsJob(
            HazelcastInstanceImpl masterNode, long removedJobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        Awaitility.await()
                .atMost(20, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        server.getCoordinatorService()
                                                .getPendingJobQueue()
                                                .contains(removedJobId),
                                        "Pending queue should not contain job " + removedJobId));
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        return seaTunnelServer(activeMaster).getCoordinatorService().getJobMaster(jobId);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void cancelQuietly(ClientJobProxy job) {
        try {
            job.cancelJob();
        } catch (Exception e) {
            log.warn("Failed to cancel job {} during cleanup", job.getJobId(), e);
        }
    }
}
