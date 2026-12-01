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
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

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
 * the savepoint, and only the output stream shows the duplicate replay. Both halves of that replay
 * are observable here: the writer creation/restore counts cover the sink, and the deterministic
 * offset sequence of the fixture covers the source. The symmetric regression also matters: a
 * recovering master that re-applies the pending request without its capacity constraint would admit
 * the restore on top of the job that is still holding the slots.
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
 * CheckpointableSequenceSource -> PendingRestoreProbeTest} job first drives its single reader to a
 * deterministic offset boundary, parks it there, completes checkpoints and is stopped with a
 * savepoint. A second, unbounded job then occupies both slots, so the restore of the first job is
 * queued; the test kills the active master while it is queued and requires that the recovered
 * master still reports it as {@code PENDING} in the pending queue for a full observation window. A
 * new worker then provides capacity.
 *
 * <p>Every check of the queued request is a single observation that does not retry: the actual FIFO
 * length of the pending queue, its job-id index, the indexed request for this job id, the rejected
 * admission attempt recorded on that request, the surviving worker's holder-owned slot allocations
 * and the probe's writer count must all agree at the same instant, and the same observation is
 * repeated for the whole window so an admission that only happens later is still caught. The FIFO
 * length is compared with the index instead of being read on its own, because a second enqueue of
 * the same job id appends to the FIFO but overwrites the index entry and would otherwise be
 * invisible; the recovering master legitimately re-enqueues the surviving holder job as well, so
 * that distinct job is the only other entry the queue may hold.
 *
 * <p>The fixture source emits a deterministic, monotonically increasing offset sequence and parks
 * its reader after a known number of offsets until the test releases it, so the savepoint boundary
 * is a fixed offset instead of a wall-clock guess. The test-only sink reports every writer
 * creation, every writer restore (with the rows count carried by the state), every checkpoint
 * snapshot and the offset of every row it consumes. The test therefore requires that exactly one
 * writer is created and consumes the offsets below the boundary, exactly one writer is restored
 * with the savepoint's row count, the restored consumption starts at the savepoint boundary and
 * never shows an offset below it (a reader that restarted from the beginning of its split replays
 * the input the savepoint already covered), the rows continue past that boundary, the periodic
 * checkpoint id after the restore is greater than the savepoint id, and the savepoint record itself
 * is still selectable.
 */
@Slf4j
public class SavepointRestorePendingFailoverIT {

    /** Savepoint source and restore fixture: one STREAMING sequence -> probe sink pipeline. */
    private static final String RESTORE_CONF = "pending-restore/stream_sequence_to_probe_sink.conf";

    /**
     * Capacity holder: the same pipeline shape, parked before its first record so it owns the slots
     * for the whole test without consuming any input.
     */
    private static final String HOLDER_CONF =
            "pending-restore/stream_sequence_to_probe_sink_holder.conf";

    /** The fixture has exactly one pipeline, so its id is always 1. */
    private static final int PIPELINE_ID = 1;

    /**
     * Offsets the fixture reader emits into its single split before the gate parks it. This is the
     * deterministic savepoint boundary: once the sink has consumed this prefix the source cannot
     * advance, so the savepoint always snapshots exactly this source position and writer state.
     */
    private static final long PAUSE_OFFSETS_PER_SPLIT = 1000L;

    /**
     * Offsets the restored reader must consume beyond the savepoint boundary, so "resumed at its
     * saved position" also means "kept reading from there".
     */
    private static final long RESTORED_PROGRESS_OFFSETS = 20L;

    /**
     * Fixed slots of one worker. One parallel-1 pipeline needs exactly two: the split-enumerator
     * task group plus the chained source/sink task group. The holder therefore saturates the pool,
     * which is what keeps the restore pending.
     */
    private static final int WORKER_SLOT_NUM = 2;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;

    /** Upper bound for each teardown control call; it must never hold up the later shutdown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180L;

    /**
     * How long the restored job must stay visibly pending after the failover. The new master has no
     * capacity to give, so any dispatch inside this window means the request was admitted without
     * capacity.
     */
    private static final long PENDING_OBSERVATION_SECONDS = 10L;

    @Test
    public void testQueuedSavepointRestoreSurvivesMasterFailover(@TempDir Path tempDir)
            throws Exception {
        String testCaseName = "testQueuedSavepointRestoreSurvivesMasterFailover";
        String testClusterName = "SavepointRestorePendingFailoverIT_" + System.nanoTime();
        String probeKey = "pending-restore-probe-" + System.nanoTime();
        String holderProbeKey = "pending-restore-holder-" + System.nanoTime();
        Path restoreConfFile = tempDir.resolve("restore.conf");
        Path holderConfFile = tempDir.resolve("holder.conf");
        Path resumeFile = tempDir.resolve("resume-source-gate");

        DeployMode originalDeployMode = Common.getDeployMode();
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy restoredJob = null;
        ClientJobProxy holderJob = null;
        SavepointRequest savepointRequest = null;

        try {
            Assertions.assertFalse(
                    Files.exists(resumeFile),
                    "The fixture gate must be closed before the savepoint, but "
                            + resumeFile
                            + " already exists");

            Map<String, String> restoreValues = new HashMap<>();
            restoreValues.put("probe_key", probeKey);
            restoreValues.put("resume_file", resumeFile.toString());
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

            // Controlled partial-progress precondition. The fixture parks its only reader after
            // PAUSE_OFFSETS_PER_SPLIT offsets and cannot advance past that point until the resume
            // file exists, so the savepoint below snapshots a known source position and writer
            // state instead of racing the emission.
            awaitCreatedOffsets(recorder, PAUSE_OFFSETS_PER_SPLIT);
            Assertions.assertEquals(
                    PAUSE_OFFSETS_PER_SPLIT,
                    recorder.createdOffsetCount(),
                    "The source job must consume exactly the parked prefix before the savepoint,"
                            + " but the probe writer observed "
                            + recorder.createdOffsetCount()
                            + " offsets");
            Assertions.assertEquals(
                    PAUSE_OFFSETS_PER_SPLIT - 1,
                    recorder.lastCreatedOffset(),
                    "The source job must consume the parked prefix in order, but its last row"
                            + " carried offset "
                            + recorder.lastCreatedOffset());
            awaitSnapshotCount(recorder, 2);

            JobPipelineCheckpointData periodicBeforeSavepoint =
                    awaitCheckpoint(
                            jobClient,
                            jobId,
                            RestoreMode.CHECKPOINT,
                            0L,
                            "periodic checkpoint before the savepoint");
            savepointRequest = SavepointRequest.submit(engineClient, jobId);
            savepointRequest.awaitCompletion();
            awaitJobStatus(sourceJob, JobStatus.SAVEPOINT_DONE);

            JobPipelineCheckpointData savepoint =
                    awaitCheckpoint(
                            jobClient,
                            jobId,
                            RestoreMode.SAVEPOINT,
                            periodicBeforeSavepoint.getCheckpointId(),
                            "savepoint");
            long savepointId = savepoint.getCheckpointId();
            List<PendingRestoreProbe.Snapshot> snapshots = recorder.snapshots();
            PendingRestoreProbe.Snapshot savepointSnapshot = snapshots.get(snapshots.size() - 1);
            Assertions.assertEquals(
                    savepointId,
                    savepointSnapshot.getCheckpointId(),
                    "The last writer snapshot must be the savepoint checkpoint that stops the job");
            long savepointRows = savepointSnapshot.getRows();
            Assertions.assertEquals(
                    PAUSE_OFFSETS_PER_SPLIT,
                    savepointRows,
                    "The savepoint must snapshot the deterministic parked prefix of "
                            + PAUSE_OFFSETS_PER_SPLIT
                            + " rows, but the writer snapshotted "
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
            long holderJobId = holderJob.getJobId();

            // The parked readers are gone with the source job, so releasing the gate cannot change
            // the savepoint above. The restored reader is already past the same offset, so it needs
            // the open gate to continue instead of parking again.
            Files.write(resumeFile, "resume".getBytes(StandardCharsets.UTF_8));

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
            awaitPendingRestoreQueued(activeMaster, jobId);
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

            // Keep the live handle reachable for the teardown instead of dropping it while the job
            // still runs.
            restoredJob = engineClient.createJobClient().getJobProxy(jobId);
            ClientJobProxy restoredAfterFailover = restoredJob;

            // The recovered master must have rebuilt the request and re-evaluated its capacity: a
            // rejected admission is the only path that records a pending diagnostic on the entry,
            // and an admitted restore would have left the queue instead.
            awaitFailedAdmissionAttempt(recoveredActive, jobId);
            // The surviving worker must still report the holder's own allocations, otherwise the
            // pending window would not prove that the restore was denied *existing* capacity.
            Address holderWorkerAddress = workerNode1.getCluster().getLocalMember().getAddress();
            awaitHolderAllocations(recoveredActive, holderJobId, holderWorkerAddress);

            // One observation per evaluation, without any retry inside: the actual queue length,
            // the indexed request, the rejected admission attempt, the holder's allocations and the
            // probe must all agree at the same instant. A nested retry could wait through an
            // intermediate absence and let the window only see a later, unrelated success.
            Awaitility.await()
                    .during(PENDING_OBSERVATION_SECONDS, TimeUnit.SECONDS)
                    .atMost(PENDING_OBSERVATION_SECONDS + 15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    assertPendingRestoreHeld(
                                            recoveredActive,
                                            jobId,
                                            holderJobId,
                                            holderWorkerAddress,
                                            recorder,
                                            restoredAfterFailover));

            // ---- Phase 5: new capacity admits the restore --------------------------------
            workerNode2 =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            clusterConfig(testClusterName));
            awaitClusterSize(recoveredActive, 3);
            awaitWorkersRegistered(recoveredActive, 2);
            awaitJobStatus(restoredAfterFailover, JobStatus.RUNNING);
            awaitPendingRestoreReleased(recoveredActive, jobId);

            // The holder must still own the pool it had before the failover; otherwise this run
            // would not prove that the restore waited for *new* capacity.
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    jobClient.getJobProxy(holderJobId).getJobStatus(),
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

            // The source side of the resume, which a row counter cannot show: the restored reader
            // must start at the offset the savepoint snapshotted and must never consume an offset
            // below it. A reader restarted at the beginning of its split keeps the counter growing
            // while it replays the input the savepoint already covered.
            awaitRestoredOffsets(recorder, RESTORED_PROGRESS_OFFSETS);
            Assertions.assertEquals(
                    PAUSE_OFFSETS_PER_SPLIT,
                    recorder.firstRestoredOffset(),
                    "The restored reader must resume at the savepoint's split position "
                            + PAUSE_OFFSETS_PER_SPLIT
                            + ", but its first row carried offset "
                            + recorder.firstRestoredOffset()
                            + ": the source restarted before its saved position");
            Assertions.assertEquals(
                    PAUSE_OFFSETS_PER_SPLIT,
                    recorder.minRestoredOffset(),
                    "The restored reader must not consume any offset below the savepoint boundary "
                            + PAUSE_OFFSETS_PER_SPLIT
                            + ", but the lowest row it consumed carried offset "
                            + recorder.minRestoredOffset()
                            + ": the source replayed input the savepoint had already covered");
            Assertions.assertTrue(
                    recorder.lastRestoredOffset() >= PAUSE_OFFSETS_PER_SPLIT + 19L,
                    "The restored reader must keep advancing from the savepoint boundary, but its"
                            + " last row carried offset "
                            + recorder.lastRestoredOffset());

            log.warn(
                    "Job {} restored from savepoint {} with {} rows and resumed the source at"
                            + " offset {} after the pending restore crossed a master failover",
                    jobId,
                    savepointId,
                    restoredRows,
                    recorder.firstRestoredOffset());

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
        } finally {
            // Release every owned resource independently: one failed cleanup step must not skip the
            // rest, and the restored job stays referenced until it is cancelled instead of being
            // dropped while it is still running.
            if (savepointRequest != null) {
                savepointRequest.cancelQuietly();
            }
            cancelQuietly(restoredJob);
            cancelQuietly(holderJob);
            closeQuietly(engineClient);
            shutdownQuietly(masterNode1);
            shutdownQuietly(masterNode2);
            shutdownQuietly(workerNode1);
            shutdownQuietly(workerNode2);
            PendingRestoreProbe.remove(probeKey);
            PendingRestoreProbe.remove(holderProbeKey);
            Common.setDeployMode(originalDeployMode);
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

    /**
     * Owns one stop-with-savepoint request.
     *
     * <p>{@link SeaTunnelClient#savePointJob} blocks until the savepoint resolves, so it runs on a
     * dedicated daemon thread that this fixture owns. Leaving it on a common pool would let a
     * request that never resolves outlive the fixture, after its cluster and client are gone.
     */
    private static final class SavepointRequest {

        private final ExecutorService executor;
        private final Future<?> future;
        private final long jobId;

        private SavepointRequest(ExecutorService executor, Future<?> future, long jobId) {
            this.executor = executor;
            this.future = future;
            this.jobId = jobId;
        }

        static SavepointRequest submit(SeaTunnelClient engineClient, long jobId) {
            ExecutorService executor =
                    Executors.newSingleThreadExecutor(
                            runnable -> {
                                Thread thread =
                                        new Thread(runnable, "pending-restore-savepoint-" + jobId);
                                thread.setDaemon(true);
                                return thread;
                            });
            Future<?> future =
                    executor.submit(
                            () -> {
                                engineClient.savePointJob(jobId);
                            });
            return new SavepointRequest(executor, future, jobId);
        }

        /** Waits for the savepoint to resolve so a stuck request surfaces as a bounded failure. */
        void awaitCompletion() {
            try {
                future.get(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                throw new AssertionError(
                        "Stop-with-savepoint for job "
                                + jobId
                                + " did not complete within "
                                + CHECKPOINT_TIMEOUT_SECONDS
                                + "s",
                        e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(
                        "Interrupted while waiting for the savepoint of job " + jobId, e);
            } catch (ExecutionException e) {
                throw new AssertionError(
                        "Stop-with-savepoint failed for job " + jobId, e.getCause());
            }
        }

        /** Cancels the request and its thread so it cannot outlive the fixture. */
        void cancelQuietly() {
            future.cancel(true);
            executor.shutdownNow();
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

    /**
     * Waits until the created writer has consumed the deterministic prefix the fixture reader emits
     * before it parks. Only then can the savepoint below snapshot a known writer state.
     */
    private static void awaitCreatedOffsets(
            PendingRestoreProbe.Recorder recorder, long expectedOffsets) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.createdOffsetCount() >= expectedOffsets,
                                        "The fixture reader must emit "
                                                + expectedOffsets
                                                + " offsets before it parks, but the probe writer"
                                                + " consumed "
                                                + recorder.createdOffsetCount()
                                                + " offsets, the last one carrying "
                                                + recorder.lastCreatedOffset()));
    }

    /**
     * Waits until the restored writer has consumed at least {@code minimumOffsets} rows, so the
     * offsets it reports are past the savepoint boundary instead of the earliest samples only.
     */
    private static void awaitRestoredOffsets(
            PendingRestoreProbe.Recorder recorder, long minimumOffsets) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.restoredOffsetCount() >= minimumOffsets,
                                        "The restored reader must consume at least "
                                                + minimumOffsets
                                                + " offsets from the savepoint boundary, but the"
                                                + " probe writer observed "
                                                + recorder.restoredOffsetCount()));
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

    /**
     * Waits until the restore is established as the only queued request. This is a precondition
     * wait, so it retries; the observation of the queued request itself is {@link
     * #assertPendingRestoreHeld} and never retries.
     */
    private static void awaitPendingRestoreQueued(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    coordinatorService(masterNode).isCoordinatorActive(),
                                    "Coordinator should be active when asserting pending queue");
                            Assertions.assertEquals(
                                    1,
                                    pendingQueueLength(masterNode),
                                    "The pending queue must hold exactly the restore request");
                            PendingJobInfo pendingJobInfo =
                                    indexedPendingRequest(masterNode, jobId);
                            Assertions.assertNotNull(
                                    pendingJobInfo,
                                    "The pending queue index must contain job " + jobId);
                            Assertions.assertEquals(
                                    jobId,
                                    pendingJobInfo.getJobId(),
                                    "The pending queue index must point at the restored job");
                        });
    }

    /** Waits until the admitted restore has left the pending queue index for good. */
    private static void awaitPendingRestoreReleased(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(20, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        indexedPendingRequest(masterNode, jobId),
                                        "The pending queue index must no longer contain job "
                                                + jobId));
        // Admitting the request removes one FIFO element together with its index entry, so a FIFO
        // that is still longer than the index would be a stale duplicate of an admitted request.
        Assertions.assertEquals(
                pendingQueueLength(masterNode),
                indexedPendingRequests(masterNode).size(),
                "The admitted restore must not leave a stale entry in the pending queue ("
                        + describePendingQueue(masterNode)
                        + ")");
    }

    /**
     * Waits until the recovered master has evaluated the rebuilt request and rejected it for lack
     * of capacity.
     *
     * <p>Only a rejected admission records a pending diagnostic on the {@link PendingJobInfo}, so a
     * check count of at least one is the acknowledgement that the capacity check ran. The entry is
     * a fresh object built by the recovered master, so the count cannot come from the old master;
     * an admission that succeeded would have removed the entry from the queue instead.
     */
    private static void awaitFailedAdmissionAttempt(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            PendingJobInfo pendingJobInfo =
                                    indexedPendingRequest(masterNode, jobId);
                            Assertions.assertNotNull(
                                    pendingJobInfo,
                                    "The recovered master must rebuild the queued restore request"
                                            + " for job "
                                            + jobId);
                            Assertions.assertTrue(
                                    pendingJobInfo.getCheckTimes() >= 1,
                                    "The recovered master must evaluate the capacity of job "
                                            + jobId
                                            + " before the observation window; no rejected"
                                            + " admission attempt has been recorded yet");
                            Assertions.assertNotNull(
                                    pendingJobInfo.getLastSnapshot(),
                                    "A rejected admission attempt must record a pending diagnostic"
                                            + " for job "
                                            + jobId);
                        });
    }

    /** Waits until the surviving worker reports the holder's own slot allocations again. */
    private static void awaitHolderAllocations(
            HazelcastInstanceImpl masterNode, long holderJobId, Address holderWorkerAddress) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        WORKER_SLOT_NUM,
                                        holderAllocations(
                                                        masterNode,
                                                        holderJobId,
                                                        holderWorkerAddress)
                                                .size(),
                                        "The surviving worker must still own both slots for the"
                                                + " holder job "
                                                + holderJobId));
    }

    /**
     * One observation of the queued restore, without any retry: the actual queue length, the
     * indexed request and its recorded admission attempt, the holder's live allocations and the
     * probe's writer count are all read once, so an intermediate state cannot satisfy the check.
     */
    private static void assertPendingRestoreHeld(
            HazelcastInstanceImpl masterNode,
            long jobId,
            long holderJobId,
            Address holderWorkerAddress,
            PendingRestoreProbe.Recorder recorder,
            ClientJobProxy restoredAfterFailover) {
        CoordinatorService coordinator = coordinatorService(masterNode);
        Assertions.assertTrue(
                coordinator.isCoordinatorActive(),
                "Coordinator should be active when observing the pending queue");
        // One non-retrying read of everything the observation depends on, including the actual
        // FIFO length; CoordinatorService#getPendingJobCount() reports the index size instead.
        int actualQueueLength = pendingQueueLength(masterNode);
        Map<Long, PendingJobInfo> indexedRequests = indexedPendingRequests(masterNode);
        PendingJobInfo pendingJobInfo = indexedPendingRequest(masterNode, jobId);
        List<SlotProfile> holderSlots =
                holderAllocations(masterNode, holderJobId, holderWorkerAddress);
        int restoredOwnedSlots =
                (int)
                        coordinator.getResourceManager().getAssignedSlots(Collections.emptyMap())
                                .stream()
                                .filter(slot -> slot.getOwnerJobID() == jobId)
                                .count();
        int openWriters = recorder.openCount();
        JobStatus status = restoredAfterFailover.getJobStatus();

        // A second enqueue of the same job id appends to the FIFO but overwrites the index entry,
        // so the FIFO length is what proves the recovered restore request was neither dropped nor
        // duplicated. The recovering master also re-enqueues the surviving holder job, so the FIFO
        // may hold that second, distinct job; nobody else may be pending, and no id may appear
        // twice.
        Assertions.assertEquals(
                actualQueueLength,
                indexedRequests.size(),
                "The pending queue must not hold a job id more than once, but the FIFO holds "
                        + actualQueueLength
                        + " entries for "
                        + indexedRequests.size()
                        + " distinct job ids ("
                        + describePendingQueue(masterNode)
                        + ")");
        Assertions.assertTrue(
                indexedRequests.keySet().stream().allMatch(id -> id == jobId || id == holderJobId),
                "Only the queued restore job "
                        + jobId
                        + " and the surviving holder job "
                        + holderJobId
                        + " may be pending after the takeover, but the queue holds "
                        + indexedRequests.keySet());
        Assertions.assertNotNull(
                pendingJobInfo, "The pending queue index must hold the restored job " + jobId);
        Assertions.assertEquals(
                jobId, pendingJobInfo.getJobId(), "The indexed request must be the restored job");
        Assertions.assertTrue(
                pendingJobInfo.getCheckTimes() >= 1,
                "The recovered master must have evaluated the request's capacity and recorded the"
                        + " rejection");
        Assertions.assertNotNull(
                pendingJobInfo.getLastSnapshot(),
                "The rejected admission attempt must be observable on the queued request");
        Assertions.assertEquals(
                jobId,
                pendingJobInfo.getLastSnapshot().getJobId(),
                "The recorded pending diagnostic must belong to the restored job");
        Assertions.assertEquals(
                WORKER_SLOT_NUM,
                holderSlots.size(),
                "The original worker must still own both slots for the holder job "
                        + holderJobId
                        + ", so the restore is denied existing capacity");
        Assertions.assertEquals(
                0,
                restoredOwnedSlots,
                "The queued restore must not own any slot, but the recovered master reports "
                        + restoredOwnedSlots
                        + " allocations owned by it");
        Assertions.assertEquals(
                1,
                openWriters,
                "The restore attempt must still be undeployed after the master failover");
        Assertions.assertEquals(
                JobStatus.PENDING,
                status,
                "The recovered master must not dispatch a resource-less restore");
    }

    /** Slot allocations currently reported for {@code holderJobId} on the original worker. */
    private static List<SlotProfile> holderAllocations(
            HazelcastInstanceImpl masterNode, long holderJobId, Address holderWorkerAddress) {
        return coordinatorService(masterNode).getResourceManager()
                .getAssignedSlots(Collections.emptyMap()).stream()
                .filter(slot -> slot.getOwnerJobID() == holderJobId)
                .filter(slot -> holderWorkerAddress.equals(slot.getWorker()))
                .collect(Collectors.toList());
    }

    /**
     * Renders the pending queue for failure messages: the FIFO length, the indexed entries and
     * their scheduling state. The two lengths differ only when the same job id was enqueued more
     * than once, because a second {@code put} of an id overwrites its index entry.
     */
    private static String describePendingQueue(HazelcastInstanceImpl masterNode) {
        PeekBlockingQueue<PendingJobInfo> pendingQueue = pendingQueue(masterNode);
        Map<Long, PendingJobInfo> indexed = pendingQueue.getJobIdMap();
        StringBuilder description =
                new StringBuilder("fifo=")
                        .append(pendingQueue.size())
                        .append(", indexed=")
                        .append(indexed.size())
                        .append(", entries=")
                        .append(indexed.keySet());
        indexed.forEach(
                (jobId, pendingJobInfo) ->
                        description
                                .append(" [job ")
                                .append(jobId)
                                .append(", sourceState=")
                                .append(pendingJobInfo.getPendingSourceState())
                                .append(", checks=")
                                .append(pendingJobInfo.getCheckTimes())
                                .append(", status=")
                                .append(pendingJobInfo.getJobMaster().getJobStatus())
                                .append(", enqueuedAt=")
                                .append(pendingJobInfo.getEnqueueTimestamp())
                                .append(", lastCheckAt=")
                                .append(pendingJobInfo.getLastCheckTime())
                                .append(']'));
        return description.toString();
    }

    /** Actual FIFO length of the pending queue, as opposed to the size of its job-id index. */
    private static int pendingQueueLength(HazelcastInstanceImpl masterNode) {
        return pendingQueue(masterNode).size();
    }

    /** The queued request indexed by job id, as the coordinator's scheduler looks it up. */
    private static PendingJobInfo indexedPendingRequest(
            HazelcastInstanceImpl masterNode, long jobId) {
        return pendingQueue(masterNode).getById(jobId);
    }

    /** Every queued request indexed by job id, i.e. one entry per distinct job id. */
    private static Map<Long, PendingJobInfo> indexedPendingRequests(
            HazelcastInstanceImpl masterNode) {
        return pendingQueue(masterNode).getJobIdMap();
    }

    private static PeekBlockingQueue<PendingJobInfo> pendingQueue(
            HazelcastInstanceImpl masterNode) {
        return coordinatorService(masterNode).getPendingJobQueue();
    }

    private static CoordinatorService coordinatorService(HazelcastInstanceImpl masterNode) {
        return seaTunnelServer(masterNode).getCoordinatorService();
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        return coordinatorService(activeMaster).getJobMaster(jobId);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Best-effort cancel with a test-local deadline for both the status read and the cancellation.
     *
     * <p>Both calls join a remote response without any test-controlled timeout. They run on a
     * test-owned daemon executor so a pending RPC cannot hold up the client and member shutdown
     * that follow; the daemon thread is abandoned after the bounded wait.
     */
    private static void cancelQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(
                                            runnable,
                                            "savepoint-restore-pending-cancel-" + job.getJobId());
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<Boolean> needsCancel =
                    cancelExecutor.submit(() -> !job.getJobStatus().isEndState());
            if (!needsCancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                return;
            }
            Future<?> cancellation = cancelExecutor.submit(job::cancelJob);
            cancellation.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            log.warn(
                    "The cleanup control call for job {} did not return within {} s",
                    job.getJobId(),
                    CANCEL_TIMEOUT_SECONDS);
        } catch (Throwable cleanupFailure) {
            log.warn("Failed to cancel job {} during cleanup", job.getJobId(), cleanupFailure);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    private static void closeQuietly(SeaTunnelClient engineClient) {
        if (engineClient == null) {
            return;
        }
        try {
            engineClient.close();
        } catch (Exception e) {
            log.warn("Failed to close the engine client during cleanup", e);
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Exception e) {
            log.warn("Failed to shut down a cluster member during cleanup", e);
        }
    }
}
