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
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.periodicsnapshot.PeriodicSnapshotProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Guards the Zeta checkpoint contract for a periodic checkpoint whose sink snapshot fails: the
 * failed checkpoint must never be published, and the pipeline must restore in place from the last
 * completed checkpoint with its writer state intact.
 *
 * <p><b>The contract.</b> A single in-JVM hybrid Zeta node with a fixed pool of two slots runs one
 * STREAMING {@code FakeSource -> test-only probe sink} pipeline (parallelism 1, {@code
 * checkpoint.interval=500}, {@code job.retry.times=3}). The probe writer carries its consumed-row
 * counter as checkpoint state and, once the test arms it, throws from {@code
 * SinkWriter#snapshotState} for exactly one periodic barrier. The engine must:
 *
 * <ol>
 *   <li>never publish the rejected checkpoint: its id must not appear in checkpoint storage, and no
 *       checkpoint between the restore point and the rejected id may be durable either;
 *   <li>restore the pipeline exactly once in place ({@code pipelineRestoreNum == 1}) without
 *       redeploying it from scratch: the writer is recreated once through {@code restoreWriter},
 *       never through a second {@code createWriter}, and the job stays {@code RUNNING} throughout;
 *   <li>resume from the <b>last completed</b> checkpoint, not from the rejected one: the restored
 *       row counter must equal the counter snapshotted for the highest stored checkpoint id, and it
 *       must be strictly lower than the counter at the rejected snapshot;
 *   <li>continue checkpointing after the restore with an id above the rejected one;
 *   <li>release the job master and the whole fixed pool when the recovered job is cancelled.
 * </ol>
 *
 * <p><b>Why this is not already covered.</b> {@code CheckpointHistoryWindowIT} and {@code
 * CheckpointCoordinatorFailoverIT} hold checkpoints open with healthy tasks or switch the master;
 * {@code SavepointBusySourceBarrierIT}, {@code SavepointPreconditionRecoveryIT} and the savepoint
 * failure tests fail a <i>savepoint</i> barrier. {@code CheckpointTimeoutRecoveryIT} lets a
 * checkpoint expire without any task error, and {@code CheckpointErrorRestoreEndTest} drives the
 * checkpoint-error state machine with mocks instead of real tasks, slots and storage. {@code
 * FailedJobCheckpointRestoreIT} fails {@code write()} after a checkpoint completed and restores a
 * {@code job.retry.times=0} job from stored checkpoints. No engine E2E makes a periodic {@code
 * snapshotState} throw while the job is recoverable and then asserts which checkpoint the restored
 * writer resumed from.
 *
 * <p><b>Regression it catches.</b> If a task-side snapshot failure is swallowed or the barrier is
 * acknowledged anyway, the rejected id shows up in storage and the test fails at the "never
 * published" assertion - a silently corrupt checkpoint is exactly what breaks exactly-once
 * recovery. If the restore is turned into a fresh deployment, the writer-creation counter and the
 * restored row counter fail. If the restore resumes from the wrong checkpoint (or from the initial
 * state), the restored row counter does not match the last completed checkpoint. If the failure
 * leaks the fixed slots or the job master, the capacity assertions fail.
 */
@Slf4j
public class PeriodicCheckpointSnapshotFailureIT {

    /** One STREAMING FakeSource -> probe sink pipeline with a one-shot snapshot failure. */
    private static final String CONF_FILE =
            "periodic-snapshot-failure/stream_fake_to_periodic_snapshot_sink.conf";

    /** Probe key hard-coded in the job conf; the test arms the same recorder. */
    private static final String PROBE_KEY = "periodic-snapshot-failure";

    /**
     * Fixed slots of the only node. That is exactly what the job needs: one split-enumerator task
     * group plus one chained source/sink task group for parallelism 1.
     */
    private static final int POOL_SIZE = 2;

    /** Completed checkpoints required before the test injects the snapshot failure. */
    private static final int CHECKPOINTS_BEFORE_FAILURE = 3;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;

    private static final long RESTORE_TIMEOUT_SECONDS = 180L;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;

    /** Upper bound for a client cancellation; it must never delay the test-owned teardown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testFailedPeriodicSnapshotIsNotPublishedAndPipelineRestores() throws Exception {
        String testCaseName = "testFailedPeriodicSnapshotIsNotPublishedAndPipelineRestores";
        String testClusterName =
                "PeriodicCheckpointSnapshotFailureIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            PeriodicSnapshotProbe.reset(PROBE_KEY);

            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            job =
                    engineClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, seaTunnelConfig)
                            .execute();
            long jobId = job.getJobId();

            awaitJobStatus(job, JobStatus.RUNNING);
            PeriodicSnapshotProbe.Recorder recorder = PeriodicSnapshotProbe.recorder(PROBE_KEY);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            recorder.writerCreations(),
                                            "The pipeline must start with exactly one writer before"
                                                    + " the injected failure, but createWriter was"
                                                    + " called "
                                                    + recorder.writerCreations()
                                                    + " times"));

            // Precondition: several periodic checkpoints completed, so the restore point is
            // provably not the initial state.
            awaitCompletedCheckpoints(jobClient, jobId, recorder);

            recorder.armSnapshotFailure();
            awaitSnapshotFailure(recorder);

            long failingCheckpointId = recorder.failureCheckpointId();
            long rowsAtFailure = recorder.failureRows();
            long restoredRows = recorder.restoredRows();
            Assertions.assertTrue(
                    failingCheckpointId > 0L,
                    "The armed snapshot failure must report the checkpoint it rejected");
            Assertions.assertTrue(
                    rowsAtFailure > 0L,
                    "The rejected checkpoint must carry a non-empty writer state");

            // Every checkpoint snapshotted below the rejected id was completed (single flight means
            // no other checkpoint can be in flight), so the highest such id is the last completed
            // checkpoint and therefore the only valid restore point.
            Map<Long, Long> snapshots = recorder.snapshotRows();
            long lastCompletedId =
                    snapshots.keySet().stream()
                            .filter(id -> id < failingCheckpointId)
                            .mapToLong(Long::longValue)
                            .max()
                            .orElse(-1L);
            Assertions.assertTrue(
                    lastCompletedId > 0L,
                    "At least one checkpoint must have completed below the rejected one, but the"
                            + " recorded snapshots are "
                            + snapshots);
            Assertions.assertEquals(
                    snapshots.get(lastCompletedId).longValue(),
                    restoredRows,
                    "The restored writer must resume from the last completed checkpoint "
                            + lastCompletedId
                            + ", but the restored row counter was "
                            + restoredRows);
            Assertions.assertTrue(
                    rowsAtFailure > restoredRows,
                    "The rejected checkpoint must carry rows beyond the restore point: rows at"
                            + " failure="
                            + rowsAtFailure
                            + ", restored rows="
                            + restoredRows);

            // The rejected checkpoint must never be published, and no checkpoint between the
            // restore point and the rejected id may be stored (that would mean the restore used a
            // stale checkpoint while a newer one was already durable).
            Set<Long> storedIds = storedCheckpointIds(jobClient, jobId);
            Assertions.assertFalse(
                    storedIds.contains(failingCheckpointId),
                    "A checkpoint whose sink snapshot failed must never be stored, but storage"
                            + " holds "
                            + storedIds);
            Assertions.assertTrue(
                    storedIds.stream()
                            .filter(id -> id < failingCheckpointId)
                            .allMatch(id -> id <= lastCompletedId),
                    "No checkpoint may be durable between the restore point "
                            + lastCompletedId
                            + " and the rejected checkpoint "
                            + failingCheckpointId
                            + ", but storage holds "
                            + storedIds);

            // The failed pipeline must be restored in place, not redeployed from scratch.
            Assertions.assertEquals(
                    1,
                    recorder.restoreAttempts(),
                    "The failed pipeline must be restored exactly once, but restoreWriter was"
                            + " called "
                            + recorder.restoreAttempts()
                            + " times");
            Assertions.assertEquals(
                    1,
                    recorder.writerCreations(),
                    "A restore must recreate the writer from state instead of opening a fresh one,"
                            + " but createWriter was called "
                            + recorder.writerCreations()
                            + " times");
            Assertions.assertEquals(
                    1,
                    pipelineRestoreNum(node, jobId),
                    "Exactly one in-place restore attempt must be spent on the injected failure");
            awaitJobStatus(job, JobStatus.RUNNING);

            // Checkpointing must resume above the rejected id, and the rejected id must stay
            // absent from storage.
            long firstCheckpointAfterRestore =
                    awaitStoredCheckpointIdAbove(jobClient, jobId, failingCheckpointId);
            Assertions.assertTrue(
                    firstCheckpointAfterRestore > failingCheckpointId,
                    "The restored pipeline must checkpoint above the rejected id, but got "
                            + firstCheckpointAfterRestore);
            Assertions.assertFalse(
                    storedCheckpointIds(jobClient, jobId).contains(failingCheckpointId),
                    "The rejected checkpoint must stay unpublished after the restore");
            Assertions.assertEquals(
                    1,
                    recorder.restoreAttempts(),
                    "The recovered pipeline must not restore a second time");
            awaitJobStatus(job, JobStatus.RUNNING);

            cancelJobBounded(job);
            awaitJobStatus(job, JobStatus.CANCELED);
            awaitJobMasterRemoved(node, jobId);
            awaitPoolReleased(node, jobId);
            log.warn(
                    "Job {} rejected checkpoint {} and restored from checkpoint {} with {} rows",
                    jobId,
                    failingCheckpointId,
                    lastCompletedId,
                    restoredRows);
            job = null;
        } finally {
            final ClientJobProxy jobToCancel = job;
            cancelJobQuietly(jobToCancel);
            // The client and the member are torn down independently: a failing client close must
            // never skip the member shutdown.
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } catch (Throwable closeFailure) {
                log.warn("Could not close the engine client during teardown", closeFailure);
            }
            try {
                if (node != null) {
                    node.shutdown();
                }
            } catch (Throwable shutdownFailure) {
                log.warn("Could not shut down the engine member during teardown", shutdownFailure);
            }
            PeriodicSnapshotProbe.remove(PROBE_KEY);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A fixed pool makes the capacity accounting observable: the job owns exactly both slots
        // while it runs and must return both of them after the cancel.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // The restore must be admitted immediately; queueing it would be a different contract.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
    }

    /**
     * Cancels the job on a test-owned daemon executor and waits at most {@link
     * #CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins the coordinator response without any
     * test-controlled timeout. Running it here keeps the test in control when the master does not
     * answer, so the client and member shutdown still runs; the daemon thread is abandoned after
     * the bounded wait.
     */
    private static void cancelJobBounded(ClientJobProxy job) throws Exception {
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "periodic-snapshot-failure-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cancelExecutor.submit(job::cancelJob).get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    /** Best-effort bounded cancel used on teardown; a stuck master must not block the cleanup. */
    private static void cancelJobQuietly(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        try {
            cancelJobBounded(job);
        } catch (Throwable cancelFailure) {
            log.warn("Could not cancel job {} during teardown", job.getJobId(), cancelFailure);
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status for job " + job.getJobId()));
    }

    /**
     * Waits until the job stored enough periodic checkpoints for the restore point to be a real
     * checkpoint, and until the writer snapshot of the newest stored id is recorded.
     */
    private static void awaitCompletedCheckpoints(
            JobClient jobClient, long jobId, PeriodicSnapshotProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Long> storedIds = storedCheckpointIds(jobClient, jobId);
                            Assertions.assertFalse(
                                    storedIds.isEmpty(),
                                    "The pipeline must complete a periodic checkpoint before the"
                                            + " failure");
                            Assertions.assertTrue(
                                    recorder.snapshotRows().size() >= CHECKPOINTS_BEFORE_FAILURE,
                                    "The writer must snapshot at least "
                                            + CHECKPOINTS_BEFORE_FAILURE
                                            + " checkpoints before the failure, but the recorded"
                                            + " snapshots are "
                                            + recorder.snapshotRows());
                            long newest = Collections.max(storedIds);
                            Assertions.assertNotNull(
                                    recorder.snapshotRows(newest),
                                    "The writer snapshot of the newest completed checkpoint "
                                            + newest
                                            + " must be recorded, but the recorded snapshots are "
                                            + recorder.snapshotRows());
                        });
    }

    private static void awaitSnapshotFailure(PeriodicSnapshotProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    recorder.failureCheckpointId() > 0L,
                                    "The armed sink must reject exactly one checkpoint snapshot");
                            Assertions.assertEquals(
                                    1,
                                    recorder.restoreAttempts(),
                                    "The failed pipeline must be restored in place, but restoreWriter"
                                            + " was called "
                                            + recorder.restoreAttempts()
                                            + " times");
                        });
    }

    private static long awaitStoredCheckpointIdAbove(
            JobClient jobClient, long jobId, long checkpointId) {
        long[] observed = {-1L};
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<Long> storedIds = storedCheckpointIds(jobClient, jobId);
                            observed[0] =
                                    storedIds.stream()
                                            .filter(id -> id > checkpointId)
                                            .mapToLong(Long::longValue)
                                            .max()
                                            .orElse(-1L);
                            Assertions.assertTrue(
                                    observed[0] > checkpointId,
                                    "The restored pipeline must complete a checkpoint above "
                                            + checkpointId
                                            + ", but storage holds "
                                            + storedIds);
                        });
        return observed[0];
    }

    private static Set<Long> storedCheckpointIds(JobClient jobClient, long jobId) {
        List<JobPipelineCheckpointData> checkpointData =
                jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
        Set<Long> ids = new HashSet<>();
        if (checkpointData != null) {
            for (JobPipelineCheckpointData data : checkpointData) {
                ids.add(data.getCheckpointId());
            }
        }
        return ids;
    }

    private static int pipelineRestoreNum(HazelcastInstanceImpl node, long jobId) {
        JobMaster jobMaster = seaTunnelServer(node).getCoordinatorService().getJobMaster(jobId);
        Assertions.assertNotNull(jobMaster, "The job master of " + jobId + " is gone");
        Assertions.assertFalse(
                jobMaster.getPhysicalPlan().getPipelineList().isEmpty(), "The job has no pipeline");
        return jobMaster.getPhysicalPlan().getPipelineList().get(0).getPipelineRestoreNum();
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        seaTunnelServer(node)
                                                .getCoordinatorService()
                                                .getJobMaster(jobId),
                                        "The terminal job's master must be cleaned up"));
    }

    private static void awaitPoolReleased(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(node);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "A canceled job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                            IMap<PipelineLocation, Object> ownedSlotProfiles =
                                    node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
                            Assertions.assertTrue(
                                    ownedSlotProfiles.keySet().stream()
                                            .noneMatch(location -> location.getJobId() == jobId),
                                    "The canceled job must own no pipeline slots after cleanup");
                        });
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl node) {
        SeaTunnelServer server = seaTunnelServer(node);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }
}
