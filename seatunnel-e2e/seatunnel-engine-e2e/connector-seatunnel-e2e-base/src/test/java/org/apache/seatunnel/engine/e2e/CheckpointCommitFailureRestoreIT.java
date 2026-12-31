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
import org.apache.seatunnel.engine.e2e.commitfailure.CommitFailureProbe;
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
 * Guards the Zeta contract for a checkpoint whose aggregated sink commit fails after the checkpoint
 * became durable.
 *
 * <p><b>The contract.</b> A single in-JVM hybrid Zeta node with a fixed pool of three slots runs
 * one STREAMING {@code FakeSource -> test-only probe sink} pipeline (parallelism 1, {@code
 * checkpoint.interval=500}, {@code job.retry.times=3}). The sink owns an aggregated committer, so
 * the pipeline has a dedicated committer task group whose checkpoint state is the aggregated commit
 * info of the barrier, and whose {@code commit} the engine invokes only after the checkpoint is
 * durably stored. Once the test arms it, the committer throws from {@code commit} for exactly one
 * checkpoint. The engine must:
 *
 * <ol>
 *   <li>keep the durable checkpoint as the restore point: its id must stay in checkpoint storage
 *       and the restored writer must resume from its row counter, not from an older checkpoint and
 *       not from scratch;
 *   <li>restore the pipeline exactly once in place ({@code pipelineRestoreNum == 1}) without a
 *       second {@code createWriter}, and keep the job {@code RUNNING};
 *   <li>hand the aggregated commit info that was pending at that checkpoint back to the restored
 *       committer through {@code restoreCommit}, so the failed post-durability commit is retried
 *       instead of being lost (the committer task clears its in-memory commit-info map before it
 *       calls {@code commit}, so the only copy left is the checkpoint state);
 *   <li>resume checkpointing above the failed checkpoint and commit data above it afterwards;
 *   <li>release the job master and the whole fixed pool when the recovered job is cancelled.
 * </ol>
 *
 * <p>A second case runs the same pipeline with a sink that commits through a {@code SinkCommitter}
 * in the writer's own task. It has no committer task group, so instead of the {@code restoreCommit}
 * hand-off the restored writer task itself must commit the commit info of the durable checkpoint
 * again before it restores its writer.
 *
 * <p><b>Why this is not already covered.</b> {@code
 * SinkAggregatedCommitterTaskCheckpointCacheLeakIT} drives the committer task through checkpoints
 * that carry no commit info and asserts its caches stay bounded, and {@code
 * SplitClusterFaultToleranceIT} / {@code ClusterFaultToleranceIT} fail task groups, not the
 * post-durability commit of a completed checkpoint. The engine checkpoint tests fail the barrier,
 * the snapshot or the task instead: {@code CheckpointHistoryWindowIT} holds checkpoints open with
 * healthy tasks, {@code SavepointBusySourceBarrierIT} and {@code SavepointRestoreIT} cover
 * savepoint preconditions and the happy path, and {@code FailedJobCheckpointRestoreIT} fails {@code
 * write()} after a checkpoint completed and restores through the client with {@code
 * job.retry.times=0}. {@code CommitterStateRestoreIT} (open PR #13755) restores after a task
 * failure and asserts that the writer and the committer are handed the same completed checkpoint,
 * but its trigger is a {@code write()} failure between checkpoints: it never reaches the
 * post-durability commit notification, so it cannot show whether a failed commit retracts the
 * checkpoint it belongs to. Connector-level commit failure tests (for example the transactional
 * sink suites) assert the sink's own commit semantics, not which checkpoint the engine restores and
 * re-delivers to the committer. No engine E2E makes {@code SinkAggregatedCommitter#commit} throw
 * for a checkpoint that is already stored and then inspects the restore point and the {@code
 * restoreCommit} hand-off.
 *
 * <p><b>Regression it catches.</b> If the engine treats the failed commit as a failed checkpoint
 * and drops it from storage, or restores from the previous checkpoint, the restored writer's row
 * counter and the restored commit info both point below the failed checkpoint: the rows prepared at
 * that checkpoint are never committed. If the committer task's state is not restored, {@code
 * restoreCommit} is never called and the commit is silently lost. If the failure leaks the
 * committer's slot or the job master, the capacity assertions fail.
 */
@Slf4j
public class CheckpointCommitFailureRestoreIT {

    /**
     * One STREAMING FakeSource -> probe sink pipeline with a one-shot aggregated commit failure.
     */
    private static final String CONF_FILE =
            "commit-failure/stream_fake_to_commit_failure_sink.conf";

    /** Probe key hard-coded in the job conf; the test arms the same recorder. */
    private static final String PROBE_KEY = "commit-failure";

    /** The same pipeline with a sink that commits in the writer's own task. */
    private static final String WRITER_TASK_COMMIT_CONF_FILE =
            "commit-failure/stream_fake_to_writer_task_commit_failure_sink.conf";

    private static final String WRITER_TASK_COMMIT_PROBE_KEY = "commit-failure-writer-task";

    /**
     * Fixed slots of the only node. That is exactly what the job needs: one split-enumerator task
     * group, one chained source/sink task group and one aggregated committer task group for
     * parallelism 1. The sink that commits in the writer's task has no committer task group and
     * leaves one slot free.
     */
    private static final int POOL_SIZE = 3;

    /** Completed checkpoints required before the test injects the commit failure. */
    private static final int CHECKPOINTS_BEFORE_FAILURE = 3;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;

    /** Upper bound for a client cancellation; it must never delay the test-owned teardown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    private static final long RESTORE_TIMEOUT_SECONDS = 180L;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;

    @Test
    public void testFailedCommitRestoresFromTheDurableCheckpoint() throws Exception {
        runFailedCommitRestore(
                "testFailedCommitRestoresFromTheDurableCheckpoint", CONF_FILE, PROBE_KEY, false);
    }

    /**
     * The same contract for a sink that commits through a {@code SinkCommitter} in the writer's own
     * task. No committer task holds the commit info of the checkpoint, so the engine has to keep it
     * in the writer task's checkpoint state and commit it again when the pipeline is restored.
     * Without that the rows prepared at the checkpoint whose commit failed are never committed.
     */
    @Test
    public void testFailedCommitInTheWriterTaskIsCommittedAgainAfterTheRestore() throws Exception {
        runFailedCommitRestore(
                "testFailedCommitInTheWriterTaskIsCommittedAgainAfterTheRestore",
                WRITER_TASK_COMMIT_CONF_FILE,
                WRITER_TASK_COMMIT_PROBE_KEY,
                true);
    }

    private void runFailedCommitRestore(
            String testCaseName, String confFile, String probeKey, boolean commitInWriterTask)
            throws Exception {
        String testClusterName = "CheckpointCommitFailureRestoreIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        try {
            CommitFailureProbe.reset(probeKey);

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
                                    TestUtils.getResource(confFile), jobConfig, seaTunnelConfig)
                            .execute();
            long jobId = job.getJobId();

            awaitJobStatus(job, JobStatus.RUNNING);
            CommitFailureProbe.Recorder recorder = CommitFailureProbe.recorder(probeKey);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            recorder.writerCreations(),
                                            "The pipeline must start with exactly one writer"
                                                    + " before the injected failure, but"
                                                    + " createWriter was called "
                                                    + recorder.writerCreations()
                                                    + " times"));

            // Precondition: several checkpoints completed, so the restore point is provably not
            // the initial state, and the committer really committed data before the failure.
            awaitCompletedCheckpoints(jobClient, jobId, recorder);

            recorder.armCommitFailure();
            awaitCommitFailure(recorder);

            long rowsAtFailure = recorder.failureRows();
            Assertions.assertTrue(
                    rowsAtFailure > 0L,
                    "The rejected commit must carry a non-empty aggregated commit info");
            long failingCheckpointId = checkpointOfRows(recorder, rowsAtFailure);
            Assertions.assertTrue(
                    failingCheckpointId > 0L,
                    "The rejected commit must belong to a checkpoint the writer snapshotted, but"
                            + " no snapshot carries "
                            + rowsAtFailure
                            + " rows: "
                            + recorder.snapshotRows());

            // The checkpoint whose commit failed was already durable, so it must stay the restore
            // point. This is the core of the contract: the commit runs after publication, and a
            // commit failure must not retract the checkpoint.
            Set<Long> storedIds = storedCheckpointIds(jobClient, jobId);
            Assertions.assertTrue(
                    storedIds.contains(failingCheckpointId),
                    "The checkpoint whose commit failed must stay durable, but storage holds "
                            + storedIds
                            + " and the failed checkpoint is "
                            + failingCheckpointId);

            awaitRestore(recorder);
            Assertions.assertEquals(
                    rowsAtFailure,
                    recorder.restoredRows(),
                    "The restored writer must resume from the durable checkpoint "
                            + failingCheckpointId
                            + ", but the restored row counter was "
                            + recorder.restoredRows());
            Assertions.assertEquals(
                    recorder.snapshotRows(failingCheckpointId).longValue(),
                    recorder.restoredRows(),
                    "The restored writer must resume from the state snapshotted for checkpoint "
                            + failingCheckpointId);
            Assertions.assertEquals(
                    1,
                    recorder.writerCreations(),
                    "The failed pipeline must be restored in place, not redeployed from scratch:"
                            + " createWriter was called "
                            + recorder.writerCreations()
                            + " times");
            Assertions.assertEquals(
                    1,
                    pipelineRestoreNum(node, jobId),
                    "Exactly one in-place restore attempt must be spent on the injected failure");
            awaitJobStatus(job, JobStatus.RUNNING);

            if (commitInWriterTask) {
                // The restored writer task must have committed the commit info of the durable
                // checkpoint again before its writer was restored: the rejected attempt and this
                // one. Nothing else could commit the same row counter by then.
                Assertions.assertEquals(
                        2,
                        Collections.frequency(recorder.committedRowsAtRestore(), rowsAtFailure),
                        "The restored writer task must commit the commit info of checkpoint "
                                + failingCheckpointId
                                + " ("
                                + rowsAtFailure
                                + " rows) again, but when the writer was restored the committer"
                                + " had seen "
                                + recorder.committedRowsAtRestore());
            } else {
                awaitRestoreCommit(recorder, rowsAtFailure, failingCheckpointId);
            }

            // Checkpointing and committing must resume above the failed checkpoint.
            long firstCheckpointAfterRestore =
                    awaitStoredCheckpointIdAbove(jobClient, jobId, failingCheckpointId);
            Awaitility.await()
                    .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            recorder.committedRows().stream()
                                                    .anyMatch(rows -> rows > rowsAtFailure),
                                            "A checkpoint after the restore must commit data above"
                                                    + " the failed commit ("
                                                    + rowsAtFailure
                                                    + " rows), but the committer only saw "
                                                    + recorder.committedRows()));

            cancelJobBounded(job);
            awaitJobStatus(job, JobStatus.CANCELED);
            awaitJobMasterRemoved(node, jobId);
            awaitPoolReleased(node, jobId);
            log.warn(
                    "Job {} restored from checkpoint {} ({} rows) after its commit failed and"
                            + " re-committed the pending commit info; checkpoint {} followed",
                    jobId,
                    failingCheckpointId,
                    rowsAtFailure,
                    firstCheckpointAfterRestore);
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
            CommitFailureProbe.remove(probeKey);
        }
    }

    /**
     * Cancels the job on a test-owned daemon executor and waits at most {@link
     * #CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins a master-bound future without any test-controlled
     * timeout. Running it here keeps the cleanup reachable when the master does not answer; the
     * daemon thread is abandoned after the bounded wait.
     */
    private static void cancelJobBounded(ClientJobProxy job) throws Exception {
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "checkpoint-commit-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cancelExecutor
                    .submit(
                            () -> {
                                job.cancelJob();
                                return null;
                            })
                    .get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    /** Best-effort bounded cancel used on teardown; it must never block the node shutdown. */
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

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // A fixed pool makes the capacity accounting observable: the job owns exactly all slots
        // while it runs and must return all of them after the cancel.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // The restore must be admitted immediately; queueing it would be a different contract.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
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
     * checkpoint, until the writer snapshot of the newest stored id is recorded, and until the
     * committer really committed an earlier checkpoint.
     */
    private static void awaitCompletedCheckpoints(
            JobClient jobClient, long jobId, CommitFailureProbe.Recorder recorder) {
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
                            Assertions.assertFalse(
                                    recorder.committedRows().isEmpty(),
                                    "The aggregated committer must commit an earlier checkpoint"
                                            + " before the failure");
                            long newest = Collections.max(storedIds);
                            Assertions.assertNotNull(
                                    recorder.snapshotRows(newest),
                                    "The writer snapshot of the newest completed checkpoint "
                                            + newest
                                            + " must be recorded, but the recorded snapshots are "
                                            + recorder.snapshotRows());
                        });
    }

    private static void awaitCommitFailure(CommitFailureProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.failureRows() > 0L,
                                        "The armed committer must reject exactly one checkpoint"
                                                + " commit"));
    }

    private static void awaitRestore(CommitFailureProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        1,
                                        recorder.restoreAttempts(),
                                        "The failed pipeline must be restored in place, but"
                                                + " restoreWriter was called "
                                                + recorder.restoreAttempts()
                                                + " times"));
    }

    /**
     * Waits until the pending aggregated commit info of the durable checkpoint is handed back to
     * the restored committer. The committer task clears its in-memory map before commit, so the
     * checkpoint state is the only remaining copy.
     */
    private static void awaitRestoreCommit(
            CommitFailureProbe.Recorder recorder, long rowsAtFailure, long failingCheckpointId) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.restoredCommitRows().contains(rowsAtFailure),
                                        "The restored committer must be asked to re-commit the"
                                                + " pending commit info of checkpoint "
                                                + failingCheckpointId
                                                + " ("
                                                + rowsAtFailure
                                                + " rows), but restoreCommit received "
                                                + recorder.restoredCommitRows()));
    }

    /**
     * Resolves the checkpoint id whose writer snapshot carries the given row counter.
     *
     * <p>The commit info of a barrier is the writer's row counter at that barrier, and the row
     * counter strictly grows between checkpoints, so the id is unique in practice; the highest
     * matching id is used to stay deterministic if two barriers ever snapshot the same counter.
     */
    private static long checkpointOfRows(CommitFailureProbe.Recorder recorder, long rows) {
        return recorder.snapshotRows().entrySet().stream()
                .filter(entry -> entry.getValue() == rows)
                .mapToLong(Map.Entry::getKey)
                .max()
                .orElse(-1L);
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
