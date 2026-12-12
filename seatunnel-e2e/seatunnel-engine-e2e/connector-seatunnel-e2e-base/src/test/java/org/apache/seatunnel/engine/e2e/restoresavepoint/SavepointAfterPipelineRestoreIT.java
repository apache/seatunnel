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

package org.apache.seatunnel.engine.e2e.restoresavepoint;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * End-to-end guard for the savepoint taken <em>after</em> an in-place pipeline restore.
 *
 * <p>{@code SubPlan#stateProcess} restores a failed pipeline in place from {@code
 * latestCompletedCheckpoint} without replacing the job, and {@code CheckpointCoordinator} keeps
 * running on the same coordinator instance afterwards. A stop-with-savepoint request that arrives
 * after that restore therefore has to capture the state of the <em>restored</em> attempt: its
 * checkpoint id has to continue above the restore point, its writer state has to be the row counter
 * the restored writer currently holds, and the resulting savepoint has to be accepted as a recovery
 * point by {@code RestoreMode.SAVEPOINT}.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The savepoint is the only recovery
 * artifact an operator can hold on to, and it is produced by the same coordinator that just went
 * through a reset. If the reset left the coordinator pointing at the pre-failure checkpoint, or
 * restored the id counter, the savepoint either reuses an id at or below the restore point (the
 * restored job then resumes from rows it has already written) or publishes the pre-failure writer
 * state instead of the current one (silent row loss on the next restore). Both outcomes look
 * healthy: the savepoint request returns, the job reaches {@code SAVEPOINT_DONE}, and only the next
 * restore exposes the lost rows.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT}, {@code
 * SavepointClusterRestartRestoreIT}, {@code MultiPipelineSavepointRestoreIT} and {@code
 * SavepointBusySourceBarrierIT} take savepoints from a job that never failed. The in-place restore
 * tests ({@code ClusterFaultToleranceTwoPipelineIT}, the restore-point guard, the checkpoint
 * timeout recovery test) stop at "the restored pipeline keeps running"; none of them takes a
 * savepoint from the restored attempt and then restores <em>that</em> savepoint. {@code
 * SavepointRestoreRetryIT} restores a savepoint twice but never creates the savepoint after an
 * in-place restore.
 *
 * <p><b>What this test proves.</b> A single STREAMING {@code FakeSource -> probe sink} pipeline
 * runs against one in-JVM hybrid node, the sink fails once after four completed checkpoints, the
 * pipeline restores in place, and then a real client stop-with-savepoint request runs against the
 * restored attempt. The contract is:
 *
 * <ol>
 *   <li>the job-level status never leaves {@code RUNNING} while the pipeline fails and restores,
 *       and the pipeline is restored exactly once from a checkpoint whose writer state is non-empty
 *       and was snapshotted before the failure;
 *   <li>the savepoint request completes, the job reaches {@code SAVEPOINT_DONE}, and the savepoint
 *       carries a checkpoint id strictly above the restore point with the row counter of the
 *       restored writer generation, not of the failed one;
 *   <li>restoring that savepoint into the same job id hands the new writer exactly the savepoint's
 *       checkpoint id and row counter, proving the savepoint is a real recovery point and not a
 *       re-labelled periodic checkpoint;
 *   <li>the restored job reaches {@code RUNNING}, keeps consuming rows beyond the savepoint state
 *       and cancels cleanly to {@code CANCELED}.
 * </ol>
 */
@Slf4j
public class SavepointAfterPipelineRestoreIT {

    /** Test conf with one STREAMING FakeSource -> probe sink pipeline. */
    private static final String TEMPLATE_CONF = "restore-savepoint/stream_fake_to_probe_sink.conf";

    /** Fixed pool of the single hybrid node: enumerator + writer group + two spare slots. */
    private static final int SLOT_NUM = 4;

    /** Completed checkpoints the sink must have snapshotted before the test injects the failure. */
    private static final int SNAPSHOTS_BEFORE_FAILURE = 4;

    private static final long STATE_TIMEOUT_SECONDS = 180L;
    private static final long RESTORE_TIMEOUT_SECONDS = 120L;
    private static final long SAVEPOINT_TIMEOUT_SECONDS = 120L;
    private static final long CANCEL_TIMEOUT_SECONDS = 60L;

    @Test
    public void testSavepointAfterPipelineRestoreCapturesRestoredState() throws Exception {
        String testCaseName = "testSavepointAfterPipelineRestoreCapturesRestoredState";
        String testClusterName = "SavepointAfterPipelineRestoreIT_" + System.currentTimeMillis();
        String probeKey = "restore-savepoint-probe-" + System.nanoTime();
        Path confFile =
                Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime() + ".conf");
        Files.createDirectories(confFile.getParent());

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy job = null;
        StatusSampler sampler = null;
        try {
            Map<String, String> values = new HashMap<>();
            values.put("probe_key", probeKey);
            TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());

            SeaTunnelConfig clusterConfig = getSeaTunnelConfig(testClusterName);
            node = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            SeaTunnelServer server = seaTunnelServer(node);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            RestoreSavepointProbe.Recorder recorder = RestoreSavepointProbe.recorder(probeKey);
            job =
                    engineClient
                            .createExecutionContext(confFile.toString(), jobConfig, clusterConfig)
                            .execute();
            long jobId = job.getJobId();
            log.warn("Submitted job {}", jobId);
            awaitJobStatus(job, JobStatus.RUNNING, "the initial pipeline to run");

            // The failure must land after at least one completed checkpoint, otherwise there is no
            // restore point and the pipeline would be redeployed from scratch.
            awaitSnapshotCount(recorder, 1, SNAPSHOTS_BEFORE_FAILURE);
            long rowsWhenArmed = recorder.currentRows();
            Assertions.assertTrue(
                    rowsWhenArmed > 0,
                    "The pipeline must have written rows before the failure is armed, but wrote "
                            + rowsWhenArmed);
            log.warn("Job {} wrote {} rows before the failure was armed", jobId, rowsWhenArmed);

            sampler = new StatusSampler(node, jobId);
            sampler.start();
            recorder.arm();

            awaitFailure(recorder);
            awaitOpenCount(recorder, 2);
            sampler.stop();
            sampler.assertOnlyRunning();

            // Phase 1: the failed attempt must have been restored in place from a real checkpoint.
            // The upper bound of the restore point is the snapshot cursor the failing generation
            // recorded when it raised the failure, not a sample the test thread took before arming:
            // periodic checkpoints keep completing in that window, and any of them is a legitimate
            // restore point as long as the failed writer had already snapshotted it.
            long failureSnapshotId = recorder.failedSnapshotId();
            Assertions.assertEquals(
                    1,
                    recorder.failedGeneration(),
                    "The injected failure must be taken by the initial writer generation");
            Assertions.assertTrue(
                    failureSnapshotId >= 0L,
                    "The failing writer must have snapshotted at least one checkpoint before it"
                            + " raised the failure, but its cursor is "
                            + failureSnapshotId);
            List<RestoreSavepointProbe.OpenRecord> opens = recorder.opens();
            RestoreSavepointProbe.OpenRecord restored = opens.get(1);
            long restorePointId = restored.getRestoredCheckpointId();
            long restoredRows = restored.getRestoredRows();
            Assertions.assertTrue(
                    restoredRows > 0,
                    "The restored writer must resume from a non-empty writer state: " + restored);
            RestoreSavepointProbe.SnapshotRecord restorePoint = recorder.snapshot(restorePointId);
            Assertions.assertNotNull(
                    restorePoint,
                    "The restore point "
                            + restorePointId
                            + " of the writer was never snapshotted, snapshots: "
                            + recorder.snapshots());
            Assertions.assertEquals(
                    1,
                    restorePoint.getGeneration(),
                    "The restore point must be a snapshot of the failed generation 1, but was "
                            + restorePoint);
            Assertions.assertEquals(
                    restoredRows,
                    restorePoint.getRows(),
                    "The restored row counter must be exactly the state snapshotted at checkpoint "
                            + restorePointId);
            Assertions.assertTrue(
                    restorePointId <= failureSnapshotId,
                    "The restore point ("
                            + restorePointId
                            + ") must be a checkpoint the failing writer had already snapshotted"
                            + " when it raised the failure (writer-side cursor "
                            + failureSnapshotId
                            + ")");
            Assertions.assertTrue(
                    restoredRows <= recorder.failedRows(),
                    "The restored row counter ("
                            + restoredRows
                            + ") cannot exceed the rows written when the failure fired ("
                            + recorder.failedRows()
                            + ")");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    job.getJobStatus(),
                    "A cancel-free pipeline restore must keep the job RUNNING");
            Assertions.assertEquals(
                    1,
                    pipelineRestoreNum(node, jobId),
                    "The injected failure must consume exactly one in-place restore attempt");

            // Phase 2: the restored attempt has to checkpoint above the restore point and above
            // the restored row counter before the savepoint request. A checkpoint that only
            // repeats the restore point's row counter would let a savepoint that reuses the
            // pre-failure state pass the assertions below, so the row counter must strictly grow.
            RestoreSavepointProbe.SnapshotRecord postRestoreCheckpoint =
                    awaitSnapshotProgress(recorder, 2, restorePointId, restoredRows);
            Assertions.assertTrue(
                    postRestoreCheckpoint.getRows() > restoredRows,
                    "A post-restore checkpoint must capture rows written after the restore: "
                            + postRestoreCheckpoint
                            + " vs restored rows "
                            + restoredRows);
            log.warn(
                    "Job {} restored from checkpoint {} with {} rows and checkpointed above it at"
                            + " {} with {} rows",
                    jobId,
                    restorePointId,
                    restoredRows,
                    postRestoreCheckpoint.getCheckpointId(),
                    postRestoreCheckpoint.getRows());

            long snapshotsBeforeSavepoint = recorder.snapshots().size();
            stopWithSavepointWithinBound(
                    engineClient, job, node, jobId, "after an in-place restore");

            // Phase 3: the savepoint must be built from the restored generation and must continue
            // the checkpoint id sequence above the restore point.
            List<RestoreSavepointProbe.SnapshotRecord> restoredSnapshots =
                    recorder.snapshotsOfGeneration(2);
            Assertions.assertFalse(
                    restoredSnapshots.isEmpty(),
                    "The restored generation never snapshotted a checkpoint");
            RestoreSavepointProbe.SnapshotRecord savepointState =
                    restoredSnapshots.get(restoredSnapshots.size() - 1);
            Assertions.assertTrue(
                    recorder.snapshots().size() > snapshotsBeforeSavepoint,
                    "The savepoint request must produce a new snapshot after the post-restore"
                            + " checkpoint, but the snapshot log did not grow");
            Assertions.assertTrue(
                    savepointState.getCheckpointId() > restorePointId,
                    "The savepoint checkpoint id ("
                            + savepointState.getCheckpointId()
                            + ") must be above the in-place restore point ("
                            + restorePointId
                            + "); otherwise the restored job would resume from rows it has already"
                            + " written");
            Assertions.assertTrue(
                    savepointState.getRows() > restoredRows,
                    "The savepoint must capture the restored writer state plus the rows written"
                            + " after the restore, but it captured "
                            + savepointState.getRows()
                            + " rows against "
                            + restoredRows
                            + " restored rows");
            Assertions.assertTrue(
                    savepointState.getRows() >= postRestoreCheckpoint.getRows(),
                    "The savepoint cannot carry fewer rows than the last periodic checkpoint of the"
                            + " restored attempt: "
                            + savepointState
                            + " vs "
                            + postRestoreCheckpoint);
            log.warn(
                    "Job {} savepointed the restored attempt at checkpoint {} with {} rows",
                    jobId,
                    savepointState.getCheckpointId(),
                    savepointState.getRows());

            // Phase 4: RestoreMode.SAVEPOINT must accept exactly that savepoint and hand the
            // restored writer its checkpoint id and row counter.
            job = null;
            ClientJobProxy restoredFromSavepoint =
                    engineClient
                            .restoreExecutionContext(
                                    confFile.toString(), jobConfig, clusterConfig, jobId)
                            .execute();
            awaitJobStatus(
                    restoredFromSavepoint, JobStatus.RUNNING, "the savepoint restore to run");
            awaitOpenCount(recorder, 3);
            RestoreSavepointProbe.OpenRecord savepointOpen = recorder.opens().get(2);
            Assertions.assertEquals(
                    savepointState.getCheckpointId(),
                    savepointOpen.getRestoredCheckpointId(),
                    "The job restored from the savepoint must resume from the savepoint checkpoint"
                            + " id, but resumed from "
                            + savepointOpen.getRestoredCheckpointId());
            Assertions.assertEquals(
                    savepointState.getRows(),
                    savepointOpen.getRestoredRows(),
                    "The job restored from the savepoint must resume with the savepoint row"
                            + " counter");
            Assertions.assertTrue(
                    savepointOpen.getRestoredRows() > restoredRows,
                    "The savepoint restore must resume above the in-place restore point ("
                            + restoredRows
                            + " rows), otherwise it used the pre-failure state: "
                            + savepointOpen);
            awaitRowsBeyond(recorder, savepointOpen.getRestoredRows() + 20);
            log.warn(
                    "Job {} restored from the savepoint at checkpoint {} with {} rows and kept"
                            + " consuming rows",
                    jobId,
                    savepointOpen.getRestoredCheckpointId(),
                    savepointOpen.getRestoredRows());

            restoredFromSavepoint.cancelJob();
            awaitJobStatus(restoredFromSavepoint, JobStatus.CANCELED, "the restored job to cancel");
        } finally {
            final ClientJobProxy jobToCancel = job;
            cleanupQuietly(
                    "cancel job",
                    () -> {
                        if (jobToCancel != null) {
                            jobToCancel.cancelJob();
                        }
                    });
            final StatusSampler samplerToStop = sampler;
            cleanupQuietly(
                    "stop status sampler",
                    () -> {
                        if (samplerToStop != null) {
                            samplerToStop.stop();
                        }
                    });
            final SeaTunnelClient clientToClose = engineClient;
            cleanupQuietly(
                    "close engine client",
                    () -> {
                        if (clientToClose != null) {
                            clientToClose.close();
                        }
                    });
            final HazelcastInstanceImpl nodeToStop = node;
            cleanupQuietly(
                    "shut down node",
                    () -> {
                        if (nodeToStop != null) {
                            nodeToStop.shutdown();
                        }
                    });
            RestoreSavepointProbe.remove(probeKey);
            cleanupQuietly("delete test conf", () -> Files.deleteIfExists(confFile));
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots keep the fixture close to a production cluster: the restored pipeline has to
        // share one stable pool with the enumerator task instead of relying on dynamic allocation.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl node, long jobId) {
        return seaTunnelServer(node).getCoordinatorService().getJobMaster(jobId);
    }

    private static int pipelineRestoreNum(HazelcastInstanceImpl node, long jobId) {
        JobMaster jobMaster = jobMaster(node, jobId);
        Assertions.assertNotNull(jobMaster, "The job master of " + jobId + " is gone");
        Assertions.assertFalse(
                jobMaster.getPhysicalPlan().getPipelineList().isEmpty(), "The job has no pipeline");
        return jobMaster.getPhysicalPlan().getPipelineList().get(0).getPipelineRestoreNum();
    }

    private static void awaitJobStatus(
            ClientJobProxy job, JobStatus expectedStatus, String description) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status while waiting for "
                                                + description
                                                + " of job "
                                                + job.getJobId()));
    }

    private static void awaitSnapshotCount(
            RestoreSavepointProbe.Recorder recorder, int generation, int expectedSnapshots) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.snapshotsOfGeneration(generation).size()
                                                >= expectedSnapshots,
                                        "Generation "
                                                + generation
                                                + " must snapshot at least "
                                                + expectedSnapshots
                                                + " checkpoints, but its snapshots were "
                                                + recorder.snapshotsOfGeneration(generation)));
    }

    private static void awaitFailure(RestoreSavepointProbe.Recorder recorder) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.hasFailed(),
                                        "The armed sink must fail exactly once"));
    }

    private static void awaitOpenCount(
            RestoreSavepointProbe.Recorder recorder, int expectedOpenCount) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedOpenCount,
                                        recorder.openCount(),
                                        "Expected "
                                                + expectedOpenCount
                                                + " writer creations, but the writer open log is "
                                                + recorder.opens()));
    }

    private static RestoreSavepointProbe.SnapshotRecord awaitSnapshotProgress(
            RestoreSavepointProbe.Recorder recorder, int generation, long checkpointId, long rows) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.snapshotsOfGeneration(generation).stream()
                                                .anyMatch(
                                                        snapshot ->
                                                                snapshot.getCheckpointId()
                                                                                > checkpointId
                                                                        && snapshot.getRows()
                                                                                > rows),
                                        "Generation "
                                                + generation
                                                + " must checkpoint above "
                                                + checkpointId
                                                + " with more than "
                                                + rows
                                                + " rows, but its snapshots were "
                                                + recorder.snapshotsOfGeneration(generation)));
        return recorder.snapshotsOfGeneration(generation).stream()
                .filter(
                        snapshot ->
                                snapshot.getCheckpointId() > checkpointId
                                        && snapshot.getRows() > rows)
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "No snapshot above "
                                                + checkpointId
                                                + " with more than "
                                                + rows
                                                + " rows was recorded"));
    }

    private static void awaitRowsBeyond(
            RestoreSavepointProbe.Recorder recorder, long expectedRows) {
        Awaitility.await()
                .atMost(RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        recorder.currentRows() > expectedRows,
                                        "The restored pipeline must keep consuming rows beyond the"
                                                + " saved state; current rows "
                                                + recorder.currentRows()
                                                + ", expected more than "
                                                + expectedRows));
    }

    /**
     * Issues a real client stop-with-savepoint request and requires the job to reach {@code
     * SAVEPOINT_DONE} and be released by the coordinator. The client call blocks until the master's
     * savepoint future settles, so it is driven from a separate thread to keep the bound under the
     * test's control.
     */
    private static void stopWithSavepointWithinBound(
            SeaTunnelClient engineClient,
            ClientJobProxy jobProxy,
            HazelcastInstanceImpl node,
            long jobId,
            String phase)
            throws InterruptedException {
        long requestedAt = System.currentTimeMillis();
        CompletableFuture<Void> savepointRequest =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepointRequest.get(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.warn(
                    "stop-with-savepoint ({}) of job {} completed in {} ms",
                    phase,
                    jobId,
                    System.currentTimeMillis() - requestedAt);
        } catch (TimeoutException e) {
            Assertions.fail(
                    "stop-with-savepoint ("
                            + phase
                            + ") did not complete within "
                            + SAVEPOINT_TIMEOUT_SECONDS
                            + "s; job status is "
                            + jobProxy.getJobStatus());
        } catch (ExecutionException e) {
            Assertions.fail(
                    "stop-with-savepoint ("
                            + phase
                            + ") failed instead of completing: "
                            + ExceptionUtils.getMessage(e.getCause()));
        }

        awaitJobStatus(jobProxy, JobStatus.SAVEPOINT_DONE, "the savepoint of " + phase);
        Awaitility.await()
                .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        jobMaster(node, jobId),
                                        "Coordinator still holds the savepointed job " + jobId));
    }

    /**
     * Samples the job-level status while the pipeline fails and is restored. The loop reads the
     * master's in-memory state, so a 50 ms interval cannot miss a status change that lasts longer
     * than one poll.
     */
    private static final class StatusSampler {

        private static final long SAMPLE_INTERVAL_MILLIS = 50L;

        private final HazelcastInstanceImpl node;
        private final long jobId;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final List<JobStatus> observed = new CopyOnWriteArrayList<>();
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private final AtomicLong samples = new AtomicLong();
        private Thread thread;

        StatusSampler(HazelcastInstanceImpl node, long jobId) {
            this.node = node;
            this.jobId = jobId;
        }

        void start() {
            thread =
                    new Thread(
                            () -> {
                                while (running.get()) {
                                    sample();
                                    try {
                                        Thread.sleep(SAMPLE_INTERVAL_MILLIS);
                                    } catch (InterruptedException e) {
                                        Thread.currentThread().interrupt();
                                        return;
                                    }
                                }
                            },
                            "SavepointAfterPipelineRestoreIT-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        void stop() {
            running.set(false);
            if (thread != null) {
                thread.interrupt();
                try {
                    thread.join(TimeUnit.SECONDS.toMillis(5));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                thread = null;
            }
        }

        void assertOnlyRunning() {
            Assertions.assertTrue(
                    samples.get() > 0, "The status sampler did not observe the restore window");
            Assertions.assertTrue(
                    anomalies.isEmpty(),
                    "The job must stay RUNNING while a pipeline is restored, but observed: "
                            + anomalies);
            Set<JobStatus> distinct = new LinkedHashSet<>(observed);
            Assertions.assertEquals(
                    Collections.singleton(JobStatus.RUNNING),
                    distinct,
                    "The job status must stay RUNNING across the pipeline failure and restore, but"
                            + " observed "
                            + distinct);
        }

        private void sample() {
            try {
                JobMaster jobMaster = jobMaster(node, jobId);
                if (jobMaster != null) {
                    JobStatus status = jobMaster.getJobStatus();
                    if (status != null) {
                        observed.add(status);
                        if (status != JobStatus.RUNNING) {
                            anomalies.add("job status left RUNNING: " + status);
                        }
                    }
                }
                samples.incrementAndGet();
            } catch (Throwable t) {
                anomalies.add("sampling failed: " + t);
            }
        }
    }

    /**
     * Runs one teardown step. Failures are logged instead of thrown, so the remaining steps still
     * run and an assertion failure that is already propagating is preserved.
     */
    private static void cleanupQuietly(String description, Executable cleanup) {
        try {
            cleanup.execute();
        } catch (Throwable e) {
            log.warn("Teardown step '{}' failed; continuing with teardown", description, e);
        }
    }
}
