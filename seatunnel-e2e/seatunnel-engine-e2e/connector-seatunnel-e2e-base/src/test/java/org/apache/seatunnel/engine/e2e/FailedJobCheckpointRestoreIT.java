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
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.e2e.common.util.JobIdGenerator;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.e2e.failedjobrestore.FailOnceSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * E2E guard for the recovery value of a failed job's last completed checkpoint.
 *
 * <p><b>Contract under test.</b> When a pipeline fails permanently and {@code job.retry.times} is
 * exhausted, the job becomes {@code FAILED}, but the checkpoints it completed before the failure
 * are still the operator's only recovery point. The engine must therefore (1) keep the failed job's
 * stored checkpoints instead of deleting them during terminal cleanup, (2) stop the failed job's
 * checkpoint scheduling so no further checkpoint is written for a job that will not consume it, and
 * (3) let a new job id restore from that checkpoint with {@code RestoreMode#CHECKPOINT}, continuing
 * the checkpoint id sequence above the source's last completed checkpoint rather than silently
 * starting from scratch.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> All three steps run only on the
 * failure path, which is the least exercised terminal transition. The cleanup decision lives in
 * {@code CheckpointManager#clearCheckpointIfNeed(JobStatus)} and is keyed on the terminal status:
 * only {@code FINISHED} and {@code CANCELED} delete checkpoint data, and only when savepoint
 * handling and {@code checkpoint.retain-after-job-cancelled} do not apply. Adding {@code FAILED} to
 * that list looks like a plausible cleanup hardening but destroys every failure recovery, and the
 * client-visible job status does not change. Likewise, if the checkpoint coordinator is not torn
 * down with the failed job, it keeps writing checkpoints under the failed job id while the restored
 * job consumes an older one. And if the restore path stops seeding its checkpoint id counter from
 * the loaded checkpoint, the destination job still reports {@code RUNNING} and still completes
 * checkpoints, so the mistake only surfaces when the next restore reads an id that was overwritten.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code CheckpointRestoreWithStopIT}
 * restores from a checkpoint of a job that was stopped with {@code CANCELED} and configured with
 * {@code checkpoint.retain-after-job-cancelled=true}; the retention decision it exercises is the
 * explicit-retain branch, not the failure branch. {@code CheckpointRestoreRunningSourceIT} guards
 * the terminal-source precondition against a live source, and its restore source is a cancelled
 * job. {@code SavepointClusterRestartRestoreIT} and {@code SavepointRestoreRetryIT} restore
 * savepoints. No E2E currently fails a job, checks that its checkpoint data survives the failure
 * cleanup, and restores from it.
 *
 * <p><b>Verification.</b> The test runs a real single-node Zeta cluster with local-file checkpoint
 * storage and a slow test sink. It waits for several completed periodic checkpoints, then arms the
 * sink to fail once, so the failure is strictly after an observed checkpoint. With {@code
 * job.retry.times=0} the job must end {@code FAILED}. The test then requires that the failed job's
 * checkpoint files still exist and that their names stop changing (no zombie checkpoint
 * coordinator), and restores a fresh destination job from that checkpoint. The destination must
 * reach {@code RUNNING}, write new rows, and its earliest retained checkpoint id must be greater
 * than the source's last completed checkpoint id; a from-scratch restore would start at id 1 and be
 * caught by that assertion. The test is kept in its own class because the failure-armed sink and
 * its static counters must not leak into the sibling restore tests.
 */
@Slf4j
public class FailedJobCheckpointRestoreIT {

    private static final String CONF_FILE =
            "failed-job-checkpoint/stream_fake_to_fail_once_sink.conf";

    /** The fixture produces exactly one pipeline, so checkpoint lookups can pin its id. */
    private static final int PIPELINE_ID = 1;

    /** Upper bound for cluster formation and every job-status transition. */
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /**
     * Number of completed checkpoints required before the sink is armed. Keeping this well above
     * the storage's retained-checkpoint count means a from-scratch restore cannot accidentally
     * outrun the source's checkpoint ids inside the observation window.
     */
    private static final long REQUIRED_CHECKPOINTS_BEFORE_FAILURE = 5L;

    /** Rows written after arming before the single intentional failure. */
    private static final int WRITES_BEFORE_FAILURE = 50;

    /** Local-file checkpoint storage namespace configured by the shared test seatunnel.yaml. */
    private static final String CHECKPOINT_STORAGE_ROOT = "/tmp/seatunnel/checkpoint_snapshot/";

    @Test
    public void testFailedJobKeepsCheckpointAndRestoresFromIt() throws Exception {
        String testClusterName = "FailedJobCheckpointRestoreIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy sourceJob = null;
        ClientJobProxy restoredJob = null;
        long sourceJobId = -1L;
        long destinationJobId = JobIdGenerator.newJobId();

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            FailOnceSinkWriter.reset();

            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            Common.setDeployMode(DeployMode.CLIENT);

            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            String confPath = TestUtils.getResource(CONF_FILE);
            JobConfig sourceConfig = new JobConfig();
            sourceConfig.setName("failed-job-checkpoint-source");
            sourceJob =
                    engineClient
                            .createExecutionContext(confPath, sourceConfig, seaTunnelConfig)
                            .execute();
            sourceJobId = sourceJob.getJobId();
            awaitJobStatus(sourceJob, JobStatus.RUNNING);

            JobPipelineCheckpointData lastSourceCheckpoint =
                    awaitCheckpoint(
                            jobClient,
                            sourceJobId,
                            REQUIRED_CHECKPOINTS_BEFORE_FAILURE,
                            "periodic checkpoints before the permanent failure");

            // The failure is armed only now, so it is guaranteed to happen after the checkpoint
            // that this test will later restore from.
            FailOnceSinkWriter.armAfter(WRITES_BEFORE_FAILURE);

            CompletableFuture<JobStatus> terminalStatus =
                    CompletableFuture.supplyAsync(sourceJob::waitForJobComplete);
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    terminalStatus.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "With job.retry.times=0 the armed sink failure must end the job as FAILED");

            // (1) The failed job's checkpoint data is still the recovery point.
            File checkpointDir = new File(CHECKPOINT_STORAGE_ROOT + sourceJobId);
            int retainedCheckpoints = awaitRetainedCheckpointCount(checkpointDir);
            Assertions.assertTrue(
                    retainedCheckpoints > 0,
                    "A permanently failed job must keep its completed checkpoints for recovery, "
                            + "but "
                            + checkpointDir
                            + " holds no checkpoint file");

            // (2) The failed job must not keep checkpointing. The retained-file names include the
            // checkpoint id and a timestamp, so an unchanged name set proves that no newer
            // checkpoint replaced a pruned one.
            Set<String> stableNames = awaitStableCheckpointFileNames(checkpointDir);
            Thread.sleep(1500L);
            Assertions.assertEquals(
                    stableNames,
                    checkpointFileNames(checkpointDir),
                    "A FAILED job must stop writing checkpoints, but "
                            + checkpointDir
                            + " still changed after the job reached its terminal state");

            // (3) A new job id can recover from the failed job's checkpoint, and it continues the
            // checkpoint id sequence instead of starting from scratch.
            JobConfig restoreConfig = new JobConfig();
            restoreConfig.setName("failed-job-checkpoint-restored");
            restoredJob =
                    engineClient
                            .restoreFromCheckpointExecutionContext(
                                    confPath,
                                    null,
                                    restoreConfig,
                                    seaTunnelConfig,
                                    sourceJobId,
                                    destinationJobId)
                            .execute();
            Assertions.assertEquals(
                    destinationJobId,
                    restoredJob.getJobId(),
                    "A checkpoint restore must use the requested destination job id");
            awaitJobStatus(restoredJob, JobStatus.RUNNING);

            JobPipelineCheckpointData firstRestoredCheckpoint =
                    awaitAnyCheckpoint(jobClient, destinationJobId, "restored job checkpoint");
            Assertions.assertEquals(
                    PIPELINE_ID,
                    firstRestoredCheckpoint.getPipelineId(),
                    "The restored fixture must keep its single pipeline");
            Assertions.assertTrue(
                    firstRestoredCheckpoint.getCheckpointId()
                            > lastSourceCheckpoint.getCheckpointId(),
                    "A checkpoint restore must seed the destination checkpoint sequence above the "
                            + "source's last completed checkpoint "
                            + lastSourceCheckpoint.getCheckpointId()
                            + ", but the destination's first observed checkpoint is "
                            + firstRestoredCheckpoint.getCheckpointId()
                            + " (a from-scratch restore would start near id 1)");

            // The restored job is a live, progressing job, not a rejected or parked one.
            int writesBeforeRestoreProgress = FailOnceSinkWriter.writeCount();
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            FailOnceSinkWriter.writeCount()
                                                    > writesBeforeRestoreProgress,
                                            "The restored job must keep consuming rows after the "
                                                    + "restore"));

            engineClient.cancelJob(destinationJobId);
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
        } finally {
            if (restoredJob != null) {
                try {
                    engineClient.cancelJob(restoredJob.getJobId());
                } catch (Throwable t) {
                    log.warn("Failed to cancel restored job {}", restoredJob.getJobId(), t);
                }
            }
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Failed to close the engine client", t);
                }
            }
            if (node != null) {
                node.shutdown();
            }
            if (sourceJobId > 0) {
                FileUtils.deleteFile(CHECKPOINT_STORAGE_ROOT + sourceJobId);
            }
            FileUtils.deleteFile(CHECKPOINT_STORAGE_ROOT + destinationJobId);
        }
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    /** Waits until the fixture pipeline has a checkpoint at or above {@code requiredId}. */
    private static JobPipelineCheckpointData awaitCheckpoint(
            JobClient jobClient, long jobId, long requiredId, String description) {
        AtomicReference<JobPipelineCheckpointData> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData newest = newestCheckpoint(jobClient, jobId);
                            Assertions.assertNotNull(
                                    newest,
                                    "No checkpoint for "
                                            + description
                                            + " of job "
                                            + jobId
                                            + " yet");
                            Assertions.assertTrue(
                                    newest.getCheckpointId() >= requiredId,
                                    "Waiting for checkpoint id >= "
                                            + requiredId
                                            + " for "
                                            + description
                                            + ", but the latest is "
                                            + newest.getCheckpointId());
                            latest.set(newest);
                        });
        return latest.get();
    }

    /** Waits until the job has at least one checkpoint and returns the earliest retained one. */
    private static JobPipelineCheckpointData awaitAnyCheckpoint(
            JobClient jobClient, long jobId, String description) {
        AtomicReference<JobPipelineCheckpointData> earliest = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> checkpoints =
                                    jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT);
                            Assertions.assertFalse(
                                    checkpoints.isEmpty(),
                                    "No checkpoint for " + description + " of job " + jobId);
                            earliest.set(
                                    checkpoints.stream()
                                            .filter(data -> data.getPipelineId() == PIPELINE_ID)
                                            .min(
                                                    Comparator.comparingLong(
                                                            JobPipelineCheckpointData
                                                                    ::getCheckpointId))
                                            .orElseThrow(
                                                    () ->
                                                            new AssertionError(
                                                                    "No checkpoint for pipeline "
                                                                            + PIPELINE_ID
                                                                            + " of job "
                                                                            + jobId
                                                                            + ": "
                                                                            + checkpoints)));
                        });
        return earliest.get();
    }

    private static JobPipelineCheckpointData newestCheckpoint(JobClient jobClient, long jobId) {
        return jobClient.getCheckpointData(jobId, RestoreMode.CHECKPOINT).stream()
                .filter(data -> data.getPipelineId() == PIPELINE_ID)
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    /**
     * Waits until the failed job's checkpoint directory contains at least one file and its file
     * names no longer change, then returns the retained count.
     */
    private static int awaitRetainedCheckpointCount(File checkpointDir) {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        int lastCount = checkpointFileNames(checkpointDir).size();
        long stableSince = System.currentTimeMillis();
        while (System.currentTimeMillis() - stableSince < 2500L) {
            Assertions.assertTrue(
                    System.currentTimeMillis() < deadline,
                    "The failed job's checkpoint directory "
                            + checkpointDir
                            + " never reached a stable state; it still gains or loses checkpoint "
                            + "files, which means the FAILED job is still checkpointing");
            sleepQuietly(200L);
            int currentCount = checkpointFileNames(checkpointDir).size();
            if (currentCount != lastCount) {
                lastCount = currentCount;
                stableSince = System.currentTimeMillis();
            }
        }
        return lastCount;
    }

    /** Returns the checkpoint file names once they have been stable for a short window. */
    private static Set<String> awaitStableCheckpointFileNames(File checkpointDir) {
        Set<String> last = checkpointFileNames(checkpointDir);
        long stableSince = System.currentTimeMillis();
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
        while (System.currentTimeMillis() - stableSince < 2500L) {
            Assertions.assertTrue(
                    System.currentTimeMillis() < deadline,
                    "The failed job's checkpoint files in "
                            + checkpointDir
                            + " never stopped changing");
            sleepQuietly(200L);
            Set<String> current = checkpointFileNames(checkpointDir);
            if (!current.equals(last)) {
                last = current;
                stableSince = System.currentTimeMillis();
            }
        }
        return last;
    }

    private static Set<String> checkpointFileNames(File checkpointDir) {
        File[] files = checkpointDir.listFiles((dir, name) -> name.endsWith(".ser"));
        if (files == null) {
            return java.util.Collections.emptySet();
        }
        return Arrays.stream(files).map(File::getName).collect(Collectors.toSet());
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for checkpoint files", e);
        }
    }
}
