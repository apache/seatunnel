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
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Guards that the per-pipeline checkpoint id sequence survives repeated savepoint/restore cycles
 * and that a job restored over and over again still commits every input record exactly once.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The checkpoint id is not stored in
 * the savepoint itself; it is served by a per-pipeline counter ({@code
 * StateStoreCheckpointIDCounter}, keyed by job id and pipeline id in the engine counter state
 * store). That counter is deliberately <i>removed</i> when a pipeline reaches a terminal state, and
 * the savepoint stop path force-finishes the pipeline ({@code SubPlan#forcePipelineFinish}), so
 * every stop-with-savepoint deletes the sequence. A restore must therefore re-seed the counter from
 * the restored checkpoint ({@code CheckpointManager} calls {@code setCount(restoredCheckpointId +
 * 1)}); if that re-seeding is skipped, or if the savepoint's own id is used instead of the next
 * one, the restored job starts again from id 1. Checkpoint data is addressed by job id and
 * checkpoint id, so a reused id overwrites the artifact of the previous cycle (a later restore then
 * reads the wrong or a partially overwritten state), and retention pruning can delete the wrong
 * generation. The failure only appears on the <i>second</i> or later restore cycle: a job that is
 * restored once still looks healthy, because the first restored id is the one seeded from the
 * savepoint.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT} runs exactly
 * one savepoint/restore cycle. {@code SavepointClusterRestartRestoreIT} also restores once, after a
 * cluster restart. {@code SavepointRestoreRetryIT} and the master-failover tests re-submit the same
 * restore but never take a second savepoint from the restored job and restore again. {@code
 * ParallelSubtaskSavepointRestoreIT} restores with more than one subtask but likewise stops after
 * one restore. None of them observes the checkpoint id of a savepoint taken <i>after</i> a restore,
 * so none of them can see the counter re-seed.
 *
 * <p><b>What this test proves.</b> A single-reader sequence job is stopped with a savepoint, then
 * restored and stopped with a savepoint again, then restored and stopped a third time, and finally
 * restored and drained to completion. The test requires the three savepoint ids to be strictly
 * increasing (the contract that the counter was re-seeded from the previous savepoint rather than
 * reset), requires each stop to leave the job in {@code SAVEPOINT_DONE} with a savepoint-type
 * checkpoint, and requires the restored job to keep making committed progress after every cycle.
 * The final exactly-once oracle over the whole {@code [0, 20000)} range proves the repeated
 * restores resumed from the committed offsets instead of replaying or skipping a range; a counter
 * reset that overwrites checkpoint artifacts surfaces here as duplicated or missing offsets.
 *
 * <p><b>Why every epoch is parked at a bounded offset.</b> The fixture reads a finite input and
 * emits every five milliseconds, so a delayed test thread or a delayed RPC would let a healthy job
 * read the rest of the input while the test still prepares the next savepoint request. A later
 * status or checkpoint-history assertion cannot tell that lost setup window apart from the engine
 * regression this test guards. The first {@code SAVEPOINT_CYCLES} epochs therefore run with the
 * fixture's pause gate closed at a bounded, non-terminal offset: the gate holds the reader at
 * {@code OFFSETS_PER_GATED_EPOCH} offsets per epoch, which makes the committed output of an epoch
 * exactly that parked prefix and proves the savepoint was taken in the middle of the input. The job
 * config is rewritten with the next epoch's pause point before every restore, and the epoch after
 * the last savepoint is submitted with the gate disabled so it drains the remaining range.
 *
 * <p><b>Why the id and progress oracles are anchored to the restored epoch.</b> Comparing only the
 * eventual savepoint id of two cycles would accept a counter that rewinds to {@code 1} and is then
 * caught up by periodic checkpoints before the next savepoint is requested, so every restored run
 * must instead expose its <i>first</i> checkpoint id: it has to be exactly the restored savepoint
 * id plus one, which is the value the engine seeds the counter with. The checkpoint history keeps
 * the first entry even when the test observes it late, so a delayed observer cannot hide a rewound
 * prefix. Similarly, the committed output is sampled <i>after</i> the stop-with-savepoint published
 * its savepoint and the old master was removed: the savepoint itself commits the buffered rows of
 * the previous run, so a sample taken before the stop would already be satisfied without the
 * restored run having committed anything.
 */
@Slf4j
public class RepeatedSavepointRestoreIT {

    private static final String CONF_FILE = "stream_checkpointable_sequence_repeated_restore.conf";

    /** Total number of offsets produced by the sequence fixture ({@code end_offset}). */
    private static final long TOTAL_OFFSETS = 20000L;

    /**
     * Offsets the fixture gate lets the single reader emit per gated epoch, and therefore the size
     * of the committed prefix an epoch has reached when its savepoint is requested. It has to be a
     * multiple of the template's {@code records_per_poll} so the reader parks exactly on the gate
     * instead of overshooting it by up to one poll, and it stays far below {@link #TOTAL_OFFSETS}
     * so every gated epoch is non-terminal by construction.
     */
    private static final long OFFSETS_PER_GATED_EPOCH = 1000L;

    /** How many savepoint/restore cycles the test drives before the final drain. */
    private static final int SAVEPOINT_CYCLES = 3;

    /**
     * Retention window pinned on the checkpoint monitor for this test, and the paging limit of the
     * per-epoch id oracle. The monitor keeps a bounded deque per pipeline (32 entries by default),
     * so the oracle can only treat the oldest retained entry as the first checkpoint of an epoch
     * while the deque has never evicted anything. The fixture emits {@link #TOTAL_OFFSETS} offsets
     * at a fixed pace of about 20 seconds against a 1 second checkpoint interval, so this window is
     * far larger than the number of checkpoints any epoch can produce; the oracle still fails
     * explicitly if the window is full instead of trusting that bound.
     */
    private static final int MONITOR_HISTORY_SIZE = 512;

    private static final int CHECKPOINT_HISTORY_LIMIT = MONITOR_HISTORY_SIZE;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long OFFSET_PROGRESS_TIMEOUT_SECONDS = 180L;
    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 120L;

    /**
     * Deadline for the blocking savepoint RPC. The call only returns after the master finished the
     * savepoint and the job reached its terminal state, so it has to exceed the 60 seconds
     * checkpoint timeout of the template, and it is still bounded so a stalled request fails the
     * test instead of hanging it past the surefire timeout.
     */
    private static final long SAVEPOINT_RPC_DEADLINE_SECONDS = 180L;

    /**
     * Deadline for the best-effort status read and cancellation of the cleanup path. Cleanup runs
     * in {@code finally}, so it must stay reachable (and bounded) even when the client connection
     * is already broken.
     */
    private static final long CLEANUP_RPC_DEADLINE_SECONDS = 60L;

    @Test
    public void testCheckpointIdsKeepIncreasingAcrossRepeatedSavepointRestores() throws Exception {
        String testCaseName = "testCheckpointIdsKeepIncreasingAcrossRepeatedSavepointRestores";
        String testClusterName = "RepeatedSavepointRestoreIT_" + System.currentTimeMillis();
        Path sinkDir =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "repeated-restore-" + System.currentTimeMillis());
        Path confFile =
                Paths.get("/tmp/test_conf", testCaseName + "-" + System.nanoTime() + ".conf");
        Files.createDirectories(sinkDir);
        Files.createDirectories(confFile.getParent());
        Set<Long> allOffsets = new HashSet<>();
        for (long offset = 0; offset < TOTAL_OFFSETS; offset++) {
            allOffsets.add(offset);
        }

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy jobProxy = null;
        try {
            Map<String, String> values = new HashMap<>();
            values.put("dynamic_sink_path", sinkDir.toString());
            writeTestConfig(values, confFile, OFFSETS_PER_GATED_EPOCH);

            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);
            // Read the per-pipeline checkpoint history from the master-side monitor instead of
            // through the client history operation: the operation resolves the checkpoint overview
            // state store from its own operation thread, which Hazelcast rejects. The history is
            // the passive observer that keeps the first checkpoint of every restored epoch, so
            // this returns the same data without depending on when the test polls it.
            CheckpointMonitorService checkpointMonitor =
                    seaTunnelServer(masterNode).getCheckpointMonitorService();

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            jobProxy =
                    engineClient
                            .createExecutionContext(
                                    confFile.toString(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = jobProxy.getJobId();
            awaitJobStatus(jobProxy, JobStatus.RUNNING);

            // Controlled partial-progress precondition. The fixture gate parks the single reader on
            // the first epoch's pause point, so the committed prefix of this epoch is fixed and the
            // savepoint below provably interrupts a half-read input. Nothing the test thread does
            // slowly can let the job read past the gate.
            awaitCommittedOffsets(sinkDir, parkedPrefix(1), "while the gate holds the first epoch");

            List<Long> savepointIds = new ArrayList<>();
            for (int cycle = 1; cycle <= SAVEPOINT_CYCLES; cycle++) {
                long parkedOffset = cycle * OFFSETS_PER_GATED_EPOCH;
                int committedBeforeStop = readCommittedOffsets(sinkDir).size();
                Assertions.assertEquals(
                        parkedOffset,
                        committedBeforeStop,
                        "Cycle "
                                + cycle
                                + " must stop the job while the fixture gate holds the single"
                                + " reader at offset "
                                + parkedOffset
                                + ", but "
                                + committedBeforeStop
                                + " offsets were already committed: "
                                + summarize(readCommittedOffsets(sinkDir)));
                JobPipelineCheckpointData savepoint =
                        stopWithSavepoint(jobClient, jobProxy, masterNode, jobId, cycle);
                Assertions.assertEquals(
                        CheckpointType.SAVEPOINT_TYPE,
                        savepoint.getCheckpointType(),
                        "The stop-with-savepoint of cycle "
                                + cycle
                                + " must publish a savepoint-type checkpoint, but published "
                                + savepoint.getCheckpointType());
                savepointIds.add(savepoint.getCheckpointId());
                // The parked reader has already committed its whole prefix and cannot emit anything
                // else, so the quiescent watermark read after the savepoint was published (the job
                // reached SAVEPOINT_DONE and its master was removed) must be the same prefix. A
                // larger value would mean the job kept reading through the setup window, which is
                // exactly what the gate is meant to prevent.
                int committedAfterStop = readCommittedOffsets(sinkDir).size();
                Assertions.assertEquals(
                        committedBeforeStop,
                        committedAfterStop,
                        "The committed output of cycle "
                                + cycle
                                + " moved from "
                                + committedBeforeStop
                                + " to "
                                + committedAfterStop
                                + " rows while the savepoint was published, but the fixture gate"
                                + " holds the reader at offset "
                                + parkedOffset
                                + "; the job read past the gate instead of being interrupted at a"
                                + " bounded, non-terminal offset");
                log.warn(
                        "Cycle {} of job {} stopped at savepoint {}: {} committed offsets before"
                                + " the stop, {} quiescent offsets after it was published",
                        cycle,
                        jobId,
                        savepoint.getCheckpointId(),
                        committedBeforeStop,
                        committedAfterStop);

                if (cycle > 1) {
                    long previousSavepointId = savepointIds.get(cycle - 2);
                    Assertions.assertTrue(
                            savepoint.getCheckpointId() > previousSavepointId,
                            "Savepoint "
                                    + cycle
                                    + " of job "
                                    + jobId
                                    + " must get a checkpoint id greater than the savepoint it"
                                    + " was restored from ("
                                    + previousSavepointId
                                    + "), but got "
                                    + savepoint.getCheckpointId()
                                    + "; the checkpoint id counter was not re-seeded from the"
                                    + " restored state, so the new savepoint reused an existing"
                                    + " checkpoint id and overwrote its artifact");
                }

                // Bring the job back for the next cycle (and for the final drain). The restore
                // always resumes from the latest savepoint of this job, so cycle N+1 must start
                // beyond the offsets committed in cycle N. The config is rewritten with the next
                // epoch's pause point (or with the gate disabled for the drain) before the restore,
                // so the restored run advances to a bounded, non-terminal offset and parks there
                // instead of racing the next savepoint request over the rest of the input.
                long nextPauseOffset =
                        cycle < SAVEPOINT_CYCLES ? parkedOffset + OFFSETS_PER_GATED_EPOCH : -1L;
                writeTestConfig(values, confFile, nextPauseOffset);
                long restoreRequestedAt = System.currentTimeMillis();
                jobProxy =
                        engineClient
                                .restoreExecutionContext(
                                        confFile.toString(),
                                        jobConfig,
                                        getSeaTunnelConfig(testClusterName),
                                        jobId)
                                .execute();
                Assertions.assertEquals(
                        jobId, jobProxy.getJobId(), "A savepoint restore must keep the job id");
                awaitJobStatus(jobProxy, JobStatus.RUNNING);

                assertFirstCheckpointOfRestoredRun(
                        checkpointMonitor,
                        jobId,
                        savepoint.getCheckpointId(),
                        restoreRequestedAt,
                        cycle);

                if (cycle < SAVEPOINT_CYCLES) {
                    // The restored run must keep making committed progress, and the gate bounds how
                    // far it gets: exactly the next parked prefix, never the rest of the input.
                    awaitCommittedOffsets(
                            sinkDir,
                            parkedPrefix(cycle + 1),
                            "while the gate holds the restored run of cycle " + cycle);
                }
            }

            Assertions.assertEquals(
                    SAVEPOINT_CYCLES, savepointIds.size(), "Expected one savepoint id per cycle");
            for (int index = 1; index < savepointIds.size(); index++) {
                Assertions.assertTrue(
                        savepointIds.get(index) > savepointIds.get(index - 1),
                        "Savepoint ids must increase across restore cycles, but the sequence was "
                                + savepointIds);
            }

            // Final drain: the last restore must consume the remainder of the finite input and
            // finish the job, while the committed offsets stay exactly [0, TOTAL_OFFSETS).
            awaitCommittedOffsets(sinkDir, allOffsets, "before the last restored job finishes");
            awaitJobStatus(jobProxy, JobStatus.FINISHED);
            assertCommittedOffsets(
                    readCommittedOffsets(sinkDir),
                    allOffsets,
                    "after the last restored job reached FINISHED");
        } finally {
            if (jobProxy != null) {
                cancelQuietly(jobProxy);
            }
            // Each teardown step is independent: one failing close must not leave the live member
            // or the fixture files behind.
            closeClientQuietly(engineClient);
            shutdownNodeQuietly(workerNode);
            shutdownNodeQuietly(masterNode);
            deleteQuietly(confFile);
            deleteQuietly(sinkDir);
        }
    }

    /**
     * Requests a stop-with-savepoint, waits for the job to reach {@code SAVEPOINT_DONE}, waits for
     * the savepoint data to be published and for the job master to be cleaned up (otherwise the
     * next restore could race the terminating master), and returns the published savepoint.
     *
     * <p>The savepoint RPC joins a Hazelcast future without a timeout, so it runs under a
     * test-owned deadline: a stalled request fails this call instead of leaving the test stuck
     * inside it, and the {@code finally} cleanup of the test is still reached.
     */
    private static JobPipelineCheckpointData stopWithSavepoint(
            JobClient jobClient,
            ClientJobProxy jobProxy,
            HazelcastInstanceImpl masterNode,
            long jobId,
            int cycle)
            throws Exception {
        callWithDeadline(
                "the stop-with-savepoint request of cycle " + cycle + " for job " + jobId,
                SAVEPOINT_RPC_DEADLINE_SECONDS,
                () -> {
                    jobClient.savePointJob(jobId);
                    return null;
                });
        awaitJobStatus(jobProxy, JobStatus.SAVEPOINT_DONE);
        JobPipelineCheckpointData savepoint = awaitLatestSavepoint(jobClient, jobId);
        Assertions.assertFalse(
                savepoint.getCheckpointId() <= 0,
                "Cycle "
                        + cycle
                        + " published an invalid savepoint id "
                        + savepoint.getCheckpointId());
        awaitJobMasterRemoved(masterNode, jobId);
        return savepoint;
    }

    /**
     * Asserts that the first checkpoint produced by the run restored from {@code
     * restoredSavepointId} has the id the engine seeds the per-pipeline counter with, namely the
     * restored savepoint id plus one.
     *
     * <p>The checkpoint history is the passive observer. Its retention window is pinned to {@link
     * #MONITOR_HISTORY_SIZE} for this test, and the oracle fails when that window is full, so the
     * oldest retained entry is provably the first checkpoint of the restored epoch rather than a
     * later one left behind by eviction. Entries are attributed to the restored epoch by their
     * trigger timestamp, which is recorded by the master that is running the restored job, so an id
     * that a previous epoch already used cannot satisfy the assertion.
     */
    private static void assertFirstCheckpointOfRestoredRun(
            CheckpointMonitorService checkpointMonitor,
            long jobId,
            long restoredSavepointId,
            long restoreRequestedAt,
            int cycle) {
        Awaitility.await()
                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<CheckpointHistoryEntry> retainedHistory =
                                    checkpointMonitor.getHistory(
                                            jobId, null, CHECKPOINT_HISTORY_LIMIT, null);
                            // A full window means the oldest entries may already have been evicted,
                            // so the minimum id below would no longer be the first checkpoint of
                            // the restored epoch. Fail with the cause instead of passing on a
                            // rewound prefix that happens to start above the seeded id.
                            Assertions.assertTrue(
                                    retainedHistory.size() < MONITOR_HISTORY_SIZE,
                                    "The checkpoint-monitor window retained "
                                            + retainedHistory.size()
                                            + " entries, which fills the pinned capacity of "
                                            + MONITOR_HISTORY_SIZE
                                            + "; the first checkpoint of the epoch restored in"
                                            + " cycle "
                                            + cycle
                                            + " may have been evicted, so the seeded-id oracle"
                                            + " cannot be trusted");
                            List<CheckpointHistoryEntry> epochHistory =
                                    retainedHistory.stream()
                                            .filter(
                                                    entry ->
                                                            entry.getCheckpointInfo()
                                                                            .getTriggerTimestamp()
                                                                    >= restoreRequestedAt)
                                            .collect(Collectors.toList());
                            Assertions.assertFalse(
                                    epochHistory.isEmpty(),
                                    "The run restored in cycle "
                                            + cycle
                                            + " from savepoint "
                                            + restoredSavepointId
                                            + " has not produced a checkpoint yet, so its"
                                            + " re-seeded checkpoint id cannot be observed");
                            long firstCheckpointId =
                                    epochHistory.stream()
                                            .mapToLong(
                                                    entry ->
                                                            entry.getCheckpointInfo()
                                                                    .getCheckpointId())
                                            .min()
                                            .getAsLong();
                            Assertions.assertEquals(
                                    restoredSavepointId + 1,
                                    firstCheckpointId,
                                    "The first checkpoint of the run restored in cycle "
                                            + cycle
                                            + " from savepoint "
                                            + restoredSavepointId
                                            + " must get the seeded id "
                                            + (restoredSavepointId + 1)
                                            + ", but got "
                                            + firstCheckpointId
                                            + "; the checkpoint id counter was not re-seeded from"
                                            + " the restored state, so a reused id can overwrite an"
                                            + " existing checkpoint artifact");
                        });
    }

    /**
     * Best-effort cancellation of the job left behind by the test.
     *
     * <p>Both the status read and the cancel call are blocking client RPCs, and this method runs in
     * {@code finally}: without a deadline a stalled request would keep the cleanup (client close,
     * node shutdown) unreachable. The deadline turns that into a bounded wait that is logged, so
     * cleanup always proceeds and never masks the assertion that failed the test.
     */
    private static void cancelQuietly(ClientJobProxy proxy) {
        try {
            JobStatus status =
                    callWithDeadline(
                            "the status read of job " + proxy.getJobId(),
                            CLEANUP_RPC_DEADLINE_SECONDS,
                            proxy::getJobStatus);
            if (!status.isEndState()) {
                callWithDeadline(
                        "the cancellation of job " + proxy.getJobId(),
                        CLEANUP_RPC_DEADLINE_SECONDS,
                        () -> {
                            proxy.cancelJob();
                            return null;
                        });
            }
        } catch (Exception e) {
            log.warn("Failed to cancel job {}: {}", proxy.getJobId(), e.getMessage());
        }
    }

    /**
     * Runs a blocking client RPC on a daemon thread and gives up on it after {@code
     * deadlineSeconds}.
     *
     * <p>The engine client's savepoint and cancel operations join a Hazelcast future without a
     * timeout, so a stalled RPC would block the calling test thread indefinitely. The test-owned
     * deadline keeps the call bounded: the caller fails with the description of the RPC that
     * stalled, and the daemon thread is abandoned instead of holding the JVM or the cleanup path.
     */
    private static <T> T callWithDeadline(
            String description, long deadlineSeconds, Callable<T> call) throws Exception {
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "repeated-restore-rpc");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<T> future = executor.submit(call);
            try {
                return future.get(deadlineSeconds, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                future.cancel(true);
                throw new IllegalStateException(
                        "Gave up on "
                                + description
                                + " after "
                                + deadlineSeconds
                                + " seconds; the client RPC did not return",
                        e);
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Error) {
                    throw (Error) cause;
                }
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                }
                throw e;
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Writes the job config with the fixture gate closed at {@code pauseOffsetsPerSplit} offsets of
     * the single split, so the reader of that epoch parks at a bounded, non-terminal offset. A
     * negative value leaves the gate open, which is what the epoch that drains the remaining input
     * is submitted with.
     */
    private static void writeTestConfig(
            Map<String, String> values, Path confFile, long pauseOffsetsPerSplit)
            throws IOException {
        values.put("pause_after_offsets_per_split", Long.toString(pauseOffsetsPerSplit));
        TestUtils.createTestConfigFileFromTemplate(CONF_FILE, values, confFile.toString());
    }

    /**
     * Offsets the sink holds once the fixture gate has parked the reader of the given one-based
     * epoch: exactly the prefix {@code [0, epoch * OFFSETS_PER_GATED_EPOCH)}. The gate prevents the
     * reader from emitting anything past that offset, so the committed output of a parked epoch is
     * an exact set and not a lower bound that a fast job could overtake.
     */
    private static Set<Long> parkedPrefix(int epoch) {
        long parked = epoch * OFFSETS_PER_GATED_EPOCH;
        Set<Long> expected = new HashSet<>();
        for (long offset = 0; offset < parked; offset++) {
            expected.add(offset);
        }
        return expected;
    }

    private static void awaitCommittedOffsets(Path sinkDir, Set<Long> expected, String phase) {
        Awaitility.await()
                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertCommittedOffsets(
                                        readCommittedOffsets(sinkDir), expected, phase));
    }

    /**
     * Complete exactly-once oracle for one snapshot of the sink output: the committed lines must be
     * exactly {@code expected}, with no duplicate and no gap.
     */
    private static void assertCommittedOffsets(
            List<Long> committed, Set<Long> expected, String phase) {
        Set<Long> distinct = new HashSet<>(committed);
        Assertions.assertEquals(
                expected.size(),
                committed.size(),
                "The sink must hold exactly "
                        + expected.size()
                        + " committed offsets "
                        + phase
                        + ", but it committed "
                        + committed.size()
                        + " lines: "
                        + summarize(committed));
        Assertions.assertEquals(
                committed.size(),
                distinct.size(),
                "The repeated restores committed offsets more than once "
                        + phase
                        + ", so a restore replayed a range that was already committed: "
                        + duplicates(committed));
        Set<Long> missing = new HashSet<>(expected);
        missing.removeAll(distinct);
        Set<Long> unexpected = new HashSet<>(distinct);
        unexpected.removeAll(expected);
        Assertions.assertTrue(
                missing.isEmpty() && unexpected.isEmpty(),
                "The committed offsets "
                        + phase
                        + " are not the expected set: missing "
                        + summarize(missing)
                        + ", unexpected "
                        + summarize(unexpected));
    }

    private static List<Long> duplicates(List<Long> offsets) {
        return offsets.stream()
                .collect(Collectors.groupingBy(offset -> offset, Collectors.counting()))
                .entrySet()
                .stream()
                .filter(entry -> entry.getValue() > 1)
                .map(Map.Entry::getKey)
                .sorted()
                .collect(Collectors.toList());
    }

    private static String summarize(Iterable<Long> offsets) {
        List<Long> sorted = new ArrayList<>();
        offsets.forEach(sorted::add);
        if (sorted.isEmpty()) {
            return "no offsets";
        }
        Collections.sort(sorted);
        return "min="
                + sorted.get(0)
                + ", max="
                + sorted.get(sorted.size() - 1)
                + ", count="
                + sorted.size();
    }

    /**
     * Reads the offsets committed by the local file sink. The file sink stages every transaction
     * under its {@code tmp_path} and only moves a transaction into {@code path} when the checkpoint
     * completes, so this directory holds exactly the committed rows and never a partially written
     * transaction.
     */
    private static List<Long> readCommittedOffsets(Path sinkDir) {
        if (!Files.exists(sinkDir)) {
            return Collections.emptyList();
        }
        List<Long> offsets = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(sinkDir)) {
            List<Path> files = paths.filter(Files::isRegularFile).collect(Collectors.toList());
            for (Path file : files) {
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        offsets.add(Long.parseLong(trimmed));
                    }
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed to read the sink output under " + sinkDir, e);
        }
        return offsets;
    }

    /** Closes the client without letting a failure skip the member shutdown. */
    private static void closeClientQuietly(SeaTunnelClient client) {
        if (client == null) {
            return;
        }
        try {
            client.close();
        } catch (Throwable closeFailure) {
            log.warn("Could not close the engine client during teardown", closeFailure);
        }
    }

    /** Shuts a member down independently of every other teardown step. */
    private static void shutdownNodeQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            node.shutdown();
        } catch (Throwable shutdownFailure) {
            log.warn("Could not shut down a cluster member during teardown", shutdownFailure);
        }
    }

    private static void deleteQuietly(Path path) {
        if (path == null || !Files.exists(path)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(path)) {
            paths.sorted(Collections.reverseOrder())
                    .forEach(
                            current -> {
                                try {
                                    Files.deleteIfExists(current);
                                } catch (IOException e) {
                                    log.warn("Failed to delete {}: {}", current, e.getMessage());
                                }
                            });
        } catch (IOException e) {
            log.warn("Failed to clean up {}: {}", path, e.getMessage());
        }
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobProxy.getJobStatus(),
                                        "Waiting for job status " + expected));
    }

    private static JobPipelineCheckpointData awaitLatestSavepoint(JobClient jobClient, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        jobClient
                                                .getCheckpointData(jobId, RestoreMode.SAVEPOINT)
                                                .isEmpty(),
                                        "No savepoint data was published for job " + jobId));
        return jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT).stream()
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "No savepoint data was published for job " + jobId));
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(masterNode, jobId),
                                        "The stopped job's master must be cleaned up before the"
                                                + " next restore is submitted"));
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expected) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, node.getCluster().getMembers().size()));
    }

    private static void awaitWorkersRegistered(
            HazelcastInstanceImpl masterNode, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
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
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for every worker to register its slots");
                        });
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Pin the checkpoint-monitor retention window so the per-epoch id oracle can observe the
        // first checkpoint of a restored run without depending on the default 32-entry deque.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .setMonitorHistorySize(MONITOR_HISTORY_SIZE);
        return seaTunnelConfig;
    }
}
