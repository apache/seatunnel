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
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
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
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Guards that a savepoint taken by a four-subtask pipeline can be restored by the same job rescaled
 * to two subtasks, with every saved per-subtask source state reassigned exactly once.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A savepoint is indexed by the
 * parallelism that produced it: {@code CheckpointCoordinator#restoreTaskState(TaskLocation)} walks
 * the {@code (ActionStateKey, index)} tuples of the restored plan and collects the saved states
 * {@code index, index + currentParallelism, ...} for the subtask that now owns {@code index}. That
 * stride is the whole reason a parallelism change is accepted at all: with a stride of one (the
 * pre-#12195 degeneration of the step to the per-subtask task vertex id) two restored subtasks
 * receive the same saved state and replay the same split, while any other wrong stride silently
 * loses the splits of the readers that no longer exist. The stride is invisible in every
 * same-parallelism restore test, and a regression in it is silent: the job starts, reports RUNNING
 * and keeps checkpointing while the sink either double-writes a split that two subtasks both
 * received or never sees the splits of the readers that no longer exist. Both failures only show up
 * as an offset sequence that is not exactly {@code [0, total)}.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code ParallelSubtaskSavepointRestoreIT}
 * restores the two-parallelism savepoint into a pipeline that is still two-parallel; {@code
 * SavepointRestoreIT}, {@code CheckpointRestoreWithStopIT} and {@code
 * SavepointClusterRestartRestoreIT} all use {@code parallelism = 1}. {@code
 * CheckpointCoordinatorTest#testRestoreTaskStateDeliversEveryCheckpointedSubtaskStateExactlyOnce}
 * checks the remap itself, but it fabricates an already-built plan and already-serialized subtask
 * states and never runs a job, so it cannot catch a broken plan generated at the new parallelism, a
 * coordinator state that is not restored, or a sink that cannot commit the merged writer state. No
 * test changes the parallelism between the savepoint and the restore.
 *
 * <p><b>What this test proves.</b> The fixture starts four readers, hands each exactly one split of
 * the {@code [0, 4000)} range and parks every reader at a deterministic offset of its own split, so
 * the savepoint is taken on a controlled prefix instead of racing the readers to the end. After the
 * savepoint the test asserts the savepoint really carries four distinct source-subtask states, then
 * submits the same job with {@code parallelism = 2} while the gate is still closed, observes the
 * rescaled checkpoint, and only then releases the gate. The restored pipeline must reassign the
 * four saved states to the two new subtasks with stride two, so the union of the offsets committed
 * before and after the restore is exactly {@code [0, 4000)} with no duplicate and no gap, both
 * while the restored job drains and again on the terminal snapshot after it reached {@code
 * FINISHED}. A leaked or duplicated state shows up as an extra or missing committed offset instead
 * of a job that merely looks healthy.
 */
@Slf4j
public class RescaledParallelismSavepointRestoreIT {

    private static final String TEMPLATE_CONF =
            "rescaled-savepoint/stream_checkpointable_sequence_rescaled_restore_template.conf";

    /** Total number of offsets produced by the sequence fixture ({@code end_offset}). */
    private static final long TOTAL_OFFSETS = 4000L;

    /** Number of splits the fixture enumerates, one per reader of the source run. */
    private static final int SPLIT_NUM = 4;

    /** Offsets produced by each split; the fixture splits the range in four equal parts. */
    private static final long OFFSETS_PER_SPLIT = TOTAL_OFFSETS / SPLIT_NUM;

    /**
     * Offsets every reader emits before the fixture gate parks it. The value matches {@code
     * pause_after_offsets_per_split} in the template, so the committed snapshot taken at the
     * savepoint is a deterministic prefix of every split instead of a wall-clock guess.
     */
    private static final long PAUSE_OFFSETS_PER_SPLIT = 400L;

    /** Parallelism of the source run, matching the four splits one-per-reader fixture. */
    private static final int SOURCE_PARALLELISM = 4;

    /** Parallelism of the restore run, so every restored subtask merges two saved states. */
    private static final int RESTORED_PARALLELISM = 2;

    /** Name fragment of the source action whose per-subtask state the savepoint must contain. */
    private static final String SOURCE_ACTION_NAME_FRAGMENT = "CheckpointableSequenceSource";

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long OFFSET_PROGRESS_TIMEOUT_SECONDS = 180L;
    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 120L;
    private static final long CANCEL_TIMEOUT_SECONDS = 120L;
    private static final long SAVEPOINT_TIMEOUT_SECONDS = 120L;

    @Test
    public void testSavepointRestoreAcrossParallelismChange() throws Exception {
        String testCaseName = "testSavepointRestoreAcrossParallelismChange";
        String testClusterName =
                "RescaledParallelismSavepointRestoreIT_" + System.currentTimeMillis();
        Path sinkDir =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "rescaled-savepoint-" + System.currentTimeMillis());
        Path gateDir =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "rescaled-savepoint-gate-" + System.currentTimeMillis());
        Path resumeFile = gateDir.resolve("resume");
        Path sourceConfFile =
                Paths.get(
                        "/tmp/test_conf", testCaseName + "-source-" + System.nanoTime() + ".conf");
        Path restoreConfFile =
                Paths.get(
                        "/tmp/test_conf", testCaseName + "-restore-" + System.nanoTime() + ".conf");
        Set<Long> parkedOffsets = expectedOffsets(PAUSE_OFFSETS_PER_SPLIT);
        Set<Long> allOffsets = expectedOffsets(OFFSETS_PER_SPLIT);
        Files.createDirectories(sinkDir);
        Files.createDirectories(gateDir);
        Files.createDirectories(sourceConfFile.getParent());

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy sourceProxy = null;
        ClientJobProxy restoredProxy = null;
        try {
            renderConf(sourceConfFile, sinkDir, resumeFile, SOURCE_PARALLELISM);
            renderConf(restoreConfFile, sinkDir, resumeFile, RESTORED_PARALLELISM);
            Assertions.assertFalse(
                    Files.exists(resumeFile),
                    "The fixture gate must be closed before the savepoint, but "
                            + resumeFile
                            + " already exists");

            masterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            sourceProxy =
                    engineClient
                            .createExecutionContext(
                                    sourceConfFile.toString(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = sourceProxy.getJobId();
            awaitJobStatus(sourceProxy, JobStatus.RUNNING);

            // Controlled partial-progress precondition. Every reader parks after
            // PAUSE_OFFSETS_PER_SPLIT offsets of its own split and cannot advance until the resume
            // file exists, so this observation is not a race against the remaining emission
            // window: the committed snapshot stays exactly this prefix until the gate is released.
            awaitCommittedOffsets(sinkDir, parkedOffsets, "while the four readers are parked");

            savePointJobWithDeadline(jobClient, jobId);
            awaitJobStatus(sourceProxy, JobStatus.SAVEPOINT_DONE);
            JobPipelineCheckpointData savepoint = awaitLatestSavepoint(jobClient, jobId);
            assertSourceSubtaskStates(
                    savepoint,
                    SOURCE_PARALLELISM,
                    "the savepoint must hold one source state per subtask of the source run");
            awaitJobMasterRemoved(masterNode, jobId);

            List<Long> committedBeforeRestore = readCommittedOffsets(sinkDir);
            Assertions.assertTrue(
                    committedBeforeRestore.size() < TOTAL_OFFSETS,
                    "The savepoint must interrupt the job before it drains the whole input, but the"
                            + " sink already committed "
                            + committedBeforeRestore.size()
                            + " of "
                            + TOTAL_OFFSETS
                            + " offsets");
            assertCommittedOffsets(
                    committedBeforeRestore, parkedOffsets, "before the parallelism change");

            // The gate deliberately stays closed while the restored job is submitted: every
            // restored reader resumes exactly at the pause boundary, so it parks immediately
            // instead of draining its split. That keeps the two-reader checkpoint observable
            // instead of racing a job that can finish, or replace its latest checkpoint with one
            // carrying exhausted reader state, before the observer sees it. Releasing the gate is
            // what lets the restored pipeline run to FINISHED, and it cannot change the committed
            // snapshot asserted above because the source job is already gone.
            restoredProxy =
                    engineClient
                            .restoreExecutionContext(
                                    restoreConfFile.toString(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName),
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId, restoredProxy.getJobId(), "A savepoint restore must keep the job id");
            awaitJobStatus(restoredProxy, JobStatus.RUNNING);

            // The restored pipeline runs at the new parallelism: its first completed checkpoint
            // must carry exactly two source-subtask states, each of them non-empty. Together with
            // the four states asserted on the savepoint this is the stride-two reassignment made
            // observable on the operator-facing checkpoint data, and the closed gate holds the
            // pipeline at that boundary until the check has been made.
            awaitCheckpointAtRestoredParallelism(jobClient, jobId, savepoint.getCheckpointId());

            // Only now does the restored pipeline get to drain the rest of its splits.
            Files.write(resumeFile, "resume".getBytes(StandardCharsets.UTF_8));

            // Exactly-once across the rescale: every offset in [0, TOTAL_OFFSETS) must be
            // committed exactly once. Dropping one of the four saved states loses that split's
            // tail, duplicating one makes the restored reader replay an already committed range.
            awaitCommittedOffsets(sinkDir, allOffsets, "before the restored job reaches FINISHED");

            // The fixture splits cover the whole configured range, so once the restored job has
            // drained them its unbounded source reports no more elements and the job must end
            // FINISHED. Requiring that terminal state also proves the restored job was fully
            // operational at the new parallelism instead of leaving a reader parked forever.
            awaitJobStatus(restoredProxy, JobStatus.FINISHED);

            // The restored job can still commit replayed rows in a checkpoint that follows the
            // moment the polling above saw the complete range, so the complete exactly-once oracle
            // is asserted again on the terminal snapshot, this time without any retry.
            assertCommittedOffsets(
                    readCommittedOffsets(sinkDir),
                    allOffsets,
                    "after the restored job reached FINISHED");
        } finally {
            // Every started job, member and fixture path gets its own cleanup attempt: one stalled
            // or failing step must not skip the rest.
            cancelQuietly(restoredProxy);
            cancelQuietly(sourceProxy);
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Engine client did not close cleanly", t);
                }
            }
            shutdownQuietly(workerNode);
            shutdownQuietly(masterNode);
            deleteQuietly(sourceConfFile);
            deleteQuietly(restoreConfFile);
            deleteQuietly(sinkDir);
            deleteQuietly(gateDir);
        }
    }

    private static void renderConf(Path confFile, Path sinkDir, Path resumeFile, int parallelism)
            throws IOException {
        Map<String, String> values = new HashMap<>();
        values.put("parallelism", String.valueOf(parallelism));
        values.put("dynamic_sink_path", sinkDir.toString());
        values.put("resume_file", resumeFile.toString());
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());
    }

    /**
     * Takes a savepoint with a fixture-owned deadline. {@link JobClient#savePointJob(long)} joins
     * the master RPC, so a stalled reply would otherwise hold the test before the bounded status
     * and savepoint waits even start.
     */
    private static void savePointJobWithDeadline(JobClient jobClient, long jobId) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> savepoint = executor.submit(() -> jobClient.savePointJob(jobId));
            savepoint.get(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Cancels a job whose status is still readable, with every RPC bounded by the same deadline. A
     * cleanup path must never outlive the test or skip the remaining members because one reply
     * hangs.
     */
    private static void cancelQuietly(ClientJobProxy proxy) {
        if (proxy == null) {
            return;
        }
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> cleanup =
                    executor.submit(
                            () -> {
                                try {
                                    if (proxy.getJobStatus().isEndState()) {
                                        return;
                                    }
                                } catch (RuntimeException e) {
                                    log.warn(
                                            "Job status is not readable during cleanup: {}",
                                            e.getMessage());
                                }
                                proxy.cancelJob();
                            });
            cleanup.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception e) {
            log.warn("Failed to cancel job {}: {}", proxy.getJobId(), e.getMessage());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Builds the offsets the sink must hold, given how many offsets each of the four splits
     * processed. Every split starts at a multiple of {@link #OFFSETS_PER_SPLIT}, so the expected
     * output of a paused run is a prefix of every split rather than an arbitrary subset.
     */
    private static Set<Long> expectedOffsets(long offsetsPerSplit) {
        Set<Long> expected = new HashSet<>();
        for (long splitStart = 0; splitStart < TOTAL_OFFSETS; splitStart += OFFSETS_PER_SPLIT) {
            for (long offset = 0; offset < Math.min(offsetsPerSplit, OFFSETS_PER_SPLIT); offset++) {
                expected.add(splitStart + offset);
            }
        }
        return expected;
    }

    /**
     * Waits until the sink holds exactly {@code expected} committed offsets.
     *
     * <p>Only the sink and the checkpoint coordinator are timed here: when the fixture gate is
     * closed the expected snapshot is already reached and stays stable, so a timeout means the
     * precondition could not be established (missing commits, replayed rows), never that the test
     * was too slow to interrupt a still running job.
     */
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
     *
     * <p>It is shared by the deterministic partial snapshot taken while the readers are parked, the
     * snapshot taken before the restore, and the terminal snapshot taken after the restored job
     * reached {@code FINISHED}, so a late replay in the final checkpoints cannot escape it.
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
                "The restored job committed offsets more than once "
                        + phase
                        + ", so two subtasks restored the same saved state: "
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

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            if (node.getLifecycleService().isRunning()) {
                node.shutdown();
            }
        } catch (Throwable t) {
            log.warn("Member did not shut down cleanly", t);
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
                                        "No savepoint data was stored for job " + jobId));
        return jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT).stream()
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElseThrow(
                        () -> new AssertionError("No savepoint data was stored for job " + jobId));
    }

    /**
     * Waits for the first completed checkpoint of the restored run and asserts that its source
     * action now has exactly {@link #RESTORED_PARALLELISM} subtask states.
     *
     * <p>The savepoint still carries the four states of the source run, so the checkpoint id is
     * used as the lower bound: only a checkpoint newer than the savepoint can prove that the
     * restored, rescaled plan really ran and checkpointed itself.
     */
    private static void awaitCheckpointAtRestoredParallelism(
            JobClient jobClient, long jobId, long savepointCheckpointId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<JobPipelineCheckpointData> latest =
                                    jobClient.getCheckpointData(jobId, RestoreMode.NONE);
                            Assertions.assertFalse(
                                    latest.isEmpty(),
                                    "The restored job must store a checkpoint after the restore");
                            JobPipelineCheckpointData checkpoint = latest.get(0);
                            Assertions.assertTrue(
                                    checkpoint.getCheckpointId() > savepointCheckpointId,
                                    "Waiting for a checkpoint newer than savepoint "
                                            + savepointCheckpointId
                                            + ", got "
                                            + checkpoint.getCheckpointId());
                            assertSourceSubtaskStates(
                                    checkpoint,
                                    RESTORED_PARALLELISM,
                                    "the restored checkpoint must be produced by the rescaled"
                                            + " pipeline");
                        });
    }

    /**
     * Asserts that one saved checkpoint holds one distinct, non-empty source-reader state for every
     * expected subtask index.
     *
     * <p>On the savepoint this proves that the fixture really handed one split to each of the four
     * readers, so the restore has four distinct states to reassign. On the restored checkpoint it
     * proves that the rescaled plan checkpointed itself with two subtasks, each of which merged two
     * of those states.
     */
    private static void assertSourceSubtaskStates(
            JobPipelineCheckpointData checkpoint, int expectedSubtasks, String description) {
        Map<String, JobPipelineCheckpointData.ActionState> taskStates = checkpoint.getTaskStates();
        Assertions.assertNotNull(
                taskStates,
                "Checkpoint "
                        + checkpoint.getCheckpointId()
                        + " must carry the per-action task states, but "
                        + description);
        List<JobPipelineCheckpointData.ActionSubtaskState> sourceStates = new ArrayList<>();
        for (Map.Entry<String, JobPipelineCheckpointData.ActionState> entry :
                taskStates.entrySet()) {
            if (!entry.getKey().contains(SOURCE_ACTION_NAME_FRAGMENT)) {
                continue;
            }
            for (JobPipelineCheckpointData.ActionSubtaskState subtaskState :
                    entry.getValue().getSubtaskState()) {
                if (subtaskState != null) {
                    sourceStates.add(subtaskState);
                }
            }
        }
        Assertions.assertEquals(
                expectedSubtasks,
                sourceStates.size(),
                "Checkpoint "
                        + checkpoint.getCheckpointId()
                        + " must hold one "
                        + SOURCE_ACTION_NAME_FRAGMENT
                        + " state per subtask, got "
                        + sourceStates.size()
                        + " of "
                        + expectedSubtasks
                        + " because "
                        + description
                        + "; action states: "
                        + taskStates.keySet());
        Set<Integer> savedIndexes =
                sourceStates.stream()
                        .map(JobPipelineCheckpointData.ActionSubtaskState::getIndex)
                        .collect(Collectors.toCollection(TreeSet::new));
        Set<Integer> expectedIndexes = new HashSet<>();
        for (int index = 0; index < expectedSubtasks; index++) {
            expectedIndexes.add(index);
        }
        Assertions.assertEquals(
                expectedIndexes,
                savedIndexes,
                "Every source subtask must save a state with its own index because "
                        + description
                        + ", saved subtask indexes: "
                        + savedIndexes);
        for (JobPipelineCheckpointData.ActionSubtaskState sourceState : sourceStates) {
            Assertions.assertNotNull(
                    sourceState.getState(),
                    "Source subtask " + sourceState.getIndex() + " saved no state at all");
            Assertions.assertFalse(
                    sourceState.getState().isEmpty(),
                    "Source subtask " + sourceState.getIndex() + " saved an empty state list");
            Assertions.assertTrue(
                    sourceState.getState().stream()
                            .allMatch(state -> state != null && state.length > 0),
                    "Source subtask "
                            + sourceState.getIndex()
                            + " saved an empty serialized reader state");
        }
        Set<String> fingerprints =
                sourceStates.stream()
                        .map(RescaledParallelismSavepointRestoreIT::fingerprint)
                        .collect(Collectors.toSet());
        Assertions.assertEquals(
                sourceStates.size(),
                fingerprints.size(),
                "Every subtask must checkpoint its own split state because "
                        + description
                        + ", but the serialized states are not distinct: "
                        + fingerprints);
    }

    private static String fingerprint(JobPipelineCheckpointData.ActionSubtaskState state) {
        return state.getState().stream()
                .map(Base64.getEncoder()::encodeToString)
                .collect(Collectors.joining("|"));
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
                                                + " restore is submitted"));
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
        return seaTunnelConfig;
    }
}
