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
import java.util.concurrent.TimeUnit;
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

    /** Committed offsets that must be visible before the first savepoint is requested. */
    private static final int FIRST_SAVEPOINT_COMMITTED_OFFSETS = 1000;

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
            TestUtils.createTestConfigFileFromTemplate(CONF_FILE, values, confFile.toString());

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

            awaitCommittedOffsetCount(sinkDir, FIRST_SAVEPOINT_COMMITTED_OFFSETS, "first run");

            List<Long> savepointIds = new ArrayList<>();
            for (int cycle = 1; cycle <= SAVEPOINT_CYCLES; cycle++) {
                int committedBeforeStop = readCommittedOffsets(sinkDir).size();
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
                // The stop-with-savepoint just committed the rows buffered by the previous run, so
                // the quiescent watermark has to be read after it returned (the job reached
                // SAVEPOINT_DONE and its master was removed). A sample taken before the stop would
                // already be satisfied by those old rows and could not prove fresh progress.
                int committedAfterStop = readCommittedOffsets(sinkDir).size();
                Assertions.assertTrue(
                        committedAfterStop >= committedBeforeStop,
                        "The committed output of cycle "
                                + cycle
                                + " shrank from "
                                + committedBeforeStop
                                + " to "
                                + committedAfterStop
                                + " rows while the savepoint was published");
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
                // beyond the offsets committed in cycle N.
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
                    awaitCommittedOffsetCount(
                            sinkDir, committedAfterStop + 1, "restored run of cycle " + cycle);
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
            if (engineClient != null) {
                engineClient.close();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode != null) {
                masterNode.shutdown();
            }
            deleteQuietly(confFile);
            deleteQuietly(sinkDir);
        }
    }

    /**
     * Requests a stop-with-savepoint, waits for the job to reach {@code SAVEPOINT_DONE}, waits for
     * the savepoint data to be published and for the job master to be cleaned up (otherwise the
     * next restore could race the terminating master), and returns the published savepoint.
     */
    private static JobPipelineCheckpointData stopWithSavepoint(
            JobClient jobClient,
            ClientJobProxy jobProxy,
            HazelcastInstanceImpl masterNode,
            long jobId,
            int cycle)
            throws Exception {
        jobClient.savePointJob(jobId);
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

    private static void cancelQuietly(ClientJobProxy proxy) {
        try {
            if (!proxy.getJobStatus().isEndState()) {
                proxy.cancelJob();
            }
        } catch (Exception e) {
            log.warn("Failed to cancel job {}: {}", proxy.getJobId(), e.getMessage());
        }
    }

    private static void awaitCommittedOffsetCount(Path sinkDir, int expected, String phase) {
        Awaitility.await()
                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        readCommittedOffsets(sinkDir).size() >= expected,
                                        "Waiting for at least "
                                                + expected
                                                + " committed offsets "
                                                + phase
                                                + ", but the sink holds only "
                                                + summarize(readCommittedOffsets(sinkDir))));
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
