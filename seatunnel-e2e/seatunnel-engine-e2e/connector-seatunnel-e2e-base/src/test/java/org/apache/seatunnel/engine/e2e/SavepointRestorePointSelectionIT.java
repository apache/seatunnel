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
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Guards that a savepoint restore really resumes from the savepoint when the same job id also holds
 * newer periodic checkpoints in checkpoint storage.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A savepoint and the periodic
 * checkpoints of a job share one storage namespace keyed by the job id ({@code
 * <checkpoint-namespace>/<job-id>/<pipeline-id>/}), and a savepoint restore deliberately keeps the
 * source job id. Every run restored from that savepoint therefore writes its own periodic
 * checkpoints with <i>higher</i> ids into the very namespace that holds the savepoint it was
 * started from. The restore path must pick the newest checkpoint of the type the operator asked for
 * ({@code RestoreMode#SAVEPOINT} only accepts savepoints, {@code RestoreMode#CHECKPOINT} only
 * accepts periodic checkpoints). If that type filter is lost, dropped from the selection or
 * bypassed by a shortcut such as "take the newest entry of the job", a savepoint restore silently
 * resumes from a periodic checkpoint taken <i>after</i> the savepoint. Nothing in the job looks
 * wrong afterwards: it reports RUNNING, it checkpoints, and the sink keeps writing. Only the
 * recovery point is wrong, so a later incident is recovered from a state the operator never chose,
 * and rows between the savepoint and the newer checkpoint are neither replayed nor reported.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT} restores right
 * after the savepoint, so the only restore-eligible checkpoints are the savepoint and the periodic
 * checkpoints taken <i>before</i> it, which all have lower ids; a missing type filter is invisible
 * there. {@code RepeatedSavepointRestoreIT} restores the latest savepoint of every cycle, and every
 * cycle ends with a savepoint, so again no periodic checkpoint is newer than the restore point.
 * {@code SavepointClusterRestartRestoreIT}, {@code MultiPipelineSavepointRestoreIT} and {@code
 * ParallelSubtaskSavepointRestoreIT} each restore once and never leave a newer periodic checkpoint
 * in the same job namespace. {@code CheckpointRestoreWithStopIT} only covers the checkpoint mode.
 * {@code CheckpointRestoreUtilsTest} and {@code CheckpointManagerTest} assert the type filter in
 * isolation, with fabricated checkpoint entries, not against a live job that has already written
 * both kinds of entry into one namespace.
 *
 * <p><b>What this test proves.</b> The sequence fixture runs a single-reader job and parks the
 * reader at a configured offset, so the savepoint is taken at a known, non-terminal offset of the
 * input rather than at a wall-clock guess. The committed offsets of the transactional local file
 * sink are the oracle for the resume point. The test then drives three phases:
 *
 * <ol>
 *   <li>the initial run checkpoints periodically and is stopped with a savepoint at offset 300;
 *   <li>a savepoint restore of the same job id continues from 300, checkpoints again (so periodic
 *       checkpoints newer than the savepoint now exist in the same namespace) and is cancelled;
 *   <li>a second savepoint restore must again resume at 300 and replay exactly {@code [300, 700)}
 *       before the fixture parks the reader.
 * </ol>
 *
 * <p>The fixture gate of the third phase is above the savepoint boundary and below every periodic
 * checkpoint of the second phase. A restore that used the newest checkpoint instead of the
 * savepoint resumes past the gate, emits nothing and makes the third phase fail with an empty
 * output. A restore that correctly uses the savepoint replays exactly the expected range, which
 * also proves the replayed rows are neither duplicated nor skipped inside the replayed range.
 *
 * <p>The test runs one hybrid node in process and uses the source and sink only as fixtures: it
 * asserts the engine's restore-point selection contract, no transform, SQL, connector or format
 * semantics.
 */
@Slf4j
public class SavepointRestorePointSelectionIT {

    /** Template of the single-reader sequence job; see the resource for the fixture notes. */
    private static final String TEMPLATE_CONF =
            "savepoint-restore/stream_checkpointable_sequence_restore_point_selection_template.conf";

    private static final String JOB_NAME = "SavepointRestorePointSelectionIT";

    /**
     * Offsets the initial run emits before the fixture parks its reader, so the savepoint is taken
     * exactly at this boundary and the sink holds exactly {@code [0, 300)}.
     */
    private static final long SAVEPOINT_OFFSETS = 300L;

    /**
     * Committed offsets the intermediate savepoint restore must reach. It is well above the third
     * phase gate, so every periodic checkpoint the intermediate run completes has a boundary above
     * that gate and a wrong restore point cannot produce any output in the third phase.
     */
    private static final long INTERMEDIATE_RUN_MIN_COMMITTED_OFFSETS = 1500L;

    /**
     * Offset the fixture parks the reader of the second savepoint restore at. It sits above the
     * savepoint boundary and below every periodic checkpoint of the intermediate run, so the two
     * candidate restore points are distinguishable by whether any row is committed at all.
     */
    private static final long SECOND_RESTORE_GATE_OFFSETS = 700L;

    /** Slot count of the single hybrid node; one pipeline with parallelism 1 fits easily. */
    private static final int SLOT_NUM = 12;

    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;
    private static final long OFFSET_PROGRESS_TIMEOUT_SECONDS = 180L;
    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 120L;
    private static final long SAVEPOINT_TIMEOUT_SECONDS = 180L;
    private static final long CANCEL_TIMEOUT_SECONDS = 60L;

    @Test
    public void testSavepointRestoreIgnoresNewerPeriodicCheckpoints() throws Exception {
        Path testRoot =
                Paths.get(
                        System.getProperty("user.dir"),
                        "target",
                        "restore-point-selection-" + System.currentTimeMillis());
        Path sinkDir = testRoot.resolve("sink");
        Path gateDir = testRoot.resolve("gate");
        Path confDir = testRoot.resolve("conf");
        Files.createDirectories(sinkDir);
        Files.createDirectories(gateDir);
        Files.createDirectories(confDir);

        String testClusterName = JOB_NAME + "_" + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy sourceProxy = null;
        ClientJobProxy intermediateProxy = null;
        ClientJobProxy secondRestoreProxy = null;
        try {
            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();

            // ---------------------------------------------------------------- phase 1: savepoint
            Path initialGate = gateDir.resolve("resume-initial");
            Path initialConf =
                    writeConf(confDir, "initial", SAVEPOINT_OFFSETS, initialGate, sinkDir);
            sourceProxy =
                    engineClient
                            .createExecutionContext(
                                    initialConf.toString(), newJobConfig(), seaTunnelConfig)
                            .execute();
            long jobId = sourceProxy.getJobId();
            awaitJobStatus(sourceProxy, JobStatus.RUNNING);

            // The fixture parks the reader once it emitted SAVEPOINT_OFFSETS offsets, so this is a
            // controlled snapshot of a half processed input, not a race with the emission rate.
            awaitCommittedOffsets(
                    sinkDir,
                    Collections.emptySet(),
                    expectedRange(0L, SAVEPOINT_OFFSETS - 1L),
                    "of the initial run before the savepoint");
            awaitCheckpointIdAbove(
                    jobClient,
                    jobId,
                    RestoreMode.CHECKPOINT,
                    0L,
                    "periodic checkpoints of the initial run");

            savepointJob(engineClient, jobId);
            awaitJobStatus(sourceProxy, JobStatus.SAVEPOINT_DONE);
            JobPipelineCheckpointData savepoint =
                    awaitLatestCheckpoint(jobClient, jobId, RestoreMode.SAVEPOINT);
            Assertions.assertEquals(
                    CheckpointType.SAVEPOINT_TYPE,
                    savepoint.getCheckpointType(),
                    "Stop-with-savepoint must publish a savepoint-type checkpoint");
            long savepointId = savepoint.getCheckpointId();
            assertCommittedOffsets(
                    readCommittedOffsets(sinkDir, Collections.emptySet()),
                    expectedRange(0L, SAVEPOINT_OFFSETS - 1L),
                    "of the initial run after the savepoint");
            Set<Path> filesAfterInitialRun = listFiles(sinkDir);
            log.warn(
                    "Job {} saved at savepoint {} after {} committed offsets of the initial run",
                    jobId,
                    savepointId,
                    filesAfterInitialRun.size());

            // ------------------------------- phase 2: newer periodic checkpoints in the same job
            Files.write(initialGate, "resume".getBytes(StandardCharsets.UTF_8));
            Path intermediateConf =
                    writeConf(confDir, "intermediate", SAVEPOINT_OFFSETS, initialGate, sinkDir);
            intermediateProxy =
                    engineClient
                            .restoreExecutionContext(
                                    intermediateConf.toString(),
                                    newJobConfig(),
                                    seaTunnelConfig,
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    intermediateProxy.getJobId(),
                    "A savepoint restore must keep the source job id");
            awaitJobStatus(intermediateProxy, JobStatus.RUNNING);

            // The restore resumes at the savepoint boundary. Requiring the first committed offset
            // of this epoch to be exactly SAVEPOINT_OFFSETS is the precondition of the whole
            // scenario: the intermediate run starts where the savepoint says it should, then
            // checkpoints past the third phase gate.
            awaitCommittedOffsetsAtLeast(
                    sinkDir,
                    filesAfterInitialRun,
                    SAVEPOINT_OFFSETS,
                    INTERMEDIATE_RUN_MIN_COMMITTED_OFFSETS,
                    "of the intermediate restore");
            long newestPeriodicCheckpointId =
                    awaitCheckpointIdAbove(
                            jobClient,
                            jobId,
                            RestoreMode.CHECKPOINT,
                            savepointId,
                            "periodic checkpoints of the intermediate restore");
            log.warn(
                    "Intermediate restore of job {} committed at least {} offsets and completed"
                            + " periodic checkpoint {} above savepoint {}",
                    jobId,
                    INTERMEDIATE_RUN_MIN_COMMITTED_OFFSETS,
                    newestPeriodicCheckpointId,
                    savepointId);

            cancelJob(engineClient, jobId, intermediateProxy);
            awaitJobStatus(intermediateProxy, JobStatus.CANCELED);
            intermediateProxy = null;
            awaitJobMasterRemoved(node, jobId);

            // The savepoint has to survive the cancellation of the run restored from it, otherwise
            // the third phase could not ask the engine to choose between the two restore points.
            // The fixture pins checkpoint.retain-after-job-cancelled = true for this.
            assertSavepointRetained(jobClient, jobId, savepointId);
            Set<Path> filesBeforeSecondRestore = listFiles(sinkDir);

            // --------------------------- phase 3: the savepoint must win over newer checkpoints
            Path secondRestoreGate = gateDir.resolve("resume-second-restore");
            Path secondRestoreConf =
                    writeConf(
                            confDir,
                            "second-restore",
                            SECOND_RESTORE_GATE_OFFSETS,
                            secondRestoreGate,
                            sinkDir);
            secondRestoreProxy =
                    engineClient
                            .restoreExecutionContext(
                                    secondRestoreConf.toString(),
                                    newJobConfig(),
                                    seaTunnelConfig,
                                    jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    secondRestoreProxy.getJobId(),
                    "A savepoint restore must keep the source job id");
            awaitJobStatus(secondRestoreProxy, JobStatus.RUNNING);

            // A restore from the newest periodic checkpoint would resume at the intermediate run's
            // last checkpoint boundary, which is above SECOND_RESTORE_GATE_OFFSETS, so the fixture
            // parks immediately and nothing is committed. A restore from the savepoint resumes at
            // SAVEPOINT_OFFSETS and replays the range up to SECOND_RESTORE_GATE_OFFSETS before
            // parking.
            awaitCommittedOffsets(
                    sinkDir,
                    filesBeforeSecondRestore,
                    expectedRange(SAVEPOINT_OFFSETS, SECOND_RESTORE_GATE_OFFSETS - 1L),
                    "of the second savepoint restore");
            log.warn(
                    "Job {} restored the savepoint {} instead of the newer periodic checkpoint {}",
                    jobId,
                    savepointId,
                    newestPeriodicCheckpointId);

            cancelJob(engineClient, jobId, secondRestoreProxy);
            awaitJobStatus(secondRestoreProxy, JobStatus.CANCELED);
            secondRestoreProxy = null;
        } finally {
            cancelQuietly(secondRestoreProxy);
            cancelQuietly(intermediateProxy);
            cancelQuietly(sourceProxy);
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
            deleteQuietly(testRoot);
        }
    }

    private static JobConfig newJobConfig() {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(JOB_NAME);
        return jobConfig;
    }

    /**
     * Writes one phase's job config. Every phase gets its own gate file and its own park offset, so
     * the fixture can be parked at a different, controlled offset in each phase; the sink path is
     * shared across phases like in a real restore.
     */
    private static Path writeConf(
            Path confDir, String phase, long pauseOffsets, Path resumeFile, Path sinkDir)
            throws IOException {
        Path confFile = confDir.resolve(phase + ".conf");
        Map<String, String> values = new HashMap<>();
        values.put("pause_offsets", String.valueOf(pauseOffsets));
        values.put("resume_file", resumeFile.toString());
        values.put("sink_path", sinkDir.toString());
        TestUtils.createTestConfigFileFromTemplate(TEMPLATE_CONF, values, confFile.toString());
        return confFile;
    }

    private static void savepointJob(SeaTunnelClient engineClient, long jobId) {
        // The client call blocks until the savepoint resolves. Run it on a worker so a job stuck in
        // DOING_SAVEPOINT surfaces as a bounded failure instead of hanging the suite.
        CompletableFuture<Void> savepoint =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepoint.get(SAVEPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job "
                            + jobId
                            + " did not complete within "
                            + SAVEPOINT_TIMEOUT_SECONDS
                            + "s",
                    e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for the savepoint of " + jobId, e);
        } catch (ExecutionException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job " + jobId + " failed: " + e.getCause(), e);
        }
    }

    private static void cancelJob(
            SeaTunnelClient engineClient, long jobId, ClientJobProxy jobProxy) {
        CompletableFuture<Void> cancel =
                CompletableFuture.runAsync(() -> engineClient.cancelJob(jobId));
        try {
            cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Cancel of job "
                            + jobId
                            + " did not resolve within "
                            + CANCEL_TIMEOUT_SECONDS
                            + "s",
                    e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while cancelling job " + jobId, e);
        } catch (ExecutionException e) {
            throw new AssertionError("Cancel of job " + jobId + " failed: " + e.getCause(), e);
        }
        if (jobProxy != null) {
            // Surface a job that keeps running although the cancel request resolved.
            Awaitility.await()
                    .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            jobProxy.getJobStatus().isEndState(),
                                            "Job "
                                                    + jobId
                                                    + " did not reach a terminal state after cancel,"
                                                    + " status "
                                                    + jobProxy.getJobStatus()));
        }
    }

    private static void cancelQuietly(ClientJobProxy jobProxy) {
        if (jobProxy == null) {
            return;
        }
        try {
            if (!jobProxy.getJobStatus().isEndState()) {
                jobProxy.cancelJob();
            }
        } catch (Exception e) {
            log.warn(
                    "Failed to cancel job {} during teardown: {}",
                    jobProxy.getJobId(),
                    e.getMessage());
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
                                        "Waiting for job "
                                                + jobProxy.getJobId()
                                                + " to reach "
                                                + expected));
    }

    /**
     * Waits until the sink holds exactly the offsets written by the files that appeared after
     * {@code filesBefore}. The third phase uses this to read the output of the second restore in
     * isolation from everything the earlier phases committed.
     */
    private static void awaitCommittedOffsets(
            Path sinkDir, Set<Path> filesBefore, Set<Long> expected, String phase) {
        Awaitility.await()
                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertCommittedOffsets(
                                        readCommittedOffsets(sinkDir, filesBefore),
                                        expected,
                                        phase));
    }

    /**
     * Waits until the offsets written after {@code filesBefore} are a gapless, duplicate-free run
     * that starts at {@code firstOffset} and has at least {@code minCount} elements.
     *
     * <p>Used for the intermediate restore, whose end state is a moving target: the assertion only
     * needs the resume point and a minimum amount of progress, both of which are stable once the
     * restored reader has advanced past them.
     */
    private static void awaitCommittedOffsetsAtLeast(
            Path sinkDir, Set<Path> filesBefore, long firstOffset, long minCount, String phase) {
        Awaitility.await()
                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            List<Long> committed = readCommittedOffsets(sinkDir, filesBefore);
                            Assertions.assertFalse(
                                    committed.isEmpty(), "No offset was committed " + phase);
                            Assertions.assertEquals(
                                    committed.size(),
                                    new HashSet<>(committed).size(),
                                    "The restored job committed an offset more than once "
                                            + phase
                                            + ": "
                                            + duplicates(committed));
                            Assertions.assertEquals(
                                    firstOffset,
                                    Collections.min(committed),
                                    "The restore did not resume at offset "
                                            + firstOffset
                                            + " "
                                            + phase
                                            + ", committed offsets: "
                                            + summarize(committed));
                            Assertions.assertTrue(
                                    committed.size() >= minCount,
                                    "Waiting for at least "
                                            + minCount
                                            + " committed offsets "
                                            + phase
                                            + ", but the sink holds "
                                            + committed.size()
                                            + ": "
                                            + summarize(committed));
                        });
    }

    /**
     * Complete oracle for one snapshot of the sink output: the committed lines must be exactly
     * {@code expected}, with no duplicate and no gap.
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
                        + ": "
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

    private static Set<Path> listFiles(Path sinkDir) {
        if (!Files.exists(sinkDir)) {
            return Collections.emptySet();
        }
        try (Stream<Path> paths = Files.walk(sinkDir)) {
            return paths.filter(Files::isRegularFile).collect(Collectors.toSet());
        } catch (IOException e) {
            throw new IllegalStateException("Failed to list the sink output under " + sinkDir, e);
        }
    }

    /**
     * Reads the offsets committed by the transactional local file sink, optionally restricted to
     * the files that are not part of {@code excludedFiles}.
     *
     * <p>The file sink stages every transaction under its {@code tmp_path} and only moves it into
     * the target directory when the checkpoint completes, so the target directory holds exactly the
     * committed rows and never a partially written transaction.
     */
    private static List<Long> readCommittedOffsets(Path sinkDir, Set<Path> excludedFiles) {
        if (!Files.exists(sinkDir)) {
            return Collections.emptyList();
        }
        List<Path> files;
        try (Stream<Path> paths = Files.walk(sinkDir)) {
            files = paths.filter(Files::isRegularFile).collect(Collectors.toList());
        } catch (IOException e) {
            throw new IllegalStateException("Failed to list the sink output under " + sinkDir, e);
        }
        List<Long> offsets = new ArrayList<>();
        for (Path file : files) {
            if (excludedFiles.contains(file)) {
                continue;
            }
            try {
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        offsets.add(Long.parseLong(trimmed));
                    }
                }
            } catch (IOException e) {
                throw new IllegalStateException("Failed to read the sink output file " + file, e);
            }
        }
        return offsets;
    }

    private static Set<Long> expectedRange(long fromInclusive, long toInclusive) {
        Set<Long> expected = new LinkedHashSet<>();
        for (long offset = fromInclusive; offset <= toInclusive; offset++) {
            expected.add(offset);
        }
        return expected;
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
     * Waits until a checkpoint of the requested restore mode has an id above {@code minExclusive}
     * and returns the newest one. The restore mode is what the checkpoint type selection uses, so
     * asking the same question the engine asks keeps this precondition honest.
     */
    private static long awaitCheckpointIdAbove(
            JobClient jobClient,
            long jobId,
            RestoreMode restoreMode,
            long minExclusive,
            String description) {
        long[] newest = new long[1];
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData latest =
                                    latestCheckpoint(jobClient, jobId, restoreMode);
                            Assertions.assertNotNull(
                                    latest,
                                    "No checkpoint was stored for "
                                            + description
                                            + ", job "
                                            + jobId);
                            Assertions.assertTrue(
                                    latest.getCheckpointId() > minExclusive,
                                    "Waiting for a checkpoint above id "
                                            + minExclusive
                                            + " for "
                                            + description
                                            + ", but the newest is "
                                            + latest.getCheckpointId());
                            newest[0] = latest.getCheckpointId();
                        });
        return newest[0];
    }

    private static JobPipelineCheckpointData awaitLatestCheckpoint(
            JobClient jobClient, long jobId, RestoreMode restoreMode) {
        JobPipelineCheckpointData[] latest = new JobPipelineCheckpointData[1];
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData checkpoint =
                                    latestCheckpoint(jobClient, jobId, restoreMode);
                            Assertions.assertNotNull(
                                    checkpoint,
                                    "No "
                                            + restoreMode
                                            + " checkpoint was stored for job "
                                            + jobId);
                            latest[0] = checkpoint;
                        });
        return latest[0];
    }

    private static JobPipelineCheckpointData latestCheckpoint(
            JobClient jobClient, long jobId, RestoreMode restoreMode) {
        return jobClient.getCheckpointData(jobId, restoreMode).stream()
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    private static void assertSavepointRetained(JobClient jobClient, long jobId, long savepointId) {
        List<JobPipelineCheckpointData> savepoints =
                jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT);
        boolean retained =
                savepoints.stream().anyMatch(data -> data.getCheckpointId() == savepointId);
        Assertions.assertTrue(
                retained,
                "Savepoint "
                        + savepointId
                        + " of job "
                        + jobId
                        + " must still be stored after cancelling the run restored from it. The"
                        + " fixture sets checkpoint.retain-after-job-cancelled so the third phase can"
                        + " compare the savepoint against the newer periodic checkpoints. Stored"
                        + " savepoints: "
                        + savepoints);
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(node, jobId),
                                        "The cancelled job's master must be cleaned up before the"
                                                + " next restore of the same job id is submitted"));
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = seaTunnelServer(node);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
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

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant for this contract and would otherwise contend for the
        // fixed port with other test classes.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        return seaTunnelConfig;
    }
}
