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
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSource;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceSplit;
import org.apache.seatunnel.e2e.source.checkpointable.CheckpointableSequenceState;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobConfigParser;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.apache.commons.io.FileUtils;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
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
 *       checkpoints newer than the savepoint now exist in the same namespace) and is cancelled; the
 *       newer periodic checkpoint must still be stored after that cancellation, otherwise the third
 *       phase would compare the savepoint against nothing;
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

    /**
     * Deadline for one bounded client RPC: a job-status read, a cancel request, a savepoint request
     * or a checkpoint query. Every one of them is issued to the master, and {@code
     * ClientJobProxy#cancelJob} additionally joins a master-bound future, so without this bound a
     * stalled client or master would strand the calling thread and, during teardown, keep the
     * client and the in-process member alive.
     */
    private static final long CLIENT_CALL_TIMEOUT_SECONDS = 60L;

    @Test
    public void testCheckpointRestoreBreaksIdTiesByCompletionTime(@TempDir Path root)
            throws Exception {
        Path namespace = root.resolve("checkpoints");
        Path jobDir = Files.createDirectories(namespace.resolve("17"));
        Files.createFile(jobDir.resolve("1000-0-1-3.ser"));
        Files.createFile(jobDir.resolve("2000-0-1-3.ser"));
        // Populate the older snapshot first in LocalFileStorage's listing order, which can
        // differ from creation order. Both snapshots have checkpoint ID 3.
        List<File> files =
                new ArrayList<>(FileUtils.listFiles(jobDir.toFile(), new String[] {"ser"}, false));
        Files.write(files.get(0).toPath(), sequenceCheckpoint(1000L, 10L));
        Files.write(files.get(1).toPath(), sequenceCheckpoint(2000L, 20L));

        Path sink = Files.createDirectory(root.resolve("sink"));
        Path conf = writeConf(root, "restore", 21L, root.resolve("resume"), sink);
        String clusterName = JOB_NAME + "_" + System.currentTimeMillis();
        SeaTunnelConfig config = getSeaTunnelConfig(clusterName);
        config.getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put("namespace", namespace.toString());
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
        Common.setDeployMode(DeployMode.CLIENT);
        HazelcastInstanceImpl node = SeaTunnelServerStarter.createHazelcastInstance(config);
        ExecutorService clientCalls = boundedClientCallExecutor();
        try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
            JobClient jobClient = client.createJobClient();
            JobPipelineCheckpointData preflight =
                    latestStoredCheckpoint(clientCalls, jobClient, 17L, RestoreMode.CHECKPOINT);
            Assertions.assertNotNull(preflight);
            Assertions.assertEquals(2000L, preflight.getCompletedTimestamp());
            assertOlderCheckpointListedFirst(node);
            ClientJobProxy restored =
                    client.restoreFromCheckpointExecutionContext(
                                    conf.toString(),
                                    null,
                                    newJobConfig(),
                                    config,
                                    17L,
                                    jobClient.getNewJobId())
                            .execute();
            try {
                // The reader parks at 21. Only the later snapshot emits exactly offset 20.
                List<Long> offsets =
                        Awaitility.await()
                                .atMost(OFFSET_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                                .until(
                                        () -> readCommittedOffsets(sink, Collections.emptySet()),
                                        rows -> !rows.isEmpty());
                Assertions.assertEquals(List.of(20L), offsets);
            } finally {
                cleanupQuietly(
                        "cancel the checkpoint restore",
                        () -> cancelJob(clientCalls, client, restored.getJobId(), restored));
            }
        } finally {
            clientCalls.shutdownNow();
            node.shutdown();
        }
    }

    private static void assertOlderCheckpointListedFirst(HazelcastInstanceImpl node)
            throws Exception {
        // The original ID-only selection kept the first candidate in the coordinator's listing.
        List<PipelineState> candidates =
                seaTunnelServer(node)
                        .getCheckpointService()
                        .getCheckpointStorage()
                        .getCheckpointsByJobIdAndPipelineId("17", "1");
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        List<Long> completionTimes = new ArrayList<>();
        for (PipelineState candidate : candidates) {
            CompletedCheckpoint checkpoint =
                    serializer.deserialize(candidate.getStates(), CompletedCheckpoint.class);
            Assertions.assertEquals(3L, checkpoint.getCheckpointId());
            completionTimes.add(checkpoint.getCompletedTimestamp());
        }
        Assertions.assertEquals(
                List.of(1000L, 2000L),
                completionTimes,
                "The coordinator must see the older snapshot first to exercise the ID tie");
    }

    private static byte[] sequenceCheckpoint(long completed, long nextOffset) throws IOException {
        CheckpointableSequenceSource source = new CheckpointableSequenceSource();
        // ExecutionPlanGenerator qualifies each action with its pipeline before checkpointing.
        String actionName =
                "pipeline-1 ["
                        + JobConfigParser.createSourceActionName(0, source.getPluginName())
                        + "]";
        ActionStateKey key =
                ActionStateKey.of(new SourceAction<>(1L, actionName, source, Set.of(), Set.of()));
        ActionState state = new ActionState(key, 1);
        byte[] enumerator =
                source.getEnumeratorStateSerializer()
                        .serialize(new CheckpointableSequenceState(List.of()));
        byte[] split =
                source.getSplitSerializer()
                        .serialize(
                                new CheckpointableSequenceSplit(
                                        "split-0", 0L, 10000000L, nextOffset));
        state.reportState(
                -1, new ActionSubtaskState(key, -1, Collections.singletonList(enumerator)));
        state.reportState(0, new ActionSubtaskState(key, 0, Collections.singletonList(split)));
        CompletedCheckpoint checkpoint =
                new CompletedCheckpoint(
                        17L,
                        1,
                        3L,
                        completed - 10L,
                        CheckpointType.CHECKPOINT_TYPE,
                        completed,
                        Collections.singletonMap(key, state),
                        Collections.emptyMap());
        ProtoStuffSerializer serializer = new ProtoStuffSerializer();
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId("17")
                        .pipelineId(1)
                        .checkpointId(3L)
                        .states(serializer.serialize(checkpoint))
                        .build();
        return serializer.serialize(pipelineState);
    }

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
        // The status, cancel, savepoint and checkpoint calls all reach the master, and the cancel
        // additionally joins a master-bound future. Run them on a test-owned daemon executor and
        // await each one with a deadline, so a stalled client or master fails the test instead of
        // stranding it before teardown.
        ExecutorService clientCalls = boundedClientCallExecutor();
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
            awaitJobStatus(clientCalls, sourceProxy, JobStatus.RUNNING);

            // The fixture parks the reader once it emitted SAVEPOINT_OFFSETS offsets, so this is a
            // controlled snapshot of a half processed input, not a race with the emission rate.
            awaitCommittedOffsets(
                    sinkDir,
                    Collections.emptySet(),
                    expectedRange(0L, SAVEPOINT_OFFSETS - 1L),
                    "of the initial run before the savepoint");
            awaitCheckpointIdAbove(
                    clientCalls,
                    jobClient,
                    jobId,
                    RestoreMode.CHECKPOINT,
                    0L,
                    "periodic checkpoints of the initial run");

            savepointJob(clientCalls, engineClient, jobId);
            awaitJobStatus(clientCalls, sourceProxy, JobStatus.SAVEPOINT_DONE);
            JobPipelineCheckpointData savepoint =
                    awaitLatestCheckpoint(clientCalls, jobClient, jobId, RestoreMode.SAVEPOINT);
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
            awaitJobStatus(clientCalls, intermediateProxy, JobStatus.RUNNING);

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
                            clientCalls,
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

            cancelJob(clientCalls, engineClient, jobId, intermediateProxy);
            awaitJobStatus(clientCalls, intermediateProxy, JobStatus.CANCELED);
            intermediateProxy = null;
            awaitJobMasterRemoved(node, jobId);

            // The savepoint has to survive the cancellation of the run restored from it, otherwise
            // the third phase could not ask the engine to choose between the two restore points.
            // The fixture pins checkpoint.retain-after-job-cancelled = true for this.
            assertSavepointRetained(clientCalls, jobClient, jobId, savepointId);

            // The competing periodic checkpoint has to survive that cancellation too. Without this
            // re-read, a cleanup that dropped it would leave the savepoint as the only candidate,
            // and the third phase would replay the expected range even with a broken type filter:
            // the savepoint would win by being the only entry, not by being a savepoint. Read it
            // back from the stored namespace, not from the cached id above, so the check covers the
            // storage after the intermediate master is gone.
            JobPipelineCheckpointData competingPeriodicCheckpoint =
                    latestStoredCheckpoint(clientCalls, jobClient, jobId, RestoreMode.CHECKPOINT);
            Assertions.assertNotNull(
                    competingPeriodicCheckpoint,
                    "No periodic checkpoint of job "
                            + jobId
                            + " is still stored after cancelling the intermediate run, so the third"
                            + " phase could not tell a savepoint restore from a restore of the only"
                            + " remaining checkpoint");
            long competingPeriodicCheckpointId = competingPeriodicCheckpoint.getCheckpointId();
            Assertions.assertTrue(
                    competingPeriodicCheckpointId > savepointId,
                    "The newest periodic checkpoint of job "
                            + jobId
                            + " must still be above savepoint "
                            + savepointId
                            + " at the final restore, but the newest stored one is "
                            + competingPeriodicCheckpointId);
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
            awaitJobStatus(clientCalls, secondRestoreProxy, JobStatus.RUNNING);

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
                    competingPeriodicCheckpointId);

            cancelJob(clientCalls, engineClient, jobId, secondRestoreProxy);
            awaitJobStatus(clientCalls, secondRestoreProxy, JobStatus.CANCELED);
            secondRestoreProxy = null;
        } finally {
            // Every teardown step is independently guarded, and the client RPCs inside them run on
            // the bounded client-call executor, so a stalled client or master cannot block the
            // remaining steps: the client and the in-process member are released even when a
            // cancellation fails, and no teardown exception may mask an assertion that is already
            // propagating.
            final ClientJobProxy secondRestoreToCancel = secondRestoreProxy;
            final ClientJobProxy intermediateToCancel = intermediateProxy;
            final ClientJobProxy sourceToCancel = sourceProxy;
            cleanupQuietly(
                    "cancel the second restore",
                    () -> cancelQuietly(clientCalls, secondRestoreToCancel));
            cleanupQuietly(
                    "cancel the intermediate restore",
                    () -> cancelQuietly(clientCalls, intermediateToCancel));
            cleanupQuietly(
                    "cancel the initial run", () -> cancelQuietly(clientCalls, sourceToCancel));
            final SeaTunnelClient clientToClose = engineClient;
            cleanupQuietly(
                    "close the engine client",
                    () -> {
                        if (clientToClose != null) {
                            callWithinDeadline(
                                    clientCalls,
                                    "close of the engine client",
                                    CLIENT_CALL_TIMEOUT_SECONDS,
                                    () -> {
                                        clientToClose.close();
                                        return null;
                                    });
                        }
                    });
            final HazelcastInstanceImpl nodeToStop = node;
            cleanupQuietly(
                    "shut down the hybrid node",
                    () -> {
                        if (nodeToStop != null) {
                            nodeToStop.shutdown();
                        }
                    });
            cleanupQuietly("delete the test output", () -> deleteQuietly(testRoot));
            cleanupQuietly("shut down the bounded client-call executor", clientCalls::shutdownNow);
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

    private static void savepointJob(
            ExecutorService clientCalls, SeaTunnelClient engineClient, long jobId)
            throws Exception {
        // The client call blocks until the savepoint resolves. Run it on the bounded executor so a
        // job stuck in DOING_SAVEPOINT surfaces as a bounded failure instead of hanging the suite.
        callWithinDeadline(
                clientCalls,
                "stop-with-savepoint of job " + jobId,
                SAVEPOINT_TIMEOUT_SECONDS,
                () -> {
                    engineClient.savePointJob(jobId);
                    return null;
                });
    }

    private static void cancelJob(
            ExecutorService clientCalls,
            SeaTunnelClient engineClient,
            long jobId,
            ClientJobProxy jobProxy)
            throws Exception {
        callWithinDeadline(
                clientCalls,
                "cancel of job " + jobId,
                CANCEL_TIMEOUT_SECONDS,
                () -> {
                    engineClient.cancelJob(jobId);
                    return null;
                });
        if (jobProxy != null) {
            // Surface a job that keeps running although the cancel request resolved. Every status
            // read is bounded, so this loop cannot hang on a stalled client or master.
            Awaitility.await()
                    .atMost(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = jobStatusWithinDeadline(clientCalls, jobProxy);
                                Assertions.assertTrue(
                                        status.isEndState(),
                                        "Job "
                                                + jobId
                                                + " did not reach a terminal state after cancel,"
                                                + " status "
                                                + status);
                            });
        }
    }

    /**
     * Best-effort cancellation of one job during teardown. Both RPCs go through the bounded
     * client-call executor, so a stalled client or master cannot block teardown past the deadline,
     * and a failure is logged so the caller can still release the client and the node.
     */
    private static void cancelQuietly(ExecutorService clientCalls, ClientJobProxy jobProxy) {
        if (jobProxy == null) {
            return;
        }
        long jobId = jobProxy.getJobId();
        try {
            if (!jobStatusWithinDeadline(clientCalls, jobProxy).isEndState()) {
                callWithinDeadline(
                        clientCalls,
                        "teardown cancel of job " + jobId,
                        CANCEL_TIMEOUT_SECONDS,
                        () -> {
                            jobProxy.cancelJob();
                            return null;
                        });
            }
        } catch (Exception e) {
            log.warn("Failed to cancel job {} during teardown: {}", jobId, e.getMessage());
        }
    }

    private static void awaitJobStatus(
            ExecutorService clientCalls, ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobStatusWithinDeadline(clientCalls, jobProxy),
                                        "Waiting for job "
                                                + jobProxy.getJobId()
                                                + " to reach "
                                                + expected));
    }

    /**
     * Reads the status of a job through the bounded client-call executor. {@code
     * ClientJobProxy#getJobStatus} invokes the master synchronously, so a stalled client or master
     * would otherwise block the polling thread and, during teardown, the release of the client and
     * the node.
     */
    private static JobStatus jobStatusWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy jobProxy) throws Exception {
        return callWithinDeadline(
                clientCalls,
                "status of job " + jobProxy.getJobId(),
                CLIENT_CALL_TIMEOUT_SECONDS,
                jobProxy::getJobStatus);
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
     * Waits until the offsets written after {@code filesBefore} form a duplicate-free run that
     * starts at {@code firstOffset} and has at least {@code minCount} elements. It deliberately
     * checks neither the exact range nor contiguity: it is only a progress precondition.
     *
     * <p>Used for the intermediate restore, whose end state is a moving target: the assertion only
     * needs the resume point and a minimum amount of progress, both of which are stable once the
     * restored reader has advanced past them. {@link #assertCommittedOffsets} is the only oracle
     * for a gapless, duplicate-free range, and the third phase applies it to the replay that
     * decides which restore point was used.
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
            ExecutorService clientCalls,
            JobClient jobClient,
            long jobId,
            RestoreMode restoreMode,
            long minExclusive,
            String description)
            throws Exception {
        long[] newest = new long[1];
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData latest =
                                    latestStoredCheckpoint(
                                            clientCalls, jobClient, jobId, restoreMode);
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
            ExecutorService clientCalls, JobClient jobClient, long jobId, RestoreMode restoreMode)
            throws Exception {
        JobPipelineCheckpointData[] latest = new JobPipelineCheckpointData[1];
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            JobPipelineCheckpointData checkpoint =
                                    latestStoredCheckpoint(
                                            clientCalls, jobClient, jobId, restoreMode);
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

    /**
     * Reads the newest stored checkpoint of the requested restore mode from the job's checkpoint
     * namespace. The read is a master RPC like the status and cancel calls, so it goes through the
     * same bounded client call instead of blocking the caller.
     */
    private static JobPipelineCheckpointData latestStoredCheckpoint(
            ExecutorService clientCalls, JobClient jobClient, long jobId, RestoreMode restoreMode)
            throws Exception {
        return checkpointDataWithinDeadline(clientCalls, jobClient, jobId, restoreMode).stream()
                .max(Comparator.comparingLong(JobPipelineCheckpointData::getCheckpointId))
                .orElse(null);
    }

    private static List<JobPipelineCheckpointData> checkpointDataWithinDeadline(
            ExecutorService clientCalls, JobClient jobClient, long jobId, RestoreMode restoreMode)
            throws Exception {
        return callWithinDeadline(
                clientCalls,
                restoreMode + " checkpoint data of job " + jobId,
                CLIENT_CALL_TIMEOUT_SECONDS,
                () -> jobClient.getCheckpointData(jobId, restoreMode));
    }

    private static void assertSavepointRetained(
            ExecutorService clientCalls, JobClient jobClient, long jobId, long savepointId)
            throws Exception {
        List<JobPipelineCheckpointData> savepoints =
                checkpointDataWithinDeadline(clientCalls, jobClient, jobId, RestoreMode.SAVEPOINT);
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

    /**
     * Creates the daemon executor used to bound master-bound client calls. Daemon threads cannot
     * prevent JVM exit if an invocation ignores interruption, and the test's finally block calls
     * {@link ExecutorService#shutdownNow()} so the pool is always released.
     */
    private static ExecutorService boundedClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(runnable, "SavepointRestorePointSelectionIT-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Runs one client RPC on the bounded executor and fails once {@code timeoutSeconds} elapse.
     * {@code ClientJobProxy#cancelJob} joins a master-bound future and {@code getJobStatus} invokes
     * the master synchronously, so neither returns on its own when the client or the master stops
     * responding. Turning that into a bounded failure keeps the test from hanging and, during
     * teardown, lets the client and the in-process member be released.
     */
    private static <T> T callWithinDeadline(
            ExecutorService executor, String description, long timeoutSeconds, Callable<T> call)
            throws Exception {
        Future<T> future = executor.submit(call);
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "Timed out after " + timeoutSeconds + "s waiting for " + description, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(description + " failed", cause);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for " + description, e);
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
