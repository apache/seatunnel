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

import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointStorageConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeSink;
import org.apache.seatunnel.engine.e2e.partialack.PartialAckWriterState;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;

import java.io.File;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Guards the Zeta checkpoint completion contract when only a subset of the pipeline's task groups
 * has acknowledged the barrier: a partially acknowledged checkpoint must never be published.
 *
 * <p>The job runs a single pipeline with writer parallelism two, so every checkpoint needs the
 * acknowledgement of more units than just the parked writer (the overview sums the per-vertex
 * parallelism: five for the split enumerator plus the parallelism-two reader and writer vertices).
 * Writer {@code 1} parks inside its first {@link
 * org.apache.seatunnel.api.sink.SinkWriter#snapshotState(long)} call, so the acknowledgement that
 * carries its writer state never arrives while it is parked - the checkpoint overview reports a
 * strictly partial state ({@code acknowledgedSubtasks < totalSubtasks}). While that provably
 * partial state persists across several trigger periods, the coordinator must:
 *
 * <ul>
 *   <li>keep the checkpoint in progress without ever handing it to checkpoint storage - a
 *       publication from the first acknowledgements would durably record a checkpoint whose sink
 *       states cover only a subset of the writers, and a later restore from it would resume one
 *       writer from data that never belonged to it;
 *   <li>not count the held barrier as completed or failed, not start a second pending checkpoint
 *       for it and not restore the pipeline;
 *   <li>keep the job {@code RUNNING}.
 * </ul>
 *
 * <p>After the parked writer is released, the checkpoint must complete exactly once and the stored
 * payload must carry every writer's own state (compared value-for-value against what each writer
 * returned from its snapshot), proving the completion decision waited for all acknowledgements
 * instead of the first ones. Checkpointing must then continue with strictly increasing ids on both
 * writers, and cancelling the job must reach {@code CANCELED} and release the pipeline's fixed
 * slots.
 *
 * <p>Why this boundary has real regression risk: the completion decision is the {@code
 * notYetAcknowledgedTasks.isEmpty()} check in {@code PendingCheckpoint#acknowledgeTask}. If it
 * regresses to completing on the first acknowledgements, every checkpoint of a parallel pipeline
 * publishes with whatever subset of writer states happened to arrive first - data that only
 * surfaces as corrupted writer state on the next restore, with no job failure and no failed
 * checkpoint to alert anyone. Existing coverage does not reach it: every hold-snapshot E2E in this
 * module runs writer parallelism one, {@code ParallelSubtaskSavepointRestoreIT} lets all subtasks
 * acknowledge and only asserts restore output, and no test inspects {@code acknowledgedSubtasks}
 * while an acknowledgement is missing.
 */
public class ParallelPartialAckCheckpointIT {

    private static final String JOB_CONFIG_FILE =
            "partialack/stream_fake_to_partial_ack_probe_sink.conf";

    /** The job has exactly one FakeSource -&gt; test sink pipeline. */
    private static final int PIPELINE_ID = 1;

    /** Must match {@code checkpoint.interval} in the job config. */
    private static final long CHECKPOINT_INTERVAL_MS = 500L;

    /**
     * How long the writer stays parked. Several trigger periods, so the coordinator has to keep the
     * partial state stable across many scheduling decisions rather than once.
     */
    private static final long HOLD_MILLIS = 4_000L;

    private static final long POLL_INTERVAL_MILLIS = 100L;
    private static final long JOB_START_TIMEOUT_SECONDS = 120L;
    private static final long CHECKPOINT_PROGRESS_TIMEOUT_SECONDS = 60L;
    private static final long PARTIAL_ACK_TIMEOUT_SECONDS = 30L;

    /**
     * Upper bound for the cancellation wait, so a job that never reaches a terminal state fails
     * this test instead of blocking until the external CI job timeout.
     */
    private static final long TERMINAL_STATUS_TIMEOUT_SECONDS = 60L;

    @Test
    public void testPartialAcknowledgeNeverPublishesAndCompletesWithEveryWriterState()
            throws Exception {
        PartialAckProbeSink.reset();
        org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage.reset();

        String testCaseName =
                "testPartialAcknowledgeNeverPublishesAndCompletesWithEveryWriterState";
        String clusterName = "ParallelPartialAckCheckpointIT_" + testCaseName;
        String checkpointNamespace =
                System.getProperty("java.io.tmpdir")
                        + File.separator
                        + "seatunnel-checkpoint-partial-ack-"
                        + System.nanoTime()
                        + File.separator;

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        try {
            SeaTunnelConfig config = getSeaTunnelConfig(clusterName, checkpointNamespace);
            node = SeaTunnelServerStarter.createHazelcastInstance(config);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            TestUtils.getResource(JOB_CONFIG_FILE), jobConfig, config);
            ClientJobProxy jobProxy = jobExecutionEnv.execute();
            long jobId = jobProxy.getJobId();

            HazelcastInstanceImpl finalNode = node;
            SeaTunnelServer server =
                    finalNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);

            Awaitility.await()
                    .atMost(JOB_START_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, jobProxy.getJobStatus()));

            // 1. Writer 1 parks inside its first snapshot, so its task group cannot acknowledge
            //    the first checkpoint while the other two task groups already did.
            Assertions.assertTrue(
                    PartialAckProbeSink.awaitParked(JOB_START_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "the designated writer never parked inside its first snapshot");
            List<Long> parkedWriterSnapshots =
                    PartialAckProbeSink.snapshotIdsOf(PartialAckProbeSink.PARK_SUBTASK_INDEX);
            Assertions.assertEquals(
                    1,
                    parkedWriterSnapshots.size(),
                    "the parked writer must hold exactly its first snapshot, got "
                            + parkedWriterSnapshots);
            long heldCheckpointId = parkedWriterSnapshots.get(0);

            // The parked writer's acknowledgement is still missing at this point, so no
            // checkpoint may have been handed to storage yet - not even the held one.
            Assertions.assertTrue(
                    org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage.storedIds()
                            .isEmpty(),
                    "no checkpoint may be published while a writer's acknowledgement is still "
                            + "missing, stored="
                            + org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage
                                    .storedIds());

            awaitCheckpointProgress(
                    server,
                    jobId,
                    pipeline -> {
                        Assertions.assertEquals(
                                1,
                                pipeline.getInProgress().size(),
                                "the held checkpoint must be the only one in progress");
                        InProgressCheckpoint inProgress = pipeline.getInProgress().get(0);
                        Assertions.assertEquals(
                                heldCheckpointId,
                                inProgress.getCheckpointId(),
                                "the in-progress checkpoint must be the held one");
                        Assertions.assertTrue(
                                inProgress.getTotalSubtasks() > PartialAckProbeSink.PARALLELISM,
                                "the parallel pipeline must require more acknowledgements than "
                                        + "its writer parallelism (split enumerator plus one unit "
                                        + "per subtask), got "
                                        + inProgress.getTotalSubtasks());
                        Assertions.assertTrue(
                                inProgress.getAcknowledgedSubtasks()
                                        < inProgress.getTotalSubtasks(),
                                "a strictly partial acknowledgement state must be observable "
                                        + "while writer 1 is parked: total="
                                        + inProgress.getTotalSubtasks()
                                        + ", acknowledged="
                                        + inProgress.getAcknowledgedSubtasks());
                    });

            // 2. Hold the partial-ack window across several trigger periods: the checkpoint with
            //    a missing acknowledgement must never be published, failed, duplicated or turned
            //    into a restore.
            long holdDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(HOLD_MILLIS);
            int samples = 0;
            while (System.nanoTime() < holdDeadline) {
                PipelineCheckpointOverview pipeline = pipelineOverview(server, jobId);
                Assertions.assertNotNull(
                        pipeline,
                        "the checkpoint overview disappeared while an acknowledgement was held");
                Assertions.assertEquals(
                        1L,
                        pipeline.getCounts().getTriggered(),
                        "exactly one checkpoint must exist while the acknowledgement is held, "
                                + "counts="
                                + pipeline.getCounts());
                Assertions.assertEquals(
                        0L,
                        pipeline.getCounts().getCompleted(),
                        "a partially acknowledged checkpoint must not be published as completed");
                Assertions.assertEquals(
                        0L,
                        pipeline.getCounts().getFailed(),
                        "a missing acknowledgement is not a checkpoint failure");
                Assertions.assertEquals(
                        0L,
                        pipeline.getCounts().getRestored(),
                        "a partially acknowledged checkpoint must not restore the pipeline");
                Assertions.assertNull(
                        pipeline.getLatestCompleted(),
                        "no checkpoint may be recorded as completed while an acknowledgement "
                                + "is missing");
                Assertions.assertNull(
                        pipeline.getLatestFailed(),
                        "no checkpoint may be recorded as failed while an acknowledgement "
                                + "is missing");
                Assertions.assertEquals(
                        1,
                        pipeline.getInProgress().size(),
                        "the held checkpoint must stay the only in-progress checkpoint, overview="
                                + pipeline);
                InProgressCheckpoint inProgress = pipeline.getInProgress().get(0);
                Assertions.assertEquals(
                        heldCheckpointId,
                        inProgress.getCheckpointId(),
                        "the in-progress checkpoint must remain the held one");
                Assertions.assertTrue(
                        inProgress.getAcknowledgedSubtasks() < inProgress.getTotalSubtasks(),
                        "the acknowledgement state must stay strictly partial for the whole "
                                + "hold window: total="
                                + inProgress.getTotalSubtasks()
                                + ", acknowledged="
                                + inProgress.getAcknowledgedSubtasks());
                Assertions.assertEquals(
                        0,
                        org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage
                                .storedIds()
                                .size(),
                        "a checkpoint with a missing acknowledgement must never reach checkpoint "
                                + "storage, stored="
                                + org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage
                                        .storedIds());
                Assertions.assertEquals(
                        1,
                        PartialAckProbeSink.snapshotIdsOf(0).size(),
                        "writer 0 must have been asked only for the held snapshot, got "
                                + PartialAckProbeSink.snapshotIdsOf(0));
                Assertions.assertEquals(
                        1,
                        PartialAckProbeSink.snapshotIdsOf(PartialAckProbeSink.PARK_SUBTASK_INDEX)
                                .size(),
                        "the parked writer must not be asked for another snapshot while the held "
                                + "checkpoint is still in flight");
                Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus());
                samples++;
                Thread.sleep(POLL_INTERVAL_MILLIS);
            }
            Assertions.assertTrue(
                    samples >= (HOLD_MILLIS / CHECKPOINT_INTERVAL_MS) / 2,
                    "expected to sample the held acknowledgement across the hold window, got "
                            + samples
                            + " samples");

            // 3. Release the parked writer: the checkpoint completes exactly once and the
            //    persisted payload must carry every writer's own state, compared against what
            //    the writers actually returned from their snapshots.
            PartialAckProbeSink.release();
            Awaitility.await()
                    .atMost(CHECKPOINT_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        1,
                                        org.apache.seatunnel.engine.e2e.partialack
                                                .PartialAckProbeStorage.storeCount(
                                                heldCheckpointId),
                                        "the released checkpoint must be handed to storage "
                                                + "exactly once, "
                                                + "stored="
                                                + org.apache.seatunnel.engine.e2e.partialack
                                                        .PartialAckProbeStorage.storedIds());
                                Assertions.assertEquals(
                                        1,
                                        org.apache.seatunnel.engine.e2e.partialack
                                                .PartialAckProbeStorage.completedStoreCount(
                                                heldCheckpointId),
                                        "the released checkpoint must be persisted "
                                                + "successfully exactly once, completed="
                                                + org.apache.seatunnel.engine.e2e.partialack
                                                        .PartialAckProbeStorage.completedIds());
                            });
            List<PartialAckWriterState> storedStates =
                    org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorage
                            .storedWriterStates(heldCheckpointId);
            Assertions.assertEquals(
                    PartialAckProbeSink.PARALLELISM,
                    storedStates.size(),
                    "the persisted checkpoint must carry one writer state per parallel writer, "
                            + "stored="
                            + storedStates);
            for (int subtaskIndex = 0;
                    subtaskIndex < PartialAckProbeSink.PARALLELISM;
                    subtaskIndex++) {
                PartialAckWriterState reported =
                        PartialAckProbeSink.snapshotStateOf(subtaskIndex, heldCheckpointId);
                Assertions.assertNotNull(reported, "writer " + subtaskIndex + " never snapshotted");
                Assertions.assertTrue(
                        storedStates.contains(reported),
                        "the persisted checkpoint must carry writer "
                                + subtaskIndex
                                + "'s own state "
                                + reported
                                + ", stored="
                                + storedStates);
            }

            // 4. The completion must be recorded exactly once and the trigger chain must stay
            //    alive: a later checkpoint completes without any failure or restore.
            Awaitility.await()
                    .atMost(CHECKPOINT_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                PipelineCheckpointOverview pipeline =
                                        pipelineOverview(server, jobId);
                                Assertions.assertNotNull(pipeline);
                                Assertions.assertEquals(
                                        1L,
                                        completedOccurrences(pipeline, heldCheckpointId),
                                        "the released checkpoint must be recorded as completed "
                                                + "exactly once, history="
                                                + pipeline.getHistory());
                                Assertions.assertTrue(
                                        hasCompletedAfter(pipeline, heldCheckpointId),
                                        "checkpointing must continue after the held checkpoint "
                                                + "completed, history="
                                                + pipeline.getHistory());
                                Assertions.assertEquals(
                                        0L,
                                        pipeline.getCounts().getFailed(),
                                        "no checkpoint may fail during the whole scenario");
                                Assertions.assertEquals(
                                        0L,
                                        pipeline.getCounts().getRestored(),
                                        "no pipeline restore may happen during the whole scenario");
                                Assertions.assertEquals(JobStatus.RUNNING, jobProxy.getJobStatus());
                            });

            // 5. Both writers must have observed the same checkpoint sequence: every id appears
            //    exactly once per writer and the ids strictly increase.
            Awaitility.await()
                    .atMost(CHECKPOINT_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        PartialAckProbeSink.snapshotIdsOf(0).size() >= 3,
                                        "writer 0 must have observed several checkpoints after the "
                                                + "release, got "
                                                + PartialAckProbeSink.snapshotIdsOf(0));
                                Assertions.assertEquals(
                                        PartialAckProbeSink.snapshotIdsOf(0),
                                        PartialAckProbeSink.snapshotIdsOf(
                                                PartialAckProbeSink.PARK_SUBTASK_INDEX),
                                        "both writers must observe the same checkpoint id "
                                                + "sequence, writer0="
                                                + PartialAckProbeSink.snapshotIdsOf(0)
                                                + ", writer1="
                                                + PartialAckProbeSink.snapshotIdsOf(
                                                        PartialAckProbeSink.PARK_SUBTASK_INDEX));
                            });
            for (int subtaskIndex = 0;
                    subtaskIndex < PartialAckProbeSink.PARALLELISM;
                    subtaskIndex++) {
                List<Long> ids = PartialAckProbeSink.snapshotIdsOf(subtaskIndex);
                Assertions.assertEquals(
                        ids.size(),
                        new HashSet<>(ids).size(),
                        "a checkpoint id must never be snapshotted twice by writer "
                                + subtaskIndex
                                + ", got "
                                + ids);
                for (int i = 1; i < ids.size(); i++) {
                    Assertions.assertTrue(
                            ids.get(i) > ids.get(i - 1),
                            "checkpoint ids must strictly increase, got " + ids);
                }
            }

            // 6. Cancelling must reach CANCELED and release the pipeline's fixed slot ownership.
            //    The slot removal happens after the pipeline's tasks are terminal, so it is the
            //    deterministic boundary for the snapshot observation: a snapshot that was already
            //    running when the cancel arrived still lands before the slots disappear, and once
            //    the slots are gone no writer can be asked for another snapshot.
            jobProxy.cancelJob();
            awaitJobStatus(jobProxy, JobStatus.CANCELED);
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfiles =
                    finalNode.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            Awaitility.await()
                    .atMost(CHECKPOINT_PROGRESS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            ownedSlotProfiles.containsKey(
                                                    new PipelineLocation(jobId, PIPELINE_ID)),
                                            "the cancelled job must release its fixed slots"));
            int snapshotCallsAfterDrain =
                    PartialAckProbeSink.snapshotIdsOf(0).size()
                            + PartialAckProbeSink.snapshotIdsOf(
                                            PartialAckProbeSink.PARK_SUBTASK_INDEX)
                                    .size();
            Thread.sleep(TimeUnit.MILLISECONDS.toMillis(CHECKPOINT_INTERVAL_MS * 3));
            Assertions.assertEquals(
                    snapshotCallsAfterDrain,
                    PartialAckProbeSink.snapshotIdsOf(0).size()
                            + PartialAckProbeSink.snapshotIdsOf(
                                            PartialAckProbeSink.PARK_SUBTASK_INDEX)
                                    .size(),
                    "the writers must not be asked for another snapshot after the terminal "
                            + "cleanup released the pipeline's fixed slots");
        } finally {
            PartialAckProbeSink.release();
            if (engineClient != null) {
                engineClient.close();
            }
            if (node != null) {
                node.shutdown();
            }
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(
            String clusterName, String checkpointNamespace) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterName));
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        // The parallelism-two pipeline owns five task groups (split enumerator, two source reader
        // groups, two sink writer groups) on the current engine; six fixed slots leave headroom
        // and keep the fixed-slot resource model in effect.
        config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        config.getEngineConfig().getSlotServiceConfig().setSlotNum(6);

        CheckpointStorageConfig storage = new CheckpointStorageConfig();
        storage.setStorage(
                org.apache.seatunnel.engine.e2e.partialack.PartialAckProbeStorageFactory
                        .IDENTIFIER);
        storage.setMaxRetainedCheckpoints(50);
        storage.setStoragePluginConfig(Collections.singletonMap("namespace", checkpointNamespace));
        config.getEngineConfig().getCheckpointConfig().setStorage(storage);
        return config;
    }

    private static PipelineCheckpointOverview pipelineOverview(SeaTunnelServer server, long jobId) {
        CheckpointMonitorService monitorService = server.getCheckpointMonitorService();
        if (monitorService == null) {
            return null;
        }
        CheckpointOverview overview = monitorService.getOverview(jobId).orElse(null);
        return overview == null ? null : overview.getPipelines().get(PIPELINE_ID);
    }

    private static long completedOccurrences(
            PipelineCheckpointOverview pipeline, long checkpointId) {
        return pipeline.getHistory().stream()
                .filter(entry -> entry.getCheckpointInfo().getCheckpointId() == checkpointId)
                .filter(
                        entry ->
                                entry.getCheckpointInfo().getStatus() == CheckpointStatus.COMPLETED)
                .count();
    }

    private static boolean hasCompletedAfter(
            PipelineCheckpointOverview pipeline, long checkpointId) {
        return pipeline.getHistory().stream()
                .map(CheckpointHistoryEntry::getCheckpointInfo)
                .anyMatch(
                        info ->
                                info.getCheckpointId() > checkpointId
                                        && info.getStatus() == CheckpointStatus.COMPLETED);
    }

    private interface CheckpointProgressAssertion {
        void check(PipelineCheckpointOverview pipeline);
    }

    private static void awaitCheckpointProgress(
            SeaTunnelServer server, long jobId, CheckpointProgressAssertion assertion) {
        Awaitility.await()
                .atMost(PARTIAL_ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            PipelineCheckpointOverview pipeline = pipelineOverview(server, jobId);
                            Assertions.assertNotNull(
                                    pipeline, "the checkpoint overview is not published yet");
                            assertion.check(pipeline);
                        });
    }

    /**
     * Waits for the job to reach {@code expectedStatus} within a bounded time.
     *
     * <p>{@link ClientJobProxy#waitForJobComplete()} blocks on the client completion future without
     * a timeout, so a regression that leaves it unresolved would stall this test until the external
     * CI timeout instead of failing it here.
     */
    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(TERMINAL_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "the job must reach " + expectedStatus));
    }
}
