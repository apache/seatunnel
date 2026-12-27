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
import org.apache.seatunnel.engine.checkpoint.storage.constants.StorageConstants;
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
import org.apache.seatunnel.engine.e2e.snapshotdelay.SnapshotDelayProbe;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * End-to-end regression coverage for the per-pipeline contract of a Zeta stop-with-savepoint.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> A savepoint is not a single job-level
 * checkpoint: {@code CheckpointManager#triggerSavePointsAndWaitComplete} fans the request out to
 * one {@code CheckpointCoordinator} per pipeline, and every pipeline has to persist its own
 * savepoint before the job may reach {@code SAVEPOINT_DONE}. The restore side is equally
 * per-pipeline: {@code MultipleTableJobConfigParser} requires one checkpoint record per source
 * config and rejects the restore unless the record for source index {@code i} carries pipeline id
 * {@code i + 1}. A regression that stops the fan-out after the first pipeline, overwrites one
 * pipeline's savepoint with a reused id, or persists the records in the wrong pipeline order
 * therefore produces a savepoint that still looks successful ({@code SAVEPOINT_DONE}) but cannot be
 * restored at all. Because checkpoint state is deleted only for FINISHED/CANCELED jobs, the broken
 * savepoint remains the only recovery point the operator has.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT} and {@code
 * CheckpointRestoreWithStopIT} drive single-pipeline jobs; {@code SavepointBusySourceBarrierIT}
 * mentions the per-coordinator fan-out but owns exactly one pipeline; {@code
 * SavepointPreconditionRecoveryIT} races a savepoint against one pipeline's task deployment; {@code
 * CommittedMetricsIT} uses a two-pipeline job but only reads metrics and never takes a savepoint.
 * No existing test asserts that every pipeline of a multi-pipeline job ends up with its own,
 * correctly numbered savepoint, or that a restore resumes both pipelines from those records.
 *
 * <p>Kept as its own class instead of extending {@code SavepointRestoreIT}: that test starts one
 * class-scoped Testcontainers cluster and uses a single-pipeline fixture, while this contract needs
 * two independent pipelines in one job and a client-side restore of both.
 */
@Slf4j
public class MultiPipelineSavepointRestoreIT {

    private static final String CONF_FILE = "stream_fake_two_pipeline_savepoint.conf";

    /**
     * Fixture of the divergent-rate case: pipeline 1's sink holds every checkpoint barrier for 1.2s
     * while pipeline 2's holds it for 0.3s, so the two pipelines reach different checkpoint ids
     * before the savepoint.
     */
    private static final String DIVERGENT_CONF_FILE = "multi_pipeline_savepoint_divergent_ids.conf";

    private static final String JOB_NAME = "MultiPipelineSavepointRestoreIT";

    /** Record keys of the two test sinks in {@link #DIVERGENT_CONF_FILE}. */
    private static final String SLOW_PIPELINE_RECORD_KEY = "slow_pipeline";

    private static final String FAST_PIPELINE_RECORD_KEY = "fast_pipeline";

    /** Two source/sink pairs in {@link #CONF_FILE} produce pipeline ids 1 and 2. */
    private static final Set<Integer> EXPECTED_PIPELINE_IDS =
            Collections.unmodifiableSet(new TreeSet<>(Arrays.asList(1, 2)));

    private static final long CLUSTER_TIMEOUT_SECONDS = 30;
    private static final long STATE_TIMEOUT_SECONDS = 180;

    /** Upper bound for the best-effort cancellation performed during test teardown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30;

    @Test
    public void testSavepointIsPersistedPerPipelineAndRestoredForBothPipelines() throws Exception {
        String testClusterName = "MultiPipelineSavepointRestoreIT_" + System.currentTimeMillis();
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy restoredJob = null;

        SeaTunnelConfig clusterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        clusterConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant for this client-side contract and would only contend
        // for the fixed port with other test classes.
        clusterConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            node2 = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            awaitClusterSize(node1, 2);

            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.createJobClient();
            String confPath = TestUtils.getResource(CONF_FILE);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME);
            ClientJobProxy originalJob =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, clusterConfig)
                            .execute();
            long jobId = originalJob.getJobId();
            awaitJobStatus(originalJob, JobStatus.RUNNING);

            // Both pipelines must have completed an ordinary checkpoint first. This proves the
            // checkpoint scheduler is live for the whole job, so a later missing savepoint cannot
            // be explained by a pipeline that never checkpointed at all.
            Map<Integer, JobPipelineCheckpointData> periodicBeforeSavepoint =
                    awaitCheckpoints(
                            jobClient,
                            jobId,
                            RestoreMode.CHECKPOINT,
                            Collections.emptyMap(),
                            CheckpointType.CHECKPOINT_TYPE,
                            "periodic checkpoints before savepoint");

            // The client call blocks until the savepoint resolves. Run it on a worker so a stuck
            // DOING_SAVEPOINT transition surfaces as a bounded failure instead of hanging the
            // suite.
            awaitSavepoint(engineClient, jobId);
            awaitJobStatus(originalJob, JobStatus.SAVEPOINT_DONE);

            // Core assertion of the fan-out: one savepoint per pipeline, each newer than that
            // pipeline's last periodic checkpoint. A regression that reuses an id or persists only
            // the first pipeline's state fails here.
            Map<Integer, JobPipelineCheckpointData> savepoints =
                    awaitCheckpoints(
                            jobClient,
                            jobId,
                            RestoreMode.SAVEPOINT,
                            toCheckpointIds(periodicBeforeSavepoint),
                            CheckpointType.SAVEPOINT_TYPE,
                            "savepoints after stop-with-savepoint");

            JobConfig restoreJobConfig = new JobConfig();
            restoreJobConfig.setName(JOB_NAME + "_restore");
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    confPath, restoreJobConfig, clusterConfig, jobId)
                            .execute();
            Assertions.assertEquals(
                    jobId,
                    restoredJob.getJobId(),
                    "A savepoint restore must keep the source job id");
            awaitJobStatus(restoredJob, JobStatus.RUNNING);

            // Both restored pipelines have to continue their own checkpoint id sequence after the
            // savepoint id. If one pipeline was restored without its savepoint state, it either
            // never checkpoints again or restarts from id 1 and the assertion below catches it.
            awaitCheckpoints(
                    jobClient,
                    jobId,
                    RestoreMode.CHECKPOINT,
                    toCheckpointIds(savepoints),
                    CheckpointType.CHECKPOINT_TYPE,
                    "periodic checkpoints after restore");

            // The savepoints are the only durable recovery point of this job. New periodic
            // checkpoints must not overwrite or delete them, otherwise a second restore could not
            // use the documented latest savepoint.
            assertSavepointsPreserved(jobClient, jobId, savepoints);

            engineClient.cancelJob(jobId);
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
            restoredJob = null;
        } finally {
            // Best-effort cancellation must not be able to consume the workflow timeout: a
            // lifecycle regression that also blocks cancellation would otherwise keep the client
            // and both embedded nodes alive. The wait is bounded and every later step runs from a
            // nested finally so an earlier teardown failure cannot skip it.
            try {
                cancelRestoredJobQuietly(restoredJob);
            } finally {
                try {
                    if (engineClient != null) {
                        engineClient.close();
                    }
                } finally {
                    try {
                        if (node1 != null) {
                            node1.shutdown();
                        }
                    } finally {
                        if (node2 != null) {
                            node2.shutdown();
                        }
                    }
                }
            }
        }
    }

    /**
     * Guards the sharper multi-pipeline case in which the pipelines do not checkpoint in lockstep.
     *
     * <p>{@link #testSavepointIsPersistedPerPipelineAndRestoredForBothPipelines()} proves that both
     * pipelines get a savepoint and continue past it, but both pipelines run at the same checkpoint
     * cadence there, so their ids stay aligned and a job-wide id counter would still satisfy the
     * "greater than the savepoint" assertion. Here the first pipeline's test sink holds every
     * barrier for {@code 1200ms} and the second for {@code 300ms}, so the pipelines provably reach
     * different checkpoint ids before the savepoint. The restored pipeline must then continue from
     * <b>its own</b> savepoint id {@code + 1}; a job-wide counter, a job-wide savepoint selection
     * or the sibling's id would produce a different first id while still leaving the job RUNNING
     * and checkpointing.
     *
     * <p>The first post-restore id of each pipeline is read from {@link SnapshotDelayProbe} in a
     * fresh observation generation started after the original job stopped, so the assertion sees
     * the actual first barrier of the restored pipeline without any saved-id filter. The engine's
     * client checkpoint-history protocol cannot serve the query on current {@code dev} (issue
     * #13504), and sampling the latest completed id could already have advanced by one.
     *
     * @param checkpointNamespace test-owned checkpoint storage namespace, removed after both nodes
     *     stopped so the retained savepoints of this run do not outlive the test
     */
    @Test
    public void testDivergentCheckpointIdsKeepPerPipelineCountersOnRestore(
            @TempDir Path checkpointNamespace) throws Exception {
        SnapshotDelayProbe.reset();
        String testClusterName =
                "MultiPipelineSavepointRestoreIT_divergent_" + System.currentTimeMillis();
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy restoredJob = null;

        SeaTunnelConfig clusterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        clusterConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        clusterConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        clusterConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        clusterConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(8);
        // The test polls stored checkpoints while both pipelines keep checkpointing; keep retention
        // far above what this run can produce so a retention delete cannot race the listing.
        clusterConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setMaxRetainedCheckpoints(500);
        // This job retains its savepoints after the final cancel, so keep them in a namespace owned
        // by this test instead of the shared default location.
        clusterConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put(StorageConstants.STORAGE_NAME_SPACE, checkpointNamespace.toString());

        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            node2 = SeaTunnelServerStarter.createHazelcastInstance(clusterConfig);
            awaitClusterSize(node1, 2);

            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig);
            JobClient jobClient = engineClient.getJobClient();
            String confPath = TestUtils.getResource(DIVERGENT_CONF_FILE);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(JOB_NAME + "_divergent");
            ClientJobProxy originalJob =
                    engineClient
                            .createExecutionContext(confPath, jobConfig, clusterConfig)
                            .execute();
            long jobId = originalJob.getJobId();
            awaitJobStatus(originalJob, JobStatus.RUNNING);

            Map<Integer, Long> latestIdsBeforeSavepoint =
                    awaitDivergentCheckpointIds(jobClient, jobId);
            log.info(
                    "Job {}: divergent checkpoint ids before the savepoint: {}",
                    jobId,
                    latestIdsBeforeSavepoint);

            awaitSavepoint(engineClient, jobId);
            awaitJobStatus(originalJob, JobStatus.SAVEPOINT_DONE);

            Map<Integer, JobPipelineCheckpointData> savepoints =
                    awaitCheckpoints(
                            jobClient,
                            jobId,
                            RestoreMode.SAVEPOINT,
                            latestIdsBeforeSavepoint,
                            CheckpointType.SAVEPOINT_TYPE,
                            "savepoints after the divergent stop-with-savepoint");
            Map<Integer, Long> savepointIds = toCheckpointIds(savepoints);

            long slowSavepointId = savepointIds.get(1);
            long fastSavepointId = savepointIds.get(2);
            Assertions.assertTrue(
                    fastSavepointId - slowSavepointId >= 2,
                    "The fixture must make the pipelines save at clearly different ids, but"
                            + " pipeline 1 saved at "
                            + slowSavepointId
                            + " and pipeline 2 at "
                            + fastSavepointId);
            Assertions.assertTrue(
                    SnapshotDelayProbe.ids(SLOW_PIPELINE_RECORD_KEY).contains(slowSavepointId),
                    "The slow pipeline's sink never received its savepoint barrier "
                            + slowSavepointId
                            + "; recorded ids: "
                            + SnapshotDelayProbe.ids(SLOW_PIPELINE_RECORD_KEY));
            Assertions.assertTrue(
                    SnapshotDelayProbe.ids(FAST_PIPELINE_RECORD_KEY).contains(fastSavepointId),
                    "The fast pipeline's sink never received its savepoint barrier "
                            + fastSavepointId
                            + "; recorded ids: "
                            + SnapshotDelayProbe.ids(FAST_PIPELINE_RECORD_KEY));

            // Every savepoint assertion above belongs to the original generation, whose sinks have
            // stopped now. Start a fresh observation generation, so the restore check below sees
            // the actual first barrier of each restored pipeline instead of a first id filtered by
            // the saved id. Negative controls prove that oracle rejects both a counter shared at
            // the job-wide maximum and one shared at the job-wide minimum (a reset).
            assertOracleRejectsSharedCounterRegressions(slowSavepointId, fastSavepointId);
            SnapshotDelayProbe.beginGeneration();

            JobConfig restoreJobConfig = new JobConfig();
            restoreJobConfig.setName(JOB_NAME + "_divergent_restore");
            restoredJob =
                    engineClient
                            .restoreExecutionContext(
                                    confPath, restoreJobConfig, clusterConfig, jobId)
                            .execute();
            Assertions.assertEquals(jobId, restoredJob.getJobId());
            awaitJobStatus(restoredJob, JobStatus.RUNNING);

            // Wait until both pipelines completed a checkpoint above their own savepoint, so both
            // restored sinks provably received at least one barrier.
            awaitCheckpoints(
                    jobClient,
                    jobId,
                    RestoreMode.CHECKPOINT,
                    savepointIds,
                    CheckpointType.CHECKPOINT_TYPE,
                    "periodic checkpoints after the divergent restore");
            long slowFirstAfterRestore = firstBarrierOfRestoredGeneration(SLOW_PIPELINE_RECORD_KEY);
            long fastFirstAfterRestore = firstBarrierOfRestoredGeneration(FAST_PIPELINE_RECORD_KEY);
            log.info(
                    "Job {}: first checkpoint ids after the restore, slow={}, fast={}",
                    jobId,
                    slowFirstAfterRestore,
                    fastFirstAfterRestore);

            assertRestoredBarriersContinueOwnSavepoint(
                    slowSavepointId, fastSavepointId, slowFirstAfterRestore, fastFirstAfterRestore);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    restoredJob.getJobStatus(),
                    "The restored multi-pipeline job must stay RUNNING while both pipelines checkpoint");

            engineClient.cancelJob(jobId);
            awaitJobStatus(restoredJob, JobStatus.CANCELED);
            restoredJob = null;
        } finally {
            try {
                cancelRestoredJobQuietly(restoredJob);
            } finally {
                try {
                    if (engineClient != null) {
                        engineClient.close();
                    }
                } finally {
                    try {
                        if (node1 != null) {
                            node1.shutdown();
                        }
                    } finally {
                        try {
                            if (node2 != null) {
                                node2.shutdown();
                            }
                        } finally {
                            // Both sinks stopped with the nodes, so the static probe no longer
                            // belongs to this test run. The retained savepoints live in the
                            // test-owned namespace, which JUnit removes after this method returns.
                            SnapshotDelayProbe.reset();
                        }
                    }
                }
            }
        }
    }

    /**
     * Waits until both pipelines have completed checkpoints and their latest ids differ by at least
     * three, which makes the per-pipeline savepoint binding observable.
     */
    private static Map<Integer, Long> awaitDivergentCheckpointIds(JobClient jobClient, long jobId) {
        AtomicReference<Map<Integer, Long>> observed = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Map<Integer, Long> ids =
                                    toCheckpointIds(
                                            indexByPipeline(
                                                    jobClient.getCheckpointData(
                                                            jobId, RestoreMode.CHECKPOINT)));
                            Assertions.assertEquals(
                                    EXPECTED_PIPELINE_IDS,
                                    ids.keySet(),
                                    "Both pipelines must have a completed checkpoint before the"
                                            + " savepoint, got "
                                            + ids);
                            long slowId = ids.get(1);
                            long fastId = ids.get(2);
                            Assertions.assertTrue(
                                    slowId >= 2,
                                    "The slow pipeline must have completed at least two"
                                            + " checkpoints, got "
                                            + slowId);
                            Assertions.assertTrue(
                                    fastId - slowId >= 3,
                                    "The fast pipeline must be clearly ahead of the slow one, got"
                                            + " slow="
                                            + slowId
                                            + ", fast="
                                            + fastId);
                            observed.set(ids);
                        });
        return observed.get();
    }

    /**
     * First checkpoint barrier recorded by the sink bound to {@code recordKey} after {@link
     * SnapshotDelayProbe#beginGeneration()}, i.e. the first barrier of the restored generation.
     *
     * <p>No saved-id threshold is applied on purpose: a filtered lookup would drop every id at or
     * below the threshold, so a counter restored too low - or restored from the job-wide minimum -
     * would look correct once the pipeline caught up past the threshold.
     */
    private static long firstBarrierOfRestoredGeneration(String recordKey) {
        Long first = SnapshotDelayProbe.firstInGeneration(recordKey);
        Assertions.assertNotNull(
                first,
                "Pipeline sink "
                        + recordKey
                        + " received no barrier in the restored generation"
                        + "; recorded ids: "
                        + SnapshotDelayProbe.ids(recordKey));
        return first;
    }

    /**
     * Asserts that each restored pipeline's first barrier continues that pipeline's own checkpoint
     * sequence right after its own savepoint id.
     */
    private static void assertRestoredBarriersContinueOwnSavepoint(
            long slowSavepointId,
            long fastSavepointId,
            long slowFirstAfterRestore,
            long fastFirstAfterRestore) {
        Assertions.assertEquals(
                slowSavepointId + 1,
                slowFirstAfterRestore,
                "The slow pipeline must continue its own checkpoint-id sequence from its savepoint ("
                        + slowSavepointId
                        + "), not from the sibling's savepoint ("
                        + fastSavepointId
                        + ") or from a job-wide counter");
        Assertions.assertEquals(
                fastSavepointId + 1,
                fastFirstAfterRestore,
                "The fast pipeline must continue its own checkpoint-id sequence from its savepoint ("
                        + fastSavepointId
                        + ")");
        Assertions.assertTrue(
                slowFirstAfterRestore < fastSavepointId,
                "The slow pipeline's first restored checkpoint id "
                        + slowFirstAfterRestore
                        + " must still be lower than the sibling's savepoint id "
                        + fastSavepointId
                        + ": a job-wide counter would have moved it past the sibling");
    }

    /**
     * Negative control of {@link #assertRestoredBarriersContinueOwnSavepoint}: both counter
     * regressions a wrong restore can produce must be rejected by that oracle.
     *
     * <p>Shared maximum: both restored pipelines start from the job-wide highest savepoint id, so
     * both first ids are {@code max + 1}. Shared minimum/reset: both restored pipelines start from
     * the job-wide lowest savepoint id, so both first ids are {@code min + 1}; the faster pipeline
     * is then below its own savepoint although the job keeps checkpointing and later ids exceed
     * that savepoint, which is exactly the case a saved-id-filtered observation would hide.
     */
    private static void assertOracleRejectsSharedCounterRegressions(
            long slowSavepointId, long fastSavepointId) {
        long sharedMaximumFirstId = Math.max(slowSavepointId, fastSavepointId) + 1;
        Assertions.assertThrows(
                AssertionError.class,
                () ->
                        assertRestoredBarriersContinueOwnSavepoint(
                                slowSavepointId,
                                fastSavepointId,
                                sharedMaximumFirstId,
                                sharedMaximumFirstId),
                "A counter shared at the job-wide maximum savepoint id must be rejected");
        long sharedMinimumFirstId = Math.min(slowSavepointId, fastSavepointId) + 1;
        Assertions.assertThrows(
                AssertionError.class,
                () ->
                        assertRestoredBarriersContinueOwnSavepoint(
                                slowSavepointId,
                                fastSavepointId,
                                sharedMinimumFirstId,
                                sharedMinimumFirstId),
                "A counter shared at the job-wide minimum savepoint id (a reset) must be rejected");
    }

    /**
     * Cancels the restored job from a test-owned executor with a bounded wait.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins its remote future without a test-controlled
     * timeout. Running it on a daemon worker keeps a lifecycle regression from turning teardown
     * into an unbounded hang and lets the caller reach the client/node shutdown in its nested
     * finally blocks.
     *
     * @param restoredJob job to cancel; {@code null} after an already completed cancellation
     */
    private static void cancelRestoredJobQuietly(ClientJobProxy restoredJob) {
        if (restoredJob == null) {
            return;
        }
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "multi-pipeline-restore-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<?> cancel = cancelExecutor.submit(restoredJob::cancelJob);
            cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            log.warn(
                    "Cancelling restored job {} did not acknowledge within {}s; continuing"
                            + " teardown",
                    restoredJob.getJobId(),
                    CANCEL_TIMEOUT_SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.warn(
                    "Interrupted while cancelling restored job {} during teardown",
                    restoredJob.getJobId(),
                    interrupted);
        } catch (Throwable cancelFailure) {
            log.warn(
                    "Could not cancel restored job {} during teardown",
                    restoredJob.getJobId(),
                    cancelFailure);
        } finally {
            // The remote join is not interruptible through Future.cancel alone, so the executor is
            // daemon-backed and abandoned after this bounded wait.
            cancelExecutor.shutdownNow();
        }
    }

    private static void awaitSavepoint(SeaTunnelClient engineClient, long jobId)
            throws InterruptedException, ExecutionException {
        CompletableFuture<Void> savepoint =
                CompletableFuture.runAsync(() -> engineClient.savePointJob(jobId));
        try {
            savepoint.get(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Stop-with-savepoint for job "
                            + jobId
                            + " did not complete within "
                            + STATE_TIMEOUT_SECONDS
                            + "s",
                    e);
        }
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize, node.getCluster().getMembers().size()));
    }

    private static void awaitJobStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobProxy.getJobStatus(),
                                        "Unexpected job status for job " + jobProxy.getJobId()));
    }

    /**
     * Waits until every expected pipeline has a checkpoint of {@code expectedType} whose id is
     * greater than the pipeline's entry in {@code minExclusiveIdByPipeline}, and returns the latest
     * such checkpoint per pipeline.
     */
    private static Map<Integer, JobPipelineCheckpointData> awaitCheckpoints(
            JobClient jobClient,
            long jobId,
            RestoreMode restoreMode,
            Map<Integer, Long> minExclusiveIdByPipeline,
            CheckpointType expectedType,
            String description) {
        AtomicReference<Map<Integer, JobPipelineCheckpointData>> latest = new AtomicReference<>();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Map<Integer, JobPipelineCheckpointData> byPipeline =
                                    indexByPipeline(
                                            jobClient.getCheckpointData(jobId, restoreMode));
                            Assertions.assertEquals(
                                    EXPECTED_PIPELINE_IDS,
                                    byPipeline.keySet(),
                                    "Expected one "
                                            + description
                                            + " per pipeline for job "
                                            + jobId
                                            + ", but got "
                                            + byPipeline.values());
                            for (int pipelineId : EXPECTED_PIPELINE_IDS) {
                                JobPipelineCheckpointData checkpoint = byPipeline.get(pipelineId);
                                long minExclusiveId =
                                        minExclusiveIdByPipeline.getOrDefault(pipelineId, 0L);
                                Assertions.assertEquals(
                                        expectedType,
                                        checkpoint.getCheckpointType(),
                                        "Unexpected checkpoint type for "
                                                + description
                                                + " of pipeline "
                                                + pipelineId
                                                + ": "
                                                + checkpoint);
                                Assertions.assertTrue(
                                        checkpoint.getCheckpointId() > minExclusiveId,
                                        "Waiting for a "
                                                + description
                                                + " above id "
                                                + minExclusiveId
                                                + " for pipeline "
                                                + pipelineId
                                                + ", but the latest is "
                                                + checkpoint.getCheckpointId());
                            }
                            latest.set(byPipeline);
                        });
        return latest.get();
    }

    private static void assertSavepointsPreserved(
            JobClient jobClient,
            long jobId,
            Map<Integer, JobPipelineCheckpointData> expectedSavepoints) {
        Map<Integer, JobPipelineCheckpointData> currentSavepoints =
                indexByPipeline(jobClient.getCheckpointData(jobId, RestoreMode.SAVEPOINT));
        Assertions.assertEquals(
                EXPECTED_PIPELINE_IDS,
                currentSavepoints.keySet(),
                "Every pipeline's savepoint must stay selectable after restore: "
                        + currentSavepoints.values());
        for (int pipelineId : EXPECTED_PIPELINE_IDS) {
            Assertions.assertEquals(
                    expectedSavepoints.get(pipelineId).getCheckpointId(),
                    currentSavepoints.get(pipelineId).getCheckpointId(),
                    "The restored pipeline "
                            + pipelineId
                            + " must not overwrite its savepoint checkpoint id");
        }
    }

    private static Map<Integer, JobPipelineCheckpointData> indexByPipeline(
            List<JobPipelineCheckpointData> checkpoints) {
        return checkpoints.stream()
                .collect(
                        Collectors.toMap(
                                JobPipelineCheckpointData::getPipelineId,
                                Function.identity(),
                                (left, right) ->
                                        left.getCheckpointId() >= right.getCheckpointId()
                                                ? left
                                                : right,
                                HashMap::new));
    }

    private static Map<Integer, Long> toCheckpointIds(
            Map<Integer, JobPipelineCheckpointData> checkpoints) {
        return checkpoints.entrySet().stream()
                .collect(
                        Collectors.toMap(
                                Map.Entry::getKey,
                                entry -> entry.getValue().getCheckpointId(),
                                (left, right) -> Math.max(left, right),
                                HashMap::new));
    }
}
