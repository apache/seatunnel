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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.workerrestart.FinalCheckpointCloseHoldGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.ImmutablePair;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

/**
 * Guards the engine contract for a BATCH job whose final {@code COMPLETED_POINT_TYPE} checkpoint
 * already completed, but whose last task has not reported FINISHED yet, when the active master is
 * lost.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The final checkpoint is the only
 * durable proof that the whole batch was processed: the master completes it, then notifies the
 * tasks through {@code CheckpointFinishedOperation}, then the tasks close their writers and report
 * FINISHED, and only then does the pipeline turn FINISHED. A master that dies inside that window is
 * replaced by a master that rebuilds the {@code JobMaster} from the running-job state map and its
 * {@code CheckpointManager} from checkpoint storage instead of memory. The new master cannot read
 * the completion back from the checkpoint it loads, because a {@code COMPLETED_POINT_TYPE}
 * checkpoint is not written to checkpoint storage and the ready-to-close handshake that triggered
 * it was consumed by that same checkpoint. The coordinator's own status entry in the running-job
 * state map is the only other durable signal, so a coordinator that recreates itself as RUNNING
 * leaves {@code SubPlan#getPipelineEndState()} blocked forever in {@code
 * CheckpointManager#waitCheckpointCoordinatorComplete(pipelineId).join()}: every task of the
 * pipeline turns FINISHED while the pipeline and the job stay RUNNING (issue #13808). Re-triggering
 * the final checkpoint instead is not an alternative either - the barrier reaches tasks that are
 * already closing and cannot acknowledge it - and replaying the batch to recover duplicates rows in
 * the sink.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * SplitClusterWorkerRestartAfterFinalCheckpointIT} holds the same window open, but it loses a
 * <em>worker</em> while the active master and its in-memory {@code latestCompletedCheckpoint}
 * survive, so the restore reads the final checkpoint from the coordinator's memory. {@code
 * CheckpointCoordinatorFailoverIT} switches the master while a periodic checkpoint is in flight.
 * The savepoint failover tests cover a savepoint barrier that has not completed. No test loses the
 * active master after the final checkpoint completed and before the tasks finished, which is the
 * only case where the new master has to rebuild that fact from storage.
 *
 * <p><b>What survives the failover.</b> Three different records have to be kept apart: checkpoint
 * storage holds the periodic checkpoints, the checkpoint overview (monitor service) reports the
 * latest completed checkpoint for the user, and the running-job state map holds the coordinator's
 * terminal status. A {@code COMPLETED_POINT_TYPE} checkpoint is not written to checkpoint storage,
 * so a replacing master can only rebuild that completion from the overview and, above all, from the
 * persisted terminal status. This test therefore waits for that persisted status before it loses
 * the active master, and it does not cover the shorter interval between the delivered worker
 * notifications and the status write, which would need a resumable finalization state and safe
 * notification replay at the coordinator/worker boundary.
 *
 * <p><b>How the contract is pinned.</b> The job writes into {@link
 * org.apache.seatunnel.engine.e2e.workerrestart.FinalCheckpointCloseHoldSink}, whose writer parks
 * inside {@code close()} on {@link FinalCheckpointCloseHoldGate}; a task only closes its writer
 * after the final checkpoint was completed and notified, so the parked writer freezes the pipeline
 * exactly inside the window. While the writer is held the test verifies, on the active master, that
 * the coordinator reports a completed final checkpoint and that the held task is the only task
 * still RUNNING, then shuts that master down. The surviving master must recover the job, and after
 * the writer is released the job must reach FINISHED with every source row written exactly once: no
 * replayed batch, no duplicated row, no stuck RUNNING job. Exactly-once is asserted on the identity
 * of the committed rows, not on their count, because a lost row and a replayed row would cancel out
 * in a count.
 */
@Slf4j
public class FinalCheckpointMasterFailoverIT {

    /** Name of the test resource template rendered into the actual job config file. */
    private static final String TEST_TEMPLATE_FILE_NAME =
            "batch_fake_to_close_hold_sink_checkpoint_enabled_template.conf";

    /** Placeholder key in the template that is substituted with the per-run hold key. */
    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";

    /** Placeholder key in the template that is substituted with the sink output directory. */
    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";

    /** Placeholder key in the template that is substituted with the per-parallelism row count. */
    private static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";

    /** Placeholder key in the template that is substituted with the total row count. */
    private static final String DYNAMIC_TEST_ROW_NUM_TOTAL = "dynamic_test_row_num_total";

    /** Placeholder key in the template that is substituted with the parallelism. */
    private static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    /** Enough rows to make an accidental replay visible, small enough to finish in seconds. */
    private static final long TEST_ROW_NUMBER_PER_PARALLELISM = 2_000L;

    /**
     * One chained source-and-sink task keeps "exactly one task is still RUNNING after the final
     * checkpoint" simple to verify.
     */
    private static final int TEST_PARALLELISM = 1;

    /** Upper bound to wait for the 2-master/1-worker cluster to form. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;

    /** Upper bound to wait for the submitted job to reach RUNNING. */
    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 60L;

    /**
     * Upper bound to wait for final-checkpoint-completed-but-writer-still-held; generous because
     * the hold sink must first consume every row and the final checkpoint must be completed.
     */
    private static final long WINDOW_TIMEOUT_MINUTES = 3L;

    /**
     * Upper bound to wait for the surviving master to recover the job after the old one is gone.
     */
    private static final long RECOVERY_TIMEOUT_SECONDS = 120L;

    /** Upper bound to wait for the recovered job to reach a terminal status. */
    private static final long JOB_COMPLETE_TIMEOUT_MINUTES = 1L;

    @Test
    public void testMasterFailoverAfterFinalCheckpointKeepsExactlyOnceOutput() throws Exception {
        String testCaseName = "testMasterFailoverAfterFinalCheckpointKeepsExactlyOnceOutput";
        String testClusterName = "FinalCheckpointMasterFailoverIT_" + testCaseName;
        String holdKey = testCaseName + "_" + System.nanoTime();
        long expectedRows = TEST_ROW_NUMBER_PER_PARALLELISM * TEST_PARALLELISM;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        FinalCheckpointCloseHoldGate.arm(holdKey);
        try {
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode1, 3);

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            holdKey,
                            TEST_ROW_NUMBER_PER_PARALLELISM,
                            TEST_PARALLELISM);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(),
                            jobConfig,
                            getSeaTunnelConfig(testClusterName));
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            HazelcastInstanceImpl activeMaster = awaitActiveMaster(masterNode1, masterNode2);
            JobMaster jobMaster = awaitRunningJobMaster(activeMaster, jobId);
            List<SubPlan> pipelines = jobMaster.getPhysicalPlan().getPipelineList();
            Assertions.assertEquals(1, pipelines.size(), "The test job must have one pipeline");
            SubPlan pipeline = pipelines.get(0);
            CheckpointCoordinator coordinator =
                    jobMaster
                            .getCheckpointManager()
                            .getCheckpointCoordinator(pipeline.getPipelineId());

            // Window open: the final checkpoint was completed by the master, the sink writer is
            // parked inside close(), and the held sink task is the only task still RUNNING. This
            // is exactly the interval in which the master must be able to hand the job over.
            Awaitility.await()
                    .atMost(WINDOW_TIMEOUT_MINUTES, TimeUnit.MINUTES)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        coordinator.isCompleted(),
                                        "The final checkpoint has not been completed on the master"
                                                + " yet");
                                Assertions.assertEquals(
                                        1,
                                        FinalCheckpointCloseHoldGate.holdingWriters(holdKey),
                                        "The sink writer is not parked inside close() yet");
                                Assertions.assertEquals(
                                        1,
                                        runningVertices(pipeline).size(),
                                        "Exactly one task must still be RUNNING after the final"
                                                + " checkpoint");
                            });
            Assertions.assertEquals(
                    PipelineStatus.RUNNING,
                    pipeline.getPipelineState(),
                    "The held task must keep the pipeline in RUNNING");
            CheckpointOverview overviewBeforeFailover = checkpointOverview(activeMaster, jobId);
            Assertions.assertNotNull(
                    overviewBeforeFailover,
                    "The final checkpoint must be visible through the checkpoint overview");
            Assertions.assertTrue(
                    overviewBeforeFailover.getPipelines().values().stream()
                            .anyMatch(
                                    pipelineOverview ->
                                            pipelineOverview.getLatestCompleted() != null),
                    "The checkpoint overview must report the completed final checkpoint");
            // The coordinator first records the completion in memory and notifies the tasks, and
            // only then persists the terminal status in the running-job state map. The takeover
            // branch reads that persisted entry, so the window the failover test claims to cover
            // only starts once the entry exists. The interval between the delivered notifications
            // and the persisted status is not covered here: closing it needs a resumable
            // finalization state and safe notification replay at the coordinator/worker boundary.
            String checkpointStateKey =
                    "checkpoint_state_" + jobId + "_" + pipeline.getPipelineId();
            Awaitility.await()
                    .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            CheckpointCoordinatorStatus.FINISHED,
                                            jobMaster
                                                    .getRunningJobStateIMap()
                                                    .get(checkpointStateKey),
                                            "The terminal checkpoint status has to be persisted"
                                                    + " before the master can be lost, because"
                                                    + " the takeover branch reads it back"));

            // WARN on purpose: the module's test logging keeps the root logger at WARN.
            log.warn(
                    "Window open for job {}: the final checkpoint completed, sink writer held on {},"
                            + " one task RUNNING on {}",
                    jobId,
                    holdKey,
                    runningVertices(pipeline).get(0).getCurrentExecutionAddress());

            HazelcastInstanceImpl survivingMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;

            log.warn(
                    "=====================shutdown active master while the sink writer is held in close()=====================");
            activeMaster.shutdown();
            if (activeMaster == masterNode1) {
                masterNode1 = null;
            } else {
                masterNode2 = null;
            }

            // The surviving master must take over and rebuild the job from the running-job state
            // map, including its checkpoint manager, while the held task is still un-finished.
            HazelcastInstanceImpl recoveredMaster =
                    awaitActiveMaster(RECOVERY_TIMEOUT_SECONDS, survivingMaster);
            JobMaster recoveredJobMaster =
                    awaitRecoveredJobMaster(
                            recoveredMaster, jobId, JOB_COMPLETE_TIMEOUT_MINUTES * 60L);
            Assertions.assertNotNull(
                    recoveredJobMaster.getCheckpointManager(),
                    "The recovered job master must rebuild its checkpoint manager");
            Assertions.assertFalse(
                    recoveredJobMaster.getPhysicalPlan().getJobStatus().isEndState(),
                    "The recovered job must not fail or finish while its last task is still held: "
                            + recoveredJobMaster.getPhysicalPlan().getJobStatus());

            // Only now let the parked writer go. From here the recovered master has to drive the
            // already-closed-out pipeline to FINISHED without replaying the batch.
            FinalCheckpointCloseHoldGate.release(holdKey);

            try {
                Awaitility.await()
                        .atMost(JOB_COMPLETE_TIMEOUT_MINUTES, TimeUnit.MINUTES)
                        .pollInterval(500, TimeUnit.MILLISECONDS)
                        .ignoreExceptions()
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.FINISHED,
                                                clientJobProxy.getJobStatus(),
                                                "The job must finish after the master failover"
                                                        + " instead of staying RUNNING, failing or"
                                                        + " restarting"));
            } catch (ConditionTimeoutException e) {
                dumpRecoveredJobState(recoveredMaster, jobId);
                throw e;
            }

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            getSeaTunnelServer(recoveredMaster)
                                                    .getCoordinatorService()
                                                    .getJobMaster(jobId),
                                            "The finished job's master must be released"));

            assertEveryRowIdWrittenExactlyOnce(testResources.getLeft(), expectedRows);
        } finally {
            FinalCheckpointCloseHoldGate.clear(holdKey);

            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable e) {
                    // The cluster members still have to be torn down even when the client close
                    // fails, otherwise a hung close leaks the whole test cluster.
                    log.warn("Closing the engine client failed", e);
                }
            }
            shutdownQuietly(masterNode1);
            shutdownQuietly(masterNode2);
            shutdownQuietly(workerNode);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /**
     * Asserts that every source row reached the sink exactly once.
     *
     * <p>A line count alone cannot prove it: a lost row and a replayed row cancel out. The bounded
     * {@code CheckpointableSequenceSource} emits the known offsets {@code 0..expectedRows-1}, so
     * the assertion compares the full set of committed identities with that known input. A
     * collision in a random generator can no longer fail a healthy run, and an attempt that
     * regenerates different ids can no longer hide a missing row behind a replayed one.
     */
    private static void assertEveryRowIdWrittenExactlyOnce(String outputDir, long expectedRows)
            throws IOException {
        List<String> ids = readCommittedIds(outputDir);
        Assertions.assertEquals(
                expectedRows,
                ids.size(),
                "Every source row must be written exactly once: a replayed batch adds rows, a lost"
                        + " final checkpoint drops them");
        Set<String> distinctIds = new HashSet<>(ids);
        Set<String> expectedIds = new HashSet<>();
        for (long offset = 0; offset < expectedRows; offset++) {
            expectedIds.add(String.valueOf(offset));
        }
        Set<String> missing = new HashSet<>(expectedIds);
        missing.removeAll(distinctIds);
        Set<String> unexpected = new HashSet<>(distinctIds);
        unexpected.removeAll(expectedIds);
        Assertions.assertTrue(
                missing.isEmpty() && unexpected.isEmpty(),
                "The committed identities must be exactly the source offsets 0.."
                        + (expectedRows - 1)
                        + "; missing="
                        + missing
                        + ", unexpected="
                        + unexpected);
    }

    /** Reads the first column of every committed sink line. */
    private static List<String> readCommittedIds(String outputDir) throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> files = Files.list(Paths.get(outputDir))) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
                    if (!line.isEmpty()) {
                        ids.add(line.split("\t", 2)[0]);
                    }
                }
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
        return ids;
    }

    /**
     * Creates the job config from the template and clears the sink output directory.
     *
     * @return pair of sink output directory and job config file path
     */
    private static ImmutablePair<String, String> createTestResources(
            @NonNull String testCaseName, @NonNull String holdKey, long rowNumber, int parallelism)
            throws IOException {
        checkArgument(rowNumber > 0, "rowNumber must greater than 0");
        checkArgument(parallelism > 0, "parallelism must greater than 0");

        String targetDir = "/tmp/hive/warehouse/" + testCaseName;
        targetDir = targetDir.replace("/", File.separator);
        FileUtils.createNewDir(targetDir);

        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_HOLD_KEY, holdKey);
        valueMap.put(DYNAMIC_OUTPUT_PATH, targetDir);
        valueMap.put(DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM, String.valueOf(rowNumber));
        valueMap.put(DYNAMIC_TEST_ROW_NUM_TOTAL, String.valueOf(rowNumber * parallelism));
        valueMap.put(DYNAMIC_TEST_PARALLELISM, String.valueOf(parallelism));

        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                TEST_TEMPLATE_FILE_NAME, valueMap, targetConfigFilePath);
        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedMembers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedMembers, node.getCluster().getMembers().size()));
    }

    private static SeaTunnelServer getSeaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Tells whether the given node runs an active coordinator service.
     *
     * <p>{@code SeaTunnelServer#getCoordinatorService()} throws while a master is still electing
     * and rebuilding its coordinator, so the poll must treat that as "not active yet" instead of
     * failing the test.
     */
    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        try {
            SeaTunnelServer server = getSeaTunnelServer(node);
            return server != null
                    && server.getCoordinatorService() != null
                    && server.getCoordinatorService().isCoordinatorActive();
        } catch (Exception e) {
            return false;
        }
    }

    /** Returns the master node whose coordinator service is active, i.e. the one running jobs. */
    private static HazelcastInstanceImpl awaitActiveMaster(HazelcastInstanceImpl... masters) {
        return awaitActiveMaster(CLUSTER_FORMATION_TIMEOUT_SECONDS, masters);
    }

    private static HazelcastInstanceImpl awaitActiveMaster(
            long timeoutSeconds, HazelcastInstanceImpl... masters) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        Stream.of(masters)
                                                .anyMatch(
                                                        FinalCheckpointMasterFailoverIT
                                                                ::isCoordinatorActive),
                                        "No master node has an active coordinator service"));
        return Stream.of(masters)
                .filter(FinalCheckpointMasterFailoverIT::isCoordinatorActive)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No active master found"));
    }

    /** Waits until the running job master of the job is visible on the active master. */
    private static JobMaster awaitRunningJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster =
                                    getSeaTunnelServer(activeMaster)
                                            .getCoordinatorService()
                                            .getJobMaster(jobId);
                            Assertions.assertNotNull(jobMaster, "JobMaster not registered yet");
                            Assertions.assertNotNull(
                                    jobMaster.getPhysicalPlan(), "Physical plan not created yet");
                            Assertions.assertNotNull(
                                    jobMaster.getCheckpointManager(),
                                    "Checkpoint manager not created yet");
                        });
        return getSeaTunnelServer(activeMaster).getCoordinatorService().getJobMaster(jobId);
    }

    /** Waits until the surviving master rebuilt the job master of the recovered job. */
    private static JobMaster awaitRecoveredJobMaster(
            HazelcastInstanceImpl activeMaster, long jobId, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster =
                                    getSeaTunnelServer(activeMaster)
                                            .getCoordinatorService()
                                            .getJobMaster(jobId);
                            Assertions.assertNotNull(
                                    jobMaster,
                                    "The surviving master has not recovered the job yet");
                            Assertions.assertNotNull(
                                    jobMaster.getPhysicalPlan(),
                                    "The recovered job master has no physical plan yet");
                            Assertions.assertNotNull(
                                    jobMaster.getCheckpointManager(),
                                    "The recovered job master has no checkpoint manager yet");
                        });
        return getSeaTunnelServer(activeMaster).getCoordinatorService().getJobMaster(jobId);
    }

    private static CheckpointOverview checkpointOverview(
            HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = getSeaTunnelServer(masterNode);
        if (server.getEngineContext() == null) {
            return null;
        }
        return server.getEngineContext()
                .getStateStores()
                .auxiliary()
                .checkpointOverviewStateStore()
                .get(jobId);
    }

    /** Logs the recovered job's plan/pipeline/vertex/coordinator state for a failed assertion. */
    private static void dumpRecoveredJobState(HazelcastInstanceImpl master, long jobId) {
        try {
            JobMaster jobMaster =
                    getSeaTunnelServer(master).getCoordinatorService().getJobMaster(jobId);
            if (jobMaster == null) {
                log.warn("Job state dump: no job master for job {}", jobId);
                return;
            }
            log.warn(
                    "Job state dump: job status {}, plan status {}",
                    getSeaTunnelServer(master).getCoordinatorService().getJobStatus(jobId),
                    jobMaster.getPhysicalPlan().getJobStatus());
            for (SubPlan pipeline : jobMaster.getPhysicalPlan().getPipelineList()) {
                log.warn(
                        "Job state dump: pipeline {} status {}, restoreNum {}",
                        pipeline.getPipelineId(),
                        pipeline.getPipelineState(),
                        pipeline.getPipelineRestoreNum());
                Stream.concat(
                                pipeline.getCoordinatorVertexList().stream(),
                                pipeline.getPhysicalVertexList().stream())
                        .forEach(
                                vertex ->
                                        log.warn(
                                                "Job state dump: vertex {} state {} on {}",
                                                vertex.getTaskFullName(),
                                                vertex.getExecutionState(),
                                                vertex.getCurrentExecutionAddress()));
            }
        } catch (Throwable t) {
            log.warn("Job state dump failed", t);
        }
    }

    private static List<PhysicalVertex> runningVertices(SubPlan pipeline) {
        return Stream.concat(
                        pipeline.getCoordinatorVertexList().stream(),
                        pipeline.getPhysicalVertexList().stream())
                .filter(vertex -> ExecutionState.RUNNING.equals(vertex.getExecutionState()))
                .collect(Collectors.toList());
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            node.shutdown();
        }
    }
}
