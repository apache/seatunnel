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

package org.apache.seatunnel.engine.e2e.jobfailing;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.WorkerExecutionMode;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.TestUtils;
import org.apache.seatunnel.engine.e2e.workerrestart.FinalCheckpointCloseHoldGate;
import org.apache.seatunnel.engine.e2e.workerrestart.FinalCheckpointCloseHoldSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Regression coverage for the terminal state and the resource hand-back of a job whose sibling
 * pipeline is stuck inside {@code SinkWriter#close()}.
 *
 * <p>A job turns {@link JobStatus#FAILING} as soon as one of its pipelines ends {@link
 * PipelineStatus#FAILED} and then cancels the remaining pipelines. Cancellation is asynchronous:
 * the engine cannot assume that a connector's {@code close()} returns promptly (flushing buffers,
 * aborting a transaction and closing connections can take seconds or hang), so the failed job must
 * become terminal, record its failure, release its slots and release its JobMaster <em>without</em>
 * waiting for the cancelled sibling's close. If that ordering regresses, the job stays {@code
 * FAILING} forever, its slots are never returned, and a later master switch sees a half-terminated
 * job.
 *
 * <p>The test builds that window deterministically: two pipelines run in one STREAMING job, the
 * sink of pipeline 1 fails on demand, and the sink of pipeline 2 parks inside {@code close()} on a
 * gate. It then requires:
 *
 * <ol>
 *   <li>the job reaches {@link JobStatus#FAILED} while the sibling writer is still parked;
 *   <li>the finished-job record keeps the failure: job {@code FAILED}, pipeline 1 {@code FAILED}
 *       (never reclassified as {@code CANCELED}, the user did not cancel), pipeline 2 {@code
 *       CANCELED}, with the failure message preserved;
 *   <li>the whole fixed-slot pool is handed back while the close is still parked, proven by a
 *       same-footprint probe job that needs every slot and must reach {@code FINISHED};
 *   <li>no pipeline is re-created or replayed: one writer and one output file per sink;
 *   <li>a master switch performed in that window does not resurrect the terminal job or rebuild its
 *       JobMaster, and releasing the gate later completes the parked close exactly once.
 * </ol>
 */
@Slf4j
public class FailedJobStuckCloseIT {

    /** Two-pipeline template rendered into the actual job config file. */
    private static final String TEST_TEMPLATE_FILE_NAME =
            "failed-job-stuck-close/two_pipeline_fail_and_hold_template.conf";

    /** Two-pipeline BATCH job used to probe the fixed-slot pool. */
    private static final String PROBE_CONF_FILE_NAME =
            "failed-job-stuck-close/probe_two_pipeline_batch.conf";

    private static final String DYNAMIC_FAIL_KEY = "dynamic_fail_key";
    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";
    private static final String DYNAMIC_FAILING_OUTPUT_PATH = "dynamic_failing_output_path";
    private static final String DYNAMIC_HELD_OUTPUT_PATH = "dynamic_held_output_path";

    /**
     * Fixed slots per worker: the job has two pipelines and each pipeline owns one enumerator task
     * group plus one chained source-and-sink task group, so it occupies the whole pool. The probe
     * job has the same footprint, so it can only finish if the failed job returned all four slots.
     */
    private static final int WORKER_SLOT_NUM = 4;

    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 30L;
    private static final long JOB_RUNNING_TIMEOUT_SECONDS = 60L;
    private static final long WRITER_TRAFFIC_TIMEOUT_SECONDS = 90L;
    private static final long JOB_COMPLETE_TIMEOUT_SECONDS = 60L;
    private static final long MASTER_RESTORE_TIMEOUT_SECONDS = 60L;
    private static final long PROBE_JOB_TIMEOUT_MINUTES = 2L;

    /** Upper bound for the teardown client close; it must never keep the members alive. */
    private static final long CLOSE_TIMEOUT_SECONDS = 30L;

    @Test
    public void testFailedJobReleasesEverythingWithoutWaitingForStuckClose() throws Exception {
        String testCaseName = "testFailedJobReleasesEverythingWithoutWaitingForStuckClose";
        String testClusterName = "FailedJobStuckCloseIT_" + testCaseName;
        String failKey = testCaseName + "_fail_" + System.nanoTime();
        String holdKey = testCaseName + "_hold_" + System.nanoTime();

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        // The job-completion wait is long-running and can outlive an early assertion failure, so it
        // runs on a test-owned executor whose tasks are cancelled on teardown instead of on the
        // common pool.
        ExecutorService ownedWaits =
                Executors.newCachedThreadPool(
                        runnable -> {
                            Thread thread = new Thread(runnable, "failed-job-stuck-close-wait");
                            thread.setDaemon(true);
                            return thread;
                        });

        FinalCheckpointCloseHoldGate.arm(holdKey);
        try {
            SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
            SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
            SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);
            configureFixedSlotCluster(masterNode1Config);
            configureFixedSlotCluster(masterNode2Config);
            configureFixedSlotCluster(workerNodeConfig);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);
            awaitClusterSize(masterNode1, 3);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            String failingOutputPath = createOutputDirectory(testCaseName + "-failing");
            String heldOutputPath = createOutputDirectory(testCaseName + "-held");
            String jobConfigFile =
                    createJobConfig(
                            testCaseName, failKey, holdKey, failingOutputPath, heldOutputPath);

            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            jobConfigFile, jobConfig, masterNode1Config);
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
            Assertions.assertEquals(2, pipelines.size(), "The test job must have two pipelines");
            SubPlan failingPipeline = pipelines.get(0);
            SubPlan heldPipeline = pipelines.get(1);

            // Both pipelines must have deployed and consumed rows before the failure is armed,
            // otherwise the failure would race the deployment.
            Awaitility.await()
                    .atMost(WRITER_TRAFFIC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        PipelineStatus.RUNNING,
                                        failingPipeline.getPipelineState(),
                                        "The failing pipeline is not RUNNING yet");
                                Assertions.assertEquals(
                                        PipelineStatus.RUNNING,
                                        heldPipeline.getPipelineState(),
                                        "The held pipeline is not RUNNING yet");
                                Assertions.assertEquals(
                                        1,
                                        FailOnDemandGate.writerCount(failKey),
                                        "The failing sink must have exactly one writer");
                                Assertions.assertEquals(
                                        1,
                                        regularFileCount(failingOutputPath),
                                        "The failing sink must have exactly one output file");
                                Assertions.assertEquals(
                                        1,
                                        regularFileCount(heldOutputPath),
                                        "The held sink must have exactly one output file");
                                Assertions.assertTrue(
                                        FailOnDemandGate.writtenRows(failKey) > 0,
                                        "The failing sink has not consumed a row yet");
                                Assertions.assertTrue(
                                        FileUtils.getFileLineNumberFromDir(heldOutputPath) > 0,
                                        "The held sink has not consumed a row yet");
                            });

            CompletableFuture<JobResult> completeFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobCompleteV2, ownedWaits);

            // The failure is injected only now, on a known pipeline and write, so the sequence
            // below
            // is reproducible instead of depending on a task error racing the deployment.
            log.warn(
                    "Arming the sink failure of pipeline {} after {} rows; the held pipeline already wrote {} rows",
                    failingPipeline.getPipelineId(),
                    FailOnDemandGate.writtenRows(failKey),
                    FileUtils.getFileLineNumberFromDir(heldOutputPath));
            FailOnDemandGate.armFailure(failKey);

            // The failed pipeline cancels its sibling, whose writer parks inside close(). The job
            // must become terminal anyway: waiting for that close is what made cancellation hang in
            // the past.
            Awaitility.await()
                    .atMost(JOB_COMPLETE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        completeFuture.isDone(),
                                        "The failed job never completed while the cancelled "
                                                + "sibling writer is still closing");
                                Assertions.assertEquals(
                                        1,
                                        FinalCheckpointCloseHoldGate.holdingWriters(holdKey),
                                        "The window is invalid: the sibling writer is not parked "
                                                + "inside close()");
                            });

            JobResult jobResult = completeFuture.get();
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    jobResult.getStatus(),
                    "A job whose pipeline failed must end FAILED although its cancelled sibling is "
                            + "still closing, not "
                            + jobResult.getStatus());

            // The durable post-mortem view is what operators and the REST API read.
            JobHistoryService.JobState finishedJob =
                    awaitFinishedJobState(activeMaster, jobId, JobStatus.FAILED);
            Assertions.assertEquals(
                    PipelineStatus.FAILED,
                    pipelineStatus(finishedJob, failingPipeline.getPipelineId()),
                    "The failed pipeline must stay FAILED, never be reclassified as CANCELED");
            Assertions.assertEquals(
                    PipelineStatus.CANCELED,
                    pipelineStatus(finishedJob, heldPipeline.getPipelineId()),
                    "The sibling pipeline must end CANCELED");
            // The failure cause must survive the cancellation the engine performs on itself: the
            // sibling's cancel must not replace the injected connector error with a cancel/empty
            // error, which is what operators read from the finished-job record and the client.
            Assertions.assertNotNull(
                    finishedJob.getErrorMessage(),
                    "The finished job record lost the failure that ended the job");
            Assertions.assertTrue(
                    finishedJob.getErrorMessage().contains(FailOnDemandSinkWriter.FAILURE_MESSAGE),
                    "The finished job record reports '"
                            + finishedJob.getErrorMessage()
                            + "' instead of the failure that ended the job");
            Assertions.assertNotNull(
                    jobResult.getError(), "The client job result lost the failure cause");
            Assertions.assertTrue(
                    jobResult.getError().contains(FailOnDemandSinkWriter.FAILURE_MESSAGE),
                    "The client job result reports '"
                            + jobResult.getError()
                            + "' instead of the failure that ended the job");
            log.warn(
                    "Job {} ended {} while the sibling writer is parked; finished error: {}",
                    jobId,
                    jobResult.getStatus(),
                    finishedJob.getErrorMessage());

            // No pipeline may be re-created or replayed: one writer and one file per sink.
            Assertions.assertEquals(
                    1,
                    FailOnDemandGate.writerCount(failKey),
                    "The failed sink was re-created, so the failed pipeline was replayed");
            Assertions.assertEquals(
                    1, regularFileCount(failingOutputPath), "The failed pipeline wrote a new file");
            Assertions.assertEquals(
                    1, regularFileCount(heldOutputPath), "The held pipeline wrote a new file");
            long heldRowsWhileParked = FileUtils.getFileLineNumberFromDir(heldOutputPath);
            Assertions.assertTrue(
                    heldRowsWhileParked > 0,
                    "The held pipeline must have written rows before it was cancelled");

            // The failed job must have handed back the whole fixed pool although the cancelled
            // task is still closing: the same-footprint probe can only run on four free slots.
            assertProbeJobFinishes(engineClient, testClusterName, testCaseName);
            Assertions.assertEquals(
                    1,
                    FinalCheckpointCloseHoldGate.holdingWriters(holdKey),
                    "The probe job must run while the cancelled writer is still parked");

            // A master switch in the same window must not resurrect the terminal job.
            activeMaster.getLifecycleService().terminate();
            HazelcastInstanceImpl survivingMaster =
                    awaitActiveMaster(survivingMasters(masterNode1, masterNode2, activeMaster));
            Awaitility.await()
                    .atMost(MASTER_RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            seaTunnelServer(survivingMaster)
                                                    .getCoordinatorService()
                                                    .getJobMaster(jobId),
                                            "The new master rebuilt a JobMaster for the terminal "
                                                    + "job"));
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    finishedJobState(survivingMaster, jobId).getJobStatus(),
                    "The terminal job state changed across the master switch");
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    runningJobStatus(survivingMaster, jobId),
                    "The terminal job state record changed across the master switch");

            // Releasing the gate now must finish the parked close exactly once and leave the job
            // terminal and the output untouched.
            FinalCheckpointCloseHoldGate.release(holdKey);
            Awaitility.await()
                    .atMost(MASTER_RESTORE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            FinalCheckpointCloseHoldGate.holdingWriters(holdKey),
                                            "The parked close did not finish exactly once"));
            Assertions.assertEquals(
                    1, regularFileCount(heldOutputPath), "The held pipeline wrote a new file");
            Assertions.assertEquals(
                    heldRowsWhileParked,
                    FileUtils.getFileLineNumberFromDir(heldOutputPath),
                    "Rows were written after the cancelled pipeline was frozen");
            Assertions.assertEquals(
                    JobStatus.FAILED,
                    finishedJobState(survivingMaster, jobId).getJobStatus(),
                    "The terminal job state changed after the parked close finished");

            log.warn(
                    "Contract verified: job {} ended {} with pipeline {}={} and {}={} while the "
                            + "cancelled writer was parked; the slot pool and the terminal state "
                            + "survived a master switch",
                    jobId,
                    jobResult.getStatus(),
                    failingPipeline.getPipelineId(),
                    PipelineStatus.FAILED,
                    heldPipeline.getPipelineId(),
                    PipelineStatus.CANCELED);
        } finally {
            FinalCheckpointCloseHoldGate.release(holdKey);
            FinalCheckpointCloseHoldGate.clear(holdKey);
            FailOnDemandGate.clear(failKey);

            ownedWaits.shutdownNow();
            // The client and every member are released independently: a hanging or failing client
            // close must not skip the member shutdowns.
            closeClientQuietly(engineClient);
            shutdownQuietly(masterNode1);
            shutdownQuietly(masterNode2);
            shutdownQuietly(workerNode);
        }
    }

    /** A live job JVM can keep renewing its lease even while a canceled writer is stuck. */
    @Test
    public void testProcessCancellationReclaimsCapacityDespiteStuckClose(@TempDir Path dir)
            throws Exception {
        assertProcessReclaimsCapacityDespiteStuckClose(dir, JobStatus.CANCELED);
    }

    /** A writer that fails on its own must not need a user cancellation to bound its cleanup. */
    @Test
    public void testProcessWriteFailureReclaimsCapacityDespiteStuckClose(@TempDir Path dir)
            throws Exception {
        assertProcessReclaimsCapacityDespiteStuckClose(dir, JobStatus.FAILED);
    }

    private static void assertProcessReclaimsCapacityDespiteStuckClose(Path dir, JobStatus expected)
            throws Exception {
        String testName = "FailedJobStuckCloseIT-process-" + System.nanoTime();
        Path hold = Files.createFile(dir.resolve("hold"));
        Path closing = dir.resolve("closing");
        String first = Files.createDirectory(dir.resolve("first")).toString();
        String held = Files.createDirectory(dir.resolve("held")).toString();
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        try {
            SeaTunnelConfig masterConfig = getSeaTunnelConfig(testName);
            SeaTunnelConfig workerConfig = getSeaTunnelConfig(testName);
            configureFixedSlotCluster(masterConfig);
            configureFixedSlotCluster(workerConfig);
            workerConfig.getEngineConfig().setWorkerResourceManager(WorkerExecutionMode.PROCESS);
            workerConfig.getEngineConfig().setJobProcessLimit(1);
            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            awaitClusterSize(master, 2);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testName));
            client = new SeaTunnelClient(clientConfig);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testName);
            String config;
            if (expected == JobStatus.FAILED) {
                // One batch pipeline, no periodic checkpoint or retry to trigger external cleanup.
                Files.createFile(dir.resolve("fail-write"));
                jobConfig.getEnvOptions().put(EnvCommonOptions.JOB_RETRY_TIMES.key(), 0);
                config = dir.resolve("write-failure.conf").toString();
                TestUtils.createTestConfigFileFromTemplate(
                        "cluster_batch_fake_to_close_hold_sink_template.conf",
                        Map.of(
                                DYNAMIC_HOLD_KEY,
                                hold.toUri().toString(),
                                "dynamic_output_path",
                                held,
                                "dynamic_test_row_num_per_parallelism",
                                "100000",
                                "dynamic_test_parallelism",
                                "1"),
                        config);
            } else {
                config = createJobConfig(testName, testName, hold.toUri().toString(), first, held);
            }
            ClientJobProxy job =
                    client.createExecutionContext(config, jobConfig, masterConfig).execute();
            if (expected == JobStatus.CANCELED) {
                Awaitility.await()
                        .atMost(WRITER_TRAFFIC_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        FileUtils.getFileLineNumberFromDir(first) > 0
                                                && FileUtils.getFileLineNumberFromDir(held) > 0);
                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                Assertions.assertFalse(Files.exists(closing));
                job.cancelJob();
            }
            Awaitility.await()
                    .atMost(JOB_COMPLETE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .until(() -> Files.exists(closing));
            long pid = Long.parseLong(Files.readString(closing));
            Assertions.assertNotEquals(ProcessHandle.current().pid(), pid);
            log.warn("Job {} entered stuck close in child JVM {}", job.getJobId(), pid);
            JobHistoryService.JobState finished =
                    awaitFinishedJobState(master, job.getJobId(), expected);
            if (expected == JobStatus.FAILED) {
                Assertions.assertNotNull(finished.getErrorMessage());
                Assertions.assertTrue(
                        finished.getErrorMessage()
                                .contains(FinalCheckpointCloseHoldSinkWriter.WRITE_FAILURE),
                        finished.getErrorMessage());
            }
            Assertions.assertFalse(
                    ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false),
                    "Terminal status was reported before the old job JVM exited");

            // The second job needs all four slots and the sole process permit on this worker.
            assertProbeJobFinishes(client, testName, testName);
            Assertions.assertFalse(
                    Files.exists(dir.resolve("released")),
                    "The closing writer returned before teardown");
        } finally {
            try {
                Files.deleteIfExists(hold);
            } finally {
                closeClientQuietly(client);
                shutdownQuietly(master);
                shutdownQuietly(worker);
            }
        }
    }

    /**
     * Submits a two-pipeline BATCH probe that needs all four slots on the worker. It can only reach
     * FINISHED when the failed job released every fixed slot it owned.
     */
    private static void assertProbeJobFinishes(
            SeaTunnelClient engineClient, String testClusterName, String testCaseName)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(testCaseName + "-probe");
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(PROBE_CONF_FILE_NAME),
                        jobConfig,
                        getSeaTunnelConfig(testClusterName));
        ClientJobProxy probe = environment.execute();
        JobResult probeResult = awaitJobResult(probe, PROBE_JOB_TIMEOUT_MINUTES);
        Assertions.assertEquals(
                JobStatus.FINISHED,
                probeResult.getStatus(),
                "The capacity probe did not finish, so the failed job still owns fixed slots: "
                        + probeResult.getError());
    }

    private static JobHistoryService.JobState awaitFinishedJobState(
            HazelcastInstanceImpl node, long jobId, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobHistoryService.JobState jobState = finishedJobState(node, jobId);
                            Assertions.assertNotNull(
                                    jobState, "The finished job state has not been stored yet");
                            Assertions.assertEquals(expectedStatus, jobState.getJobStatus());
                        });
        return finishedJobState(node, jobId);
    }

    private static JobStatus runningJobStatus(HazelcastInstanceImpl node, long jobId) {
        try {
            Object status = node.<Object, Object>getMap(Constant.IMAP_RUNNING_JOB_STATE).get(jobId);
            return status == null ? null : (JobStatus) status;
        } catch (HazelcastInstanceNotActiveException e) {
            // The master this call targets is allowed to die while the test is checking it.
            return null;
        }
    }

    private static JobHistoryService.JobState finishedJobState(
            HazelcastInstanceImpl node, long jobId) {
        return node.<Long, JobHistoryService.JobState>getMap(Constant.IMAP_FINISHED_JOB_STATE)
                .get(jobId);
    }

    private static PipelineStatus pipelineStatus(
            JobHistoryService.JobState jobState, int pipelineId) {
        Map<PipelineLocation, JobHistoryService.PipelineStateData> pipelines =
                jobState.getPipelineStateMapperMap();
        Assertions.assertNotNull(pipelines, "The finished job state has no pipeline snapshot");
        return pipelines.entrySet().stream()
                .filter(entry -> entry.getKey().getPipelineId() == pipelineId)
                .map(entry -> entry.getValue().getPipelineStatus())
                .findFirst()
                .orElseThrow(
                        () ->
                                new AssertionError(
                                        "Pipeline "
                                                + pipelineId
                                                + " is missing from the finished job state: "
                                                + pipelines));
    }

    private static long regularFileCount(String directory) throws IOException {
        try (Stream<Path> files = Files.list(Paths.get(directory))) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedMembers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedMembers, node.getCluster().getMembers().size()));
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /** Returns the master whose coordinator service is active. */
    private static HazelcastInstanceImpl awaitActiveMaster(HazelcastInstanceImpl... masters) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        Stream.of(masters)
                                                .anyMatch(
                                                        FailedJobStuckCloseIT
                                                                ::coordinatorActiveSafely),
                                        "No master node has an active coordinator service"));
        return Stream.of(masters)
                .filter(FailedJobStuckCloseIT::coordinatorActiveSafely)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No active master found"));
    }

    private static boolean coordinatorActiveSafely(HazelcastInstanceImpl node) {
        try {
            return seaTunnelServer(node).getCoordinatorService().isCoordinatorActive();
        } catch (Throwable t) {
            // A standby node refuses the coordinator service and a dying node throws while the
            // cluster re-elects, both of which simply mean "this node is not the active master".
            return false;
        }
    }

    private static HazelcastInstanceImpl[] survivingMasters(
            HazelcastInstanceImpl masterNode1,
            HazelcastInstanceImpl masterNode2,
            HazelcastInstanceImpl terminatedMaster) {
        return Stream.of(masterNode1, masterNode2)
                .filter(master -> master != terminatedMaster)
                .toArray(HazelcastInstanceImpl[]::new);
    }

    /** Waits until the job master of the job is visible on the active master. */
    private static JobMaster awaitRunningJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        Awaitility.await()
                .atMost(JOB_RUNNING_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster =
                                    seaTunnelServer(activeMaster)
                                            .getCoordinatorService()
                                            .getJobMaster(jobId);
                            Assertions.assertNotNull(jobMaster, "JobMaster not registered yet");
                            Assertions.assertNotNull(
                                    jobMaster.getPhysicalPlan(), "Physical plan not created yet");
                            Assertions.assertNotNull(
                                    jobMaster.getCheckpointManager(),
                                    "Checkpoint manager not created yet");
                        });
        return seaTunnelServer(activeMaster).getCoordinatorService().getJobMaster(jobId);
    }

    private static void configureFixedSlotCluster(SeaTunnelConfig seaTunnelConfig) {
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        return seaTunnelConfig;
    }

    private static String createOutputDirectory(String name) {
        String targetDir = "/tmp/hive/warehouse/failed-job-stuck-close/" + name;
        FileUtils.createNewDir(targetDir);
        return targetDir;
    }

    private static String createJobConfig(
            String testCaseName,
            String failKey,
            String holdKey,
            String failingOutputPath,
            String heldOutputPath)
            throws IOException {
        Map<String, String> values = new HashMap<>();
        values.put(DYNAMIC_FAIL_KEY, failKey);
        values.put(DYNAMIC_HOLD_KEY, holdKey);
        values.put(DYNAMIC_FAILING_OUTPUT_PATH, failingOutputPath);
        values.put(DYNAMIC_HELD_OUTPUT_PATH, heldOutputPath);

        String targetConfigFilePath =
                "/tmp/test_conf/" + testCaseName + "-" + System.nanoTime() + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                TEST_TEMPLATE_FILE_NAME, values, targetConfigFilePath);
        return targetConfigFilePath;
    }

    /** Waits for the job result on an owned executor that is abandoned after the bounded wait. */
    private static JobResult awaitJobResult(ClientJobProxy job, long timeoutMinutes)
            throws Exception {
        ExecutorService waiter =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "failed-job-stuck-close-probe");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            return waiter.submit(job::waitForJobCompleteV2).get(timeoutMinutes, TimeUnit.MINUTES);
        } finally {
            waiter.shutdownNow();
        }
    }

    /**
     * Closes the engine client with a deadline, so a hanging join cannot keep the two masters and
     * the worker alive.
     */
    private static void closeClientQuietly(SeaTunnelClient engineClient) {
        if (engineClient == null) {
            return;
        }
        ExecutorService closer =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "failed-job-stuck-close-teardown");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            closer.submit(
                            () -> {
                                engineClient.close();
                                return null;
                            })
                    .get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Throwable closeFailure) {
            log.warn("Could not close the engine client during teardown", closeFailure);
        } finally {
            closer.shutdownNow();
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null) {
            try {
                node.shutdown();
            } catch (HazelcastInstanceNotActiveException ignored) {
                // A master terminated by the test is already down.
            }
        }
    }
}
