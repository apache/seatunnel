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

import org.apache.seatunnel.shade.com.google.common.util.concurrent.Uninterruptibles;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TaskExecutionService;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;

import org.awaitility.Awaitility;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.stubbing.Answer;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.ImmutablePair;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.AllArgsConstructor;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;
import static org.mockito.Mockito.mock;

/**
 * Cluster fault tolerance test. Test the job recovery capability and data consistency assurance
 * capability in case of cluster node failure
 */
@Slf4j
public class SplitClusterFaultToleranceIT {

    public static final String DYNAMIC_TEST_CASE_NAME = "dynamic_test_case_name";

    public static final String DYNAMIC_JOB_MODE = "dynamic_job_mode";

    public static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";

    public static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    @Test
    public void testBatchJobRunOk() throws Exception {
        String testCaseName = "testBatchJobRunOk";
        String testClusterName = "SplitSplitClusterFaultToleranceIT_testBatchJobRunOk";
        long testRowNumber = 1000;
        int testParallelism = 6;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.BATCH, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================="
                                                + FileUtils.getFileLineNumberFromDir(
                                                        testResources.getLeft())
                                                + "=================================\n");
                                Assertions.assertTrue(
                                        objectCompletableFuture.isDone()
                                                && JobStatus.FINISHED.equals(
                                                        objectCompletableFuture.get()));
                            });

            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(testRowNumber * testParallelism, fileLineNumberFromDir);
            log.info(engineClient.getJobMetrics(clientJobProxy.getJobId()));
            log.warn("========================clean test resource====================");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    @NotNull private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /**
     * Create the test job config file basic on cluster_batch_fake_to_localfile_template.conf It
     * will delete the test sink target path before return the final job config file path
     *
     * @param testCaseName testCaseName
     * @param jobMode jobMode
     * @param rowNumber row.num per FakeSource parallelism
     * @param parallelism FakeSource parallelism
     */
    private ImmutablePair<String, String> createTestResources(
            @NonNull String testCaseName, @NonNull JobMode jobMode, long rowNumber, int parallelism)
            throws IOException {
        checkArgument(rowNumber > 0, "rowNumber must greater than 0");
        checkArgument(parallelism > 0, "parallelism must greater than 0");
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_TEST_CASE_NAME, testCaseName);
        valueMap.put(DYNAMIC_JOB_MODE, jobMode.toString());
        valueMap.put(DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM, String.valueOf(rowNumber));
        valueMap.put(DYNAMIC_TEST_PARALLELISM, String.valueOf(parallelism));

        String targetDir = "/tmp/hive/warehouse/" + testCaseName;
        targetDir = targetDir.replace("/", File.separator);

        // clear target dir before test
        FileUtils.createNewDir(targetDir);

        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                "cluster_batch_fake_to_localfile_template.conf", valueMap, targetConfigFilePath);

        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    @Test
    public void testStreamJobRunOk() throws Exception {
        String testCaseName = "testStreamJobRunOk";
        String testClusterName = "SplitClusterFaultToleranceIT_testStreamJobRunOk";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);
            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.STREAMING, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================="
                                                + FileUtils.getFileLineNumberFromDir(
                                                        testResources.getLeft())
                                                + "=================================\n");
                                Assertions.assertTrue(
                                        JobStatus.RUNNING.equals(clientJobProxy.getJobStatus())
                                                && testRowNumber * testParallelism
                                                        == FileUtils.getFileLineNumberFromDir(
                                                                testResources.getLeft()));
                            });

            clientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            objectCompletableFuture.isDone()
                                                    && JobStatus.CANCELED.equals(
                                                            objectCompletableFuture.get())));

            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(testRowNumber * testParallelism, fileLineNumberFromDir);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    /**
     * Regression test for the CANCELING-stuck-forever bug fixed by <a
     * href="https://github.com/apache/seatunnel/pull/10729">#10729</a> ("[Fix][Zeta] prevent cancel
     * stuck and downgrade tmp cleanup failure"). Before that fix, {@code
     * PhysicalVertex#noticeTaskExecutionServiceCancel} sent a {@code CancelTaskOperation} to the
     * worker owning the task and retried while that worker remained a cluster member, but once the
     * worker actually left the cluster before acking the cancel, the retry loop simply exited
     * without ever resolving the task's state: the vertex - and therefore its pipeline and job -
     * stayed CANCELING forever, because nothing else in that method drove it to a terminal state.
     * The fix added a fallback right after the retry loop: if the loop exits with the ack still
     * missing and the vertex is still CANCELING, mark it CANCELED locally.
     *
     * <p>{@code CoordinatorService#failedTaskOnMemberRemoved} also matches CANCELING tasks when a
     * member is lost, but it cannot be the one to save this race: {@code PhysicalVertex#cancel},
     * {@code #updateTaskState} and {@code #stateProcess} are all {@code synchronized} on the vertex
     * itself, and the whole call chain down into {@code noticeTaskExecutionServiceCancel} runs
     * without releasing that lock. A competing {@code failedTaskOnMemberRemoved} call has to go
     * through the same {@code synchronized updateTaskState}, so it can only run after the
     * cancelling thread has already returned - by which point the fixed code has already resolved
     * the vertex to CANCELED, and the end-state consistency check inside {@code updateTaskState}
     * rejects any later attempt to move a terminal-state task to FAILED. So the fixed method's own
     * fallback is the sole, deterministic mechanism that unsticks this specific race, which is why
     * this test asserts CANCELED rather than FAILED as the outcome.
     *
     * <p>No existing fault-tolerance test combines "cancel requested" with "worker crashes before
     * the cancel ack arrives": {@link #testStreamJobRunOk()} cancels a job on a fully healthy
     * cluster, and {@link #testStreamJobRestoreInWorkerDown()} kills a worker on a job that is
     * simply RUNNING with no cancel in flight, then cancels only after restore has completed. This
     * test constructs the narrow race directly: it white-box polls {@code
     * PhysicalVertex#getExecutionState()} (same in-JVM technique as {@code
     * SplitClusterPendingJobLifecycleFailoverIT#getJobMaster}) in a tight loop right after issuing
     * the cancel, and shuts the worker down the instant a task vertex is first observed CANCELING -
     * landing squarely inside the RPC-in-flight window instead of guessing at timing.
     */
    @Test
    public void testStreamJobCancelResolvesWhenWorkerCrashesBeforeCancelAck() throws Exception {
        String testCaseName = "testStreamJobCancelResolvesWhenWorkerCrashesBeforeCancelAck";
        String testClusterName = "SplitClusterFaultToleranceIT_" + testCaseName;
        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNodeConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

        try {
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNodeConfig);

            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalMasterNode = masterNode;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMasterNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            TestUtils.getResource("pending_jobs_streaming_lifecycle.conf"),
                            jobConfig,
                            seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));
            // Wait for every task vertex to actually finish deploying before cancelling, so the
            // CANCELING transition observed below is unambiguously caused by the cancel request,
            // not mixed up with an in-flight DEPLOYING -> RUNNING transition.
            assertAllVerticesRunning(masterNode, jobId, 60);

            // CoordinatorService#cancelJob runs JobMaster#cancelJob synchronously on its own
            // executor, and the client's cancelJob() blocks (PassiveCompletableFuture#join) until
            // that whole per-vertex cancel resolves. Issue it on its own thread so this thread
            // stays free to tight-poll for CANCELING and react to it immediately.
            CompletableFuture<Void> cancelInvocation =
                    CompletableFuture.runAsync(clientJobProxy::cancelJob);

            boolean observedCanceling =
                    awaitAnyVertexCanceling(masterNode, jobId, 10, TimeUnit.SECONDS);
            Assertions.assertTrue(
                    observedCanceling,
                    "Should have observed a task vertex enter CANCELING before its cancel ack "
                            + "could possibly arrive; otherwise this test never exercised the "
                            + "race it targets");

            // The vertex is CANCELING and still waiting on a CancelTaskOperation ack from
            // workerNode. Kill workerNode right now, before that ack can arrive, landing inside
            // the exact window PR #10729 fixed: cancel requested, CANCELING set, worker gone
            // before the terminal callback.
            workerNode.shutdown();

            CompletableFuture<JobResult> waitForCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobCompleteV2);
            assertEventuallyCanceled(clientJobProxy, waitForCompleteFuture);

            Assertions.assertDoesNotThrow(
                    () -> cancelInvocation.get(30, TimeUnit.SECONDS),
                    "cancelJob() should return once the vertex resolves locally, not hang");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (workerNode != null) {
                workerNode.shutdown();
            }

            if (masterNode != null) {
                masterNode.shutdown();
            }
        }
    }

    /**
     * Waits until every coordinator and task vertex of the job's single pipeline has itself
     * reported RUNNING, not just the top-level job status.
     */
    private static void assertAllVerticesRunning(
            HazelcastInstanceImpl masterNode, long jobId, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster = getJobMaster(masterNode, jobId);
                            Assertions.assertNotNull(
                                    jobMaster,
                                    "Job master should exist before checking task vertex states");
                            PhysicalPlan physicalPlan = jobMaster.getPhysicalPlan();
                            Assertions.assertEquals(JobStatus.RUNNING, physicalPlan.getJobStatus());
                            physicalPlan
                                    .getPipelineList()
                                    .forEach(SplitClusterFaultToleranceIT::assertRunningSubPlan);
                        });
    }

    private static void assertRunningSubPlan(SubPlan subPlan) {
        Assertions.assertEquals(PipelineStatus.RUNNING, subPlan.getPipelineState());
        subPlan.getCoordinatorVertexList()
                .forEach(SplitClusterFaultToleranceIT::assertRunningVertex);
        subPlan.getPhysicalVertexList().forEach(SplitClusterFaultToleranceIT::assertRunningVertex);
    }

    private static void assertRunningVertex(PhysicalVertex physicalVertex) {
        Assertions.assertEquals(ExecutionState.RUNNING, physicalVertex.getExecutionState());
    }

    /**
     * Tight-polls (no fixed sleep) every coordinator and task vertex of the job for CANCELING,
     * returning as soon as any one is observed. The window between a task vertex entering CANCELING
     * and its cancel ack arriving from a healthy worker can be sub-millisecond, well under
     * Awaitility's default ~100ms poll interval, so this deliberately busy-spins instead.
     */
    private static boolean awaitAnyVertexCanceling(
            HazelcastInstanceImpl masterNode, long jobId, long timeout, TimeUnit unit) {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            JobMaster jobMaster = getJobMaster(masterNode, jobId);
            if (jobMaster != null) {
                PhysicalPlan physicalPlan = jobMaster.getPhysicalPlan();
                if (physicalPlan != null) {
                    for (SubPlan subPlan : physicalPlan.getPipelineList()) {
                        if (isAnyVertexCanceling(subPlan.getCoordinatorVertexList())
                                || isAnyVertexCanceling(subPlan.getPhysicalVertexList())) {
                            return true;
                        }
                    }
                }
            }
            Thread.yield();
        }
        return false;
    }

    private static boolean isAnyVertexCanceling(List<PhysicalVertex> vertices) {
        for (PhysicalVertex vertex : vertices) {
            if (ExecutionState.CANCELING.equals(vertex.getExecutionState())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Reads the current job master from the active SeaTunnel server embedded in the test cluster.
     */
    private static JobMaster getJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getJobMaster(jobId);
    }

    /**
     * Waits for the job to reach a terminal state and asserts it is CANCELED, using the
     * already-in-flight {@code waitForJobCompleteV2()} future so this assertion cannot itself hang
     * forever if the CANCELING-stuck regression this test guards against were to reappear.
     */
    private static void assertEventuallyCanceled(
            ClientJobProxy clientJobProxy, CompletableFuture<JobResult> waitForCompleteFuture) {
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(
                                    waitForCompleteFuture.isDone(),
                                    "Job should reach a terminal state instead of staying stuck "
                                            + "in CANCELING after its worker crashed mid-cancel");
                            Assertions.assertEquals(
                                    JobStatus.CANCELED, waitForCompleteFuture.get().getStatus());
                        });
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, clientJobProxy.getJobStatus()));
    }

    @Test
    public void testBatchJobRestoreInWorkerDown() throws Exception {
        String testCaseName = "testBatchJobRestoreInWorkerDown";
        String testClusterName = "SplitClusterFaultToleranceIT_testBatchJobRestoreInWorkerDown";
        long testRowNumber = 1000;
        int testParallelism = 2;
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            log.warn(
                    "===================================All node is running==========================");
            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.BATCH, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            Awaitility.await()
                    .atMost(180000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });

            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown on worker node
            log.warn(
                    "=====================================shutdown workerNode1=================================");
            workerNode1.shutdown();

            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    @Test
    public void testStreamJobRestoreInWorkerDown() throws Exception {
        String testCaseName = "testStreamJobRestoreInWorkerDown";
        String testClusterName = "SplitClusterFaultToleranceIT_testStreamJobRestoreInWorkerDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.STREAMING, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertTrue(
                                        JobStatus.RUNNING.equals(clientJobProxy.getJobStatus())
                                                && fileLineNumberFromDir > 1);
                            });
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            Thread.sleep(5000);
            // shutdown on worker node
            workerNode1.shutdown();
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    300_000L);
            clientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    @Test
    public void testBatchJobRestoreInMasterDown() throws Exception {
        String testCaseName = "testBatchJobRestoreInMasterDown";
        String testClusterName = "SplitClusterFaultToleranceIT_testBatchJobRestoreInMasterDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.BATCH, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollDelay(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown master node
            masterNode2.shutdown();
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================={}=================================\n",
                                        FileUtils.getFileLineNumberFromDir(
                                                testResources.getLeft()));
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    /**
     * Regression test for the deploy idempotency bug fixed by <a
     * href="https://github.com/apache/seatunnel/pull/10567">#10567</a> ("[Fix][Zeta] Make
     * deployTask idempotent during master failover recovery"). Before that fix, {@code
     * TaskExecutionService#deployTask} threw {@code RuntimeException("TaskGroupLocation: ...
     * already exists")} whenever it was invoked for a {@code TaskGroupLocation} already present in
     * {@code executionContexts}, i.e. a task that is genuinely still executing on this worker.
     *
     * <p>That collision is reachable through only one narrow window. On master failover, {@code
     * PhysicalVertex#initStateFuture()} restores each vertex's persisted {@link ExecutionState}
     * from the running-job IMap and, for a persisted state of RUNNING or DEPLOYING, pings the
     * worker via {@code checkRestoredTaskGroupIsExecuting} to self-heal a state that no longer
     * matches reality. The restored state is then replayed per vertex through {@code
     * PhysicalVertex#restoreExecutionState()}, which calls {@code PhysicalVertex#stateProcess()} —
     * the vertex-level switch on {@link ExecutionState}, not the pipeline-level one in {@code
     * SubPlan}. For RUNNING, a confirmed-alive task is simply left as RUNNING and {@code
     * PhysicalVertex#stateProcess}'s {@code case RUNNING} does nothing, so no redeploy call is ever
     * made. For DEPLOYING, that same confirmation still leaves the state as DEPLOYING (the check
     * only ever downgrades to FAILING, it never upgrades to RUNNING), and {@code
     * PhysicalVertex#stateProcess}'s {@code case DEPLOYING} unconditionally calls {@code deploy()}
     * again — this is the exact pre-fix crash site. DEPLOYING only persists in the IMap for the
     * duration of one worker deploy RPC round trip (typically low single-digit milliseconds), so
     * hitting it needs a deliberately constructed trigger rather than a blind sleep.
     *
     * <p>This test builds that trigger directly instead of gambling on timing. It submits a bounded
     * batch job with {@code testParallelism} FakeSource/LocalFile task groups and, on a dedicated
     * watcher thread, tight-polls (1 millisecond between checks, no blind sleep) the active
     * master's own in-JVM {@link JobMaster#getPhysicalPlan()} for any vertex reporting {@link
     * ExecutionState#DEPLOYING}. {@code SubPlan#stateProcess}'s {@code case DEPLOYING} drives that
     * fan-out one vertex at a time on a single thread — each vertex's {@code makeTaskGroupDeploy()}
     * synchronously runs {@code PhysicalVertex#stateProcess} and its deploy RPC before the next
     * vertex is touched. A vertex therefore becomes visibly DEPLOYING just before its RPC to the
     * worker goes out, and stays that way until the ack returns, so raising the parallelism does
     * not widen any single vertex's window — it multiplies how many independent windows the watcher
     * gets to land in across the pipeline's whole deploy fan-out. The instant any vertex is caught
     * mid-deploy, the watcher shuts the active master down, which is what a real master crash
     * inside that window looks like to the rest of the cluster. The watcher's own poll is a plain
     * in-JVM field read with no network cost, while the state it races against is gated by a real
     * IMap write plus a real deploy RPC, so the watcher can sample many times inside a window it
     * does not control. That asymmetry, not luck, is what makes the trigger reliable.
     *
     * <p>Observing DEPLOYING at kill time guarantees the persisted state driving restore is
     * DEPLOYING, which is necessary to reach {@code PhysicalVertex#stateProcess}'s redeploy branch,
     * but it does not by itself guarantee the worker had already finished deploying that vertex —
     * the other ingredient the pre-fix crash needs. Both sub-cases are legitimate outcomes of this
     * trigger, and this test's assertions are written to hold cleanly on either one: if the worker
     * had already succeeded, the fixed code makes the redeploy a no-op and that vertex needs no
     * restore at all; if it had not, the same self-heal check correctly drives it to FAILING and
     * the pipeline restores exactly once, which is ordinary, expected recovery rather than a
     * regression. What must never happen on either sub-case is a client-visible failure or more
     * than one pipeline restore for the whole scenario. A pre-fix run instead throws on the worker,
     * fails that one vertex, and — since a single failed vertex fails its whole pipeline — forces a
     * full pipeline restart that redeploys every other already-fine vertex in it as collateral
     * damage, which would show up here as {@link SubPlan#getPipelineRestoreNum()} exceeding 1.
     */
    @Test
    public void testDeployNotDuplicatedWhenMasterKilledDuringDeploy() throws Exception {
        String testCaseName = "testDeployNotDuplicatedWhenMasterKilledDuringDeploy";
        String testClusterName =
                "SplitClusterFaultToleranceIT_testDeployNotDuplicatedWhenMasterKilledDuringDeploy";
        long testRowNumber = 20;
        int testParallelism = 40;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        ExecutorService masterKillExecutor = Executors.newSingleThreadExecutor();

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNodeConfig = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.BATCH, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();
            CompletableFuture<JobStatus> jobCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // Race the watcher against the master's own deploy fan-out: the instant it catches any
            // vertex still DEPLOYING, it kills the active master right there, reproducing the exact
            // pre-fix crash window on master failover restore.
            HazelcastInstanceImpl finalActiveMaster = activeMaster;
            Future<Boolean> deployingObserved =
                    masterKillExecutor.submit(
                            () ->
                                    killActiveMasterWhileAnyVertexDeploying(
                                            finalActiveMaster, jobId, 30));
            // Wait past the watcher's own 30s deadline on purpose. Sharing that deadline here
            // would race the watcher's normal `false` return and surface a bare TimeoutException
            // instead of the diagnostic message below, which is what tells a future maintainer the
            // trigger window was missed rather than the fix being broken.
            Assertions.assertTrue(
                    deployingObserved.get(60, TimeUnit.SECONDS),
                    "Never observed any task vertex in DEPLOYING state before the job's initial "
                            + "deploy fan-out completed; the deploy-idempotency trigger window was "
                            + "missed on this run, so this test did not exercise the fix and needs "
                            + "revisiting rather than being treated as a pass");

            awaitCoordinatorActive(standbyMaster, 30);
            assertRecoveredWithBoundedPipelineRestore(standbyMaster, jobId, 60);

            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .pollInterval(2, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(jobCompleteFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, jobCompleteFuture.get());
                            });

            // A pre-fix regression either surfaces as a client-visible failure (already ruled out
            // above) or, on the sub-case where the redeploy races ahead of the worker's real ack,
            // as replayed FakeSource splits inflating the row count beyond a single clean run's
            // worth of output. Assert the recovered output on the same terms this file already uses
            // for its other master-down restores.
            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);
        } finally {
            masterKillExecutor.shutdownNow();
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode != null) {
                workerNode.shutdown();
            }
        }
    }

    @Test
    public void testStreamJobRestoreInMasterDown() throws Exception {
        String testCaseName = "testStreamJobRestoreInMasterDown";
        String testClusterName = "SplitClusterFaultToleranceIT_testStreamJobRestoreInMasterDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.STREAMING, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown master node
            masterNode2.shutdown();
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    300_000L);
            clientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/11437">#11437</a>,
     * fixed by <a href="https://github.com/apache/seatunnel/pull/11458">#11458</a>: with fixed
     * slots ({@code dynamic-slot=false}), a job restored by a new active master must reuse the
     * slots the Worker still holds for it instead of requesting new ones.
     *
     * <p>Before the fix, {@code JobMaster#preApplyResources} on the restoring master always called
     * {@code ResourceUtils#applyResourceForTask} for every task group. The Worker kept running the
     * old task groups and kept their fixed slots assigned, so when the job already used the whole
     * pool no request could be served: the restored job stayed {@code PENDING} forever under {@code
     * WAIT} scheduling (or was failed under {@code REJECT}), no checkpoint ever completed again,
     * and the slots were never returned. The fix reuses a still-active slot whose Worker, slot ID,
     * allocation sequence and owner job ID all match ({@code JobMaster#getReusableSlot}).
     *
     * <p>Slot arithmetic, derived from {@code PhysicalPlanGenerator}: the job is one FakeSource ->
     * LocalFile pipeline with {@code parallelism = 2}. {@code getSourceTask} creates one fused
     * reader/writer task group per parallel subtask (2), {@code getEnumeratorTask} one source split
     * enumerator coordinator (1), and {@code getCommitterTask} one aggregated-committer coordinator
     * because LocalFile always provides a {@code SinkAggregatedCommitter} (1). Every task group,
     * coordinators included, takes one slot, so the job needs 2 + 1 + 1 = 4 slots. The only Worker
     * is given exactly 4 fixed slots, leaving no free slot at the time of the master failover.
     *
     * <p>Existing tests miss this: {@link #testStreamJobRestoreInMasterDown()} and {@code
     * CheckpointCoordinatorFailoverIT} kill the master with dynamic slots, where a fresh request
     * always succeeds, and {@link #testManyPipelinesRestoreContentionInWorkerDown()} uses fixed
     * slots but kills a Worker (whose slots disappear with it) and is currently disabled. The unit
     * tests added by #11458 mock the ResourceManager and never run a real Worker slot pool.
     */
    @Test
    public void testFixedSlotStreamJobReusesSlotsAfterMasterDown() throws Exception {
        String testCaseName = "testFixedSlotStreamJobReusesSlotsAfterMasterDown";
        String testClusterName =
                "SplitClusterFaultToleranceIT_testFixedSlotStreamJobReusesSlotsAfterMasterDown";
        long testRowNumber = 1000;
        int testParallelism = 2;
        // parallelism reader/writer task groups + 1 enumerator + 1 aggregated committer.
        int jobSlotNum = testParallelism + 2;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        workerNode1Config.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        workerNode1Config.getEngineConfig().getSlotServiceConfig().setSlotNum(jobSlotNum);
        // WAIT matches the issue report and keeps the first submission from failing if it races
        // the Worker registering its slots. Under WAIT a pre-fix restore stays PENDING, so the
        // recovery assertions below time out instead of passing.
        masterNode1Config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        masterNode2Config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster (2 masters + 1 worker)
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.STREAMING, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;

            // Precondition: the job is running, has completed at least 2 checkpoints, and holds
            // every fixed slot of the Worker, so a fresh slot request after failover cannot win.
            assertAllVerticesRunning(activeMaster, jobId, 120);
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                PipelineCheckpointOverview overview =
                                        getPipelineCheckpointOverview(standbyMaster, jobId);
                                Assertions.assertNotNull(overview);
                                Assertions.assertTrue(overview.getCounts().getCompleted() >= 2);
                            });
            assertWorkerSlotsOwnedByJob(workerNode1, jobId, jobSlotNum);
            long checkpointIdBeforeFailover =
                    getPipelineCheckpointOverview(standbyMaster, jobId)
                            .getLatestCompleted()
                            .getCheckpointId();
            CompletableFuture<JobStatus> jobCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown the active master while the Worker keeps the job's task groups and slots
            activeMaster.shutdown();
            awaitCoordinatorActive(standbyMaster, 60);
            long failoverCompletedAt = System.currentTimeMillis();

            // The restored job must leave PENDING and run all vertices again. Pre-fix, its
            // slot requests never succeed, so the JobMaster stays PENDING and this times out.
            assertAllVerticesRunning(standbyMaster, jobId, 180);
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                PipelineCheckpointOverview overview =
                                        getPipelineCheckpointOverview(standbyMaster, jobId);
                                Assertions.assertNotNull(overview);
                                CheckpointInfo latestCompleted = overview.getLatestCompleted();
                                Assertions.assertNotNull(latestCompleted);
                                Assertions.assertTrue(
                                        latestCompleted.getCheckpointId()
                                                > checkpointIdBeforeFailover,
                                        "A new checkpoint must complete on the new master");
                                Assertions.assertNotNull(latestCompleted.getCompletedTimestamp());
                                Assertions.assertTrue(
                                        latestCompleted.getCompletedTimestamp()
                                                > failoverCompletedAt,
                                        "The new checkpoint must complete after the failover");
                            });
            // Reused, not re-requested: the Worker still holds exactly the job's slots.
            assertWorkerSlotsOwnedByJob(workerNode1, jobId, jobSlotNum);

            clientJobProxy.cancelJob();
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(jobCompleteFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, jobCompleteFuture.get());
                            });
            // Cancelling the restored job must return every fixed slot to the Worker.
            HazelcastInstanceImpl finalWorkerNode = workerNode1;
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertWorkerSlotsOwnedByJob(finalWorkerNode, jobId, 0));
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }
        }
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/13320">#13320</a>: a
     * new master asks the worker whether each restored task still runs. When the first check of
     * every task fails, the healthy tasks must keep running without a pipeline restore.
     */
    @Test
    public void testTasksKeepRunningWhenCheckFailsOnceAfterMasterDown() throws Exception {
        Set<TaskGroupLocation> failedChecks = ConcurrentHashMap.newKeySet();
        runMasterDownWithInterceptedTaskCheck(
                "testTasksKeepRunningWhenCheckFailsOnceAfterMasterDown",
                1,
                (cluster, jobId) -> {
                    HazelcastInstanceImpl worker = cluster.workers.get(0);
                    TaskExecutionService taskExecutionService = getTaskExecutionService(worker);
                    Map<TaskGroupLocation, TaskGroupContext> contextsBefore =
                            getTaskGroupLocations(cluster.activeMaster, jobId).stream()
                                    .collect(
                                            Collectors.toMap(
                                                    Function.identity(),
                                                    taskExecutionService
                                                            ::getActiveExecutionContext));
                    interceptTaskCheck(
                            worker,
                            location -> {
                                if (failedChecks.add(location)) {
                                    throw new IllegalStateException("temporary failure");
                                }
                            });

                    cluster.activeMaster.shutdown();
                    awaitCoordinatorActive(cluster.standbyMaster, 60);
                    assertAllVerticesRunning(cluster.standbyMaster, jobId, 180);

                    Assertions.assertEquals(contextsBefore.keySet(), failedChecks);
                    getJobMaster(cluster.standbyMaster, jobId)
                            .getPhysicalPlan()
                            .getPipelineList()
                            .forEach(
                                    subPlan ->
                                            Assertions.assertEquals(
                                                    0, subPlan.getPipelineRestoreNum()));
                    contextsBefore.forEach(
                            (location, context) ->
                                    Assertions.assertSame(
                                            context,
                                            taskExecutionService.getActiveExecutionContext(
                                                    location),
                                            location + " must not be deployed again"));
                });
    }

    /**
     * The worker leaves the cluster while the new master waits for its answer. The retry must see
     * that the worker is gone, and the pipeline must recover on the other worker.
     */
    @Test
    public void testPipelineRestoresWhenWorkerLeavesDuringCheckAfterMasterDown() throws Exception {
        CountDownLatch checkStarted = new CountDownLatch(1);
        CountDownLatch workerGone = new CountDownLatch(1);
        runMasterDownWithInterceptedTaskCheck(
                "testPipelineRestoresWhenWorkerLeavesDuringCheckAfterMasterDown",
                2,
                (cluster, jobId) -> {
                    Address leavingAddress =
                            getJobMaster(cluster.activeMaster, jobId)
                                    .getPhysicalPlan()
                                    .getPipelineList()
                                    .get(0)
                                    .getPhysicalVertexList()
                                    .get(0)
                                    .getCurrentExecutionAddress();
                    HazelcastInstanceImpl leavingWorker =
                            cluster.workers.stream()
                                    .filter(w -> leavingAddress.equals(w.node.getThisAddress()))
                                    .findFirst()
                                    .get();
                    interceptTaskCheck(
                            leavingWorker,
                            location -> {
                                checkStarted.countDown();
                                Uninterruptibles.awaitUninterruptibly(
                                        workerGone, 60, TimeUnit.SECONDS);
                            });

                    cluster.activeMaster.shutdown();
                    Assertions.assertTrue(checkStarted.await(60, TimeUnit.SECONDS));
                    CompletableFuture<Void> termination =
                            CompletableFuture.runAsync(
                                    () -> leavingWorker.getLifecycleService().terminate());
                    try {
                        Awaitility.await()
                                .atMost(30, TimeUnit.SECONDS)
                                .until(
                                        () ->
                                                cluster.standbyMaster
                                                                .getCluster()
                                                                .getMembers()
                                                                .size()
                                                        == 2);
                    } finally {
                        workerGone.countDown();
                    }
                    termination.get(60, TimeUnit.SECONDS);

                    awaitCoordinatorActive(cluster.standbyMaster, 60);
                    assertAllVerticesRunning(cluster.standbyMaster, jobId, 180);
                    HazelcastInstanceImpl remainingWorker =
                            cluster.workers.stream()
                                    .filter(w -> w != leavingWorker)
                                    .findFirst()
                                    .get();
                    TaskExecutionService taskExecutionService =
                            getTaskExecutionService(remainingWorker);
                    getTaskGroupLocations(cluster.standbyMaster, jobId)
                            .forEach(taskExecutionService::getActiveExecutionContext);
                });
    }

    /** Runs a streaming job on two masters, then lets the scenario stop the active master. */
    private void runMasterDownWithInterceptedTaskCheck(
            String testCaseName, int workerNum, MasterDownScenario scenario) throws Exception {
        String testClusterName = "SplitClusterFaultToleranceIT_" + testCaseName;
        List<HazelcastInstanceImpl> workers = new ArrayList<>();
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        SeaTunnelClient engineClient = null;
        try {
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            for (int i = 0; i < workerNum; i++) {
                workers.add(
                        SeaTunnelServerStarter.createWorkerHazelcastInstance(
                                getSeaTunnelConfig(testClusterName)));
            }
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2 + workerNum,
                                            finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, JobMode.STREAMING, 1000, 2);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy clientJobProxy =
                    engineClient
                            .createExecutionContext(
                                    testResources.getRight(),
                                    jobConfig,
                                    getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = clientJobProxy.getJobId();

            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            assertAllVerticesRunning(activeMaster, jobId, 120);

            scenario.run(new MasterDownCluster(activeMaster, standbyMaster, workers), jobId);

            CompletableFuture<JobStatus> jobCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);
            clientJobProxy.cancelJob();
            Assertions.assertEquals(
                    JobStatus.CANCELED, jobCompleteFuture.get(120, TimeUnit.SECONDS));
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
            workers.forEach(HazelcastInstanceImpl::shutdown);
        }
    }

    /**
     * Calls the given action on the worker before it answers whether a task group still runs. All
     * other calls go straight to the real service.
     */
    private static void interceptTaskCheck(
            HazelcastInstanceImpl worker, Consumer<TaskGroupLocation> beforeAnswer) {
        SeaTunnelServer server =
                worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Answer<Object> realService =
                AdditionalAnswers.delegatesTo(server.getTaskExecutionService());
        TaskExecutionService intercepted =
                mock(
                        TaskExecutionService.class,
                        invocation -> {
                            if ("getActiveExecutionContext".equals(invocation.getMethod().getName())
                                    && isCalledByTaskCheck()) {
                                beforeAnswer.accept(invocation.getArgument(0));
                            }
                            return realService.answer(invocation);
                        });
        ReflectionUtils.setField(
                server, SeaTunnelServer.class, "taskExecutionService", intercepted);
    }

    private static boolean isCalledByTaskCheck() {
        return Arrays.stream(Thread.currentThread().getStackTrace())
                .anyMatch(
                        frame ->
                                CheckTaskGroupIsExecutingOperation.class
                                        .getName()
                                        .equals(frame.getClassName()));
    }

    private static TaskExecutionService getTaskExecutionService(HazelcastInstanceImpl worker) {
        SeaTunnelServer server =
                worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getTaskExecutionService();
    }

    private static Set<TaskGroupLocation> getTaskGroupLocations(
            HazelcastInstanceImpl masterNode, long jobId) {
        return getJobMaster(masterNode, jobId).getPhysicalPlan().getPipelineList().stream()
                .flatMap(
                        subPlan ->
                                Stream.concat(
                                        subPlan.getCoordinatorVertexList().stream(),
                                        subPlan.getPhysicalVertexList().stream()))
                .map(PhysicalVertex::getTaskGroupLocation)
                .collect(Collectors.toSet());
    }

    private interface MasterDownScenario {
        void run(MasterDownCluster cluster, long jobId) throws Exception;
    }

    @AllArgsConstructor
    private static final class MasterDownCluster {
        private final HazelcastInstanceImpl activeMaster;
        private final HazelcastInstanceImpl standbyMaster;
        private final List<HazelcastInstanceImpl> workers;
    }

    /**
     * Reads pipeline 1's checkpoint overview from the Hazelcast-backed state store, which is shared
     * by both masters and therefore survives an active-master failover.
     */
    private static PipelineCheckpointOverview getPipelineCheckpointOverview(
            HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointOverview overview =
                server.getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(jobId);
        return overview == null ? null : overview.getPipelines().get(1);
    }

    /**
     * Asserts the Worker's own slot service currently has exactly {@code expectedSlotNum} assigned
     * slots and that every one of them is owned by {@code jobId}.
     */
    private static void assertWorkerSlotsOwnedByJob(
            HazelcastInstanceImpl workerNode, long jobId, int expectedSlotNum) {
        SeaTunnelServer server =
                workerNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        SlotProfile[] assignedSlots = server.getSlotService().getWorkerProfile().getAssignedSlots();
        Assertions.assertEquals(expectedSlotNum, assignedSlots.length);
        for (SlotProfile slot : assignedSlots) {
            Assertions.assertEquals(jobId, slot.getOwnerJobID());
        }
    }

    @Test
    @Disabled
    public void testFor() throws Exception {
        for (int i = 0; i < 200; i++) {
            testStreamJobRestoreInAllNodeDown();
        }
    }

    @Test
    public void testStreamJobRestoreInAllNodeDown() throws Exception {
        String testCaseName = "testStreamJobRestoreInAllNodeDown";
        String testClusterName =
                "SplitClusterFaultToleranceIT_testStreamJobRestoreInAllNodeDown_"
                        + System.currentTimeMillis();
        int testRowNumber = 1000;
        int testParallelism = 6;
        String yaml =
                "hazelcast:\n"
                        + "  cluster-name: "
                        + testClusterName
                        + "\n"
                        + "  network:\n"
                        + "    rest-api:\n"
                        + "      enabled: true\n"
                        + "      endpoint-groups:\n"
                        + "        CLUSTER_WRITE:\n"
                        + "          enabled: true\n"
                        + "    join:\n"
                        + "      tcp-ip:\n"
                        + "        enabled: true\n"
                        + "        member-list:\n"
                        + "          - localhost\n"
                        + "    port:\n"
                        + "      auto-increment: true\n"
                        + "      port-count: 100\n"
                        + "      port: 5801\n"
                        + "  map:\n"
                        + "    engine*:\n"
                        + "      map-store:\n"
                        + "        enabled: true\n"
                        + "        initial-mode: EAGER\n"
                        + "        factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory\n"
                        + "        properties:\n"
                        + "          type: hdfs\n"
                        + "          namespace: /tmp/seatunnel/imap\n"
                        + "          clusterName: "
                        + testClusterName
                        + "\n"
                        + "          fs.defaultFS: file:///\n"
                        + "\n"
                        + "  properties:\n"
                        + "    hazelcast.invocation.max.retry.count: 200\n"
                        + "    hazelcast.tcp.join.port.try.count: 30\n"
                        + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                        + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                        + "    hazelcast.logging.type: log4j2\n"
                        + "    hazelcast.operation.generic.thread.count: 200\n";

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(yaml, testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(yaml, testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(yaml, testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(yaml, testClusterName);

        try {

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName, JobMode.STREAMING, testRowNumber, testParallelism);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(testClusterName);
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, masterNode1Config);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            Long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });

            Thread.sleep(5000);
            // shutdown all node
            workerNode1.shutdown();
            workerNode2.shutdown();
            masterNode1.shutdown();
            masterNode2.shutdown();
            engineClient.close();

            log.warn(
                    "==========================================All node is done========================================");
            Thread.sleep(10000);
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            log.warn(
                    "==========================================All node is start, begin check node size ========================================");
            // waiting all node added to cluster
            HazelcastInstanceImpl restoreFinalNode = masterNode1;
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            4, restoreFinalNode.getCluster().getMembers().size()));

            log.warn(
                    "==========================================All node is running========================================");
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy newClientJobProxy = engineClient.createJobClient().getJobProxy(jobId);
            CompletableFuture<JobStatus> waitForJobCompleteFuture =
                    CompletableFuture.supplyAsync(newClientJobProxy::waitForJobComplete);

            Thread.sleep(10000);

            Awaitility.await()
                    .atMost(100000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long fileLineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        fileLineNumberFromDir);
                                JobStatus jobStatus = null;
                                try {
                                    jobStatus = newClientJobProxy.getJobStatus();
                                } catch (Exception e) {
                                    log.error(ExceptionUtils.getMessage(e));
                                }
                                Assertions.assertEquals(JobStatus.RUNNING, jobStatus);
                                Assertions.assertTrue(fileLineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    100_000L);
            log.warn(
                    "==========================================Cancel Job========================================");
            newClientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, newClientJobProxy.getJobStatus());
                                Assertions.assertTrue(waitForJobCompleteFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, waitForJobCompleteFuture.get());
                            });
            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    60_000L);

        } finally {
            log.warn(
                    "==========================================Clean test resource ========================================");
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (masterNode2 != null) {
                masterNode2.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    @NotNull private static SeaTunnelConfig getSeaTunnelConfig(String yaml, String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        Config hazelcastConfig = Config.loadFromString(yaml);
        hazelcastConfig.setClusterName(testClusterName);
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }

    /**
     * Tight-polls the active master's own in-JVM physical plan for a task vertex sitting in {@link
     * ExecutionState#DEPLOYING} and, the instant one is found, shuts the active master down right
     * there. Used only by {@link #testDeployNotDuplicatedWhenMasterKilledDuringDeploy()} to
     * construct a deterministic master crash inside the narrow window that the deploy-idempotency
     * fix in <a href="https://github.com/apache/seatunnel/pull/10567">#10567</a> guards.
     *
     * @return true if a DEPLOYING vertex was observed and the active master was shut down; false if
     *     no vertex was ever caught DEPLOYING before {@code timeoutSeconds} elapsed
     */
    private static boolean killActiveMasterWhileAnyVertexDeploying(
            HazelcastInstanceImpl activeMaster, long jobId, long timeoutSeconds)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(timeoutSeconds);
        while (System.currentTimeMillis() < deadline) {
            if (activeMaster.getLifecycleService().isRunning()) {
                JobMaster jobMaster = getJobMaster(activeMaster, jobId);
                if (jobMaster != null && jobMaster.getPhysicalPlan() != null) {
                    for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
                        if (isAnyVertexDeploying(subPlan)) {
                            activeMaster.shutdown();
                            return true;
                        }
                    }
                }
            }
            // Deliberately un-sleepy: the vertex state we are racing is gated by a real IMap write
            // plus a real deploy RPC, while this read is a plain in-JVM field access, so polling
            // this tightly costs little and maximizes how many samples land inside the window.
            TimeUnit.MILLISECONDS.sleep(1);
        }
        return false;
    }

    private static boolean isAnyVertexDeploying(SubPlan subPlan) {
        return subPlan.getCoordinatorVertexList().stream()
                        .anyMatch(
                                vertex ->
                                        ExecutionState.DEPLOYING.equals(vertex.getExecutionState()))
                || subPlan.getPhysicalVertexList().stream()
                        .anyMatch(
                                vertex ->
                                        ExecutionState.DEPLOYING.equals(
                                                vertex.getExecutionState()));
    }

    /**
     * Waits for the new active master to finish restoring the job after failover and asserts the
     * recovery was clean: every coordinator and task vertex of every pipeline back to RUNNING, and
     * no pipeline needed more than one restore to get there. A pre-fix deploy-idempotency bug would
     * instead fail the redeployed vertex, which fails its whole pipeline and forces a full pipeline
     * restart, pushing {@link SubPlan#getPipelineRestoreNum()} past 1.
     */
    private static void assertRecoveredWithBoundedPipelineRestore(
            HazelcastInstanceImpl activeMaster, long jobId, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            JobMaster jobMaster = getJobMaster(activeMaster, jobId);
                            Assertions.assertNotNull(
                                    jobMaster,
                                    "Job master should exist on the new active master after "
                                            + "failover");
                            PhysicalPlan physicalPlan = jobMaster.getPhysicalPlan();
                            Assertions.assertNotNull(
                                    physicalPlan, "Physical plan should be rebuilt after failover");
                            Assertions.assertEquals(JobStatus.RUNNING, physicalPlan.getJobStatus());
                            physicalPlan
                                    .getPipelineList()
                                    .forEach(
                                            subPlan -> {
                                                assertAllVertexRunning(subPlan);
                                                Assertions.assertTrue(
                                                        subPlan.getPipelineRestoreNum() <= 1,
                                                        String.format(
                                                                "Pipeline %s required %d restores "
                                                                        + "to recover, expected at "
                                                                        + "most 1; a deploy "
                                                                        + "redeploy race should "
                                                                        + "either need none (worker "
                                                                        + "already running) or "
                                                                        + "exactly one clean "
                                                                        + "restore (worker not yet "
                                                                        + "running), not repeated "
                                                                        + "restarts",
                                                                subPlan.getPipelineLocation(),
                                                                subPlan.getPipelineRestoreNum()));
                                            });
                        });
    }

    private static void assertAllVertexRunning(SubPlan subPlan) {
        subPlan.getCoordinatorVertexList()
                .forEach(SplitClusterFaultToleranceIT::assertVertexRunning);
        subPlan.getPhysicalVertexList().forEach(SplitClusterFaultToleranceIT::assertVertexRunning);
    }

    private static void assertVertexRunning(PhysicalVertex physicalVertex) {
        Assertions.assertEquals(ExecutionState.RUNNING, physicalVertex.getExecutionState());
    }

    private static HazelcastInstanceImpl waitAndFindActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] = findActiveMaster(masterNode1, masterNode2);
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "Should find active master after coordinator initialization");
                        });
        return activeMasterRef[0];
    }

    private static HazelcastInstanceImpl findActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        if (isCoordinatorActive(masterNode1)) {
            return masterNode1;
        }
        if (isCoordinatorActive(masterNode2)) {
            return masterNode2;
        }
        return null;
    }

    /** Waits until a standby master has taken over coordinator activity after a failover. */
    private static void awaitCoordinatorActive(
            HazelcastInstanceImpl masterNode, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(masterNode.getLifecycleService().isRunning());
                            Assertions.assertTrue(
                                    isCoordinatorActive(masterNode),
                                    "Standby master should become active after failover");
                        });
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl masterNode) {
        if (masterNode == null || !masterNode.getLifecycleService().isRunning()) {
            return false;
        }
        SeaTunnelServer server =
                masterNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        try {
            return server.getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    /**
     * Verified-fragile-architecture probe (not a fix regression test): {@link
     * org.apache.seatunnel.engine.server.dag.physical.ResourceUtils#applyResourceForPipeline}
     * throws {@code NoEnoughResourceException} synchronously and immediately if it cannot obtain
     * every slot a pipeline needs in a single pass -- the method has an explicit {@code TODO}
     * acknowledging there is no wait/backoff at that layer. {@link
     * org.apache.seatunnel.engine.server.dag.physical.SubPlan#stateProcess()}'s {@code SCHEDULED}
     * case turns that single exception into one consumed unit of the pipeline's fixed {@code
     * pipelineMaxRestoreNum} (default 3, from {@code job.retry.times}) restore budget, sleeping
     * {@code pipelineRestoreIntervalSeconds} (default 3, from {@code job.retry.interval.seconds})
     * before every restore attempt. A pipeline that races several siblings for a
     * momentarily-shrunken slot pool can therefore burn its entire retry budget on pure allocation
     * timing and permanently fail, even though the contention would have resolved moments later.
     *
     * <p>This test engineers genuine (not lucky/racy) multi-pipeline contention rather than relying
     * on placement luck: the job config declares 4 independent, unrelated FakeSource -> LocalFile
     * chains, so the planner splits them into 4 separate pipelines (SubPlans), each with its own
     * restore budget. Every simple 1-parallelism pipeline here needs exactly 3 slots (1
     * source-enumerator coordinator + 1 sink-committer coordinator -- LocalFile's sink always
     * registers an aggregated file-commit coordinator, independent of is_enable_transaction -- + 1
     * fused reader/writer task group) -- 4 pipelines x 3 slots = 12 total slot demand. Both workers
     * are pinned to a fixed pool (dynamic-slot=false) of 8 slots each: 16 total capacity
     * comfortably admits the initial 12-slot demand (4 spare), but no single 8-slot worker can ever
     * host all 4 pipelines (4 x 3 = 12 > 8: at most 2 full pipelines, using 6 of 8 slots, fit on
     * one worker with only 2 spare -- not enough for a 3rd pipeline's 3 slots). So killing either
     * worker is guaranteed, by construction rather than chance, to strand part of more than one
     * pipeline at once and force them to restore-race the survivor's remaining fixed capacity.
     * Every LocalFile sink also sets is_enable_transaction=true, so a canceled attempt's
     * in-progress writes stay in an uncommitted temp location and never surface in the output
     * directory this test counts -- without that, a stranded pipeline's aborted attempt could leak
     * partial rows into the count and the exact-equality assertion below would be unsound
     * regardless of the restore-budget outcome.
     *
     * <p>Whether today's fixed 9-second guaranteed-sleep budget (3 attempts x 3s, before any real
     * cancel/checkpoint-cancel/resource-release/RPC overhead per attempt) is enough patience for
     * that contention to resolve -- as the deliberately tiny, fast FakeSource pipelines finish and
     * free their slots for whoever is still waiting -- is exactly the open question this test
     * answers empirically: either the job finishes (today's behavior tolerates this contention
     * level) or some pipeline permanently fails with its restore budget exhausted purely on
     * allocation timing (the bug this item describes). Either outcome is a valid, honest finding;
     * this test only documents production behavior and never modifies production code.
     *
     * <p>The assertions below accept both outcomes explicitly instead of hard-gating on {@code
     * FINISHED} alone, so this probe cannot go red simply because the gap it exists to document
     * actually manifested: a {@code FINISHED} job is verified by its exact row count, while a
     * {@code FAILED} job is only accepted as the second finding once its recorded error confirms
     * the failure is this specific {@code NoEnoughResourceException}-driven restore-budget
     * exhaustion, not an unrelated regression. Any other terminal status, or a {@code FAILED} job
     * whose error does not confirm that root cause, still fails the test.
     *
     * <p>Currently disabled, tracked by apache/seatunnel#12202. With {@code ScheduleStrategy.WAIT}
     * set below, the job reliably reaches {@code RUNNING} and the worker kill happens as intended,
     * but the job then never reaches a terminal state: the 5-minute post-kill wait on {@code
     * objectCompletableFuture.isDone()} below times out with an Awaitility {@code
     * ConditionTimeoutException}, and the client's {@code waitForJobCompleteV2()} only resolves
     * minutes later with the job ending in {@code JobStatus.UNKNOWABLE} rather than {@code
     * FINISHED} or {@code FAILED}, on both JDK 8 and JDK 11 (davidzollo/seatunnel CI run
     * 34226272462, attempt 2, on head 40373e75c). That is the engine gap tracked by #12202 -- the
     * CoordinatorService job-scheduling completion chain wedging on the
     * pending-job-schedule-runner, which leaves the job absent from every tracking structure and
     * therefore unknowable to the client -- surfacing inside this probe; it is not a defect of the
     * test, and the test cannot go green until that gap is fixed. Before re-enabling, confirm
     * #12202 is resolved on the target branch and that a run of this test then reaches one of the
     * two accepted terminal outcomes described above within the existing budget.
     */
    @Test
    @Disabled(
            "Tracked by apache/seatunnel#12202: after the worker kill the job ends UNKNOWABLE instead of a terminal state (job-scheduling completion chain wedges); re-enable once #12202 is fixed")
    public void testManyPipelinesRestoreContentionInWorkerDown() throws Exception {
        String testCaseName = "testManyPipelinesRestoreContentionInWorkerDown";
        String testClusterName =
                "SplitClusterFaultToleranceIT_testManyPipelinesRestoreContentionInWorkerDown";
        long testRowNumber = 5000;
        int pipelineNum = 4;
        // Fixed per-worker slot pool (dynamic-slot disabled below makes this a hard ceiling, not
        // a hint). 8 < (pipelineNum * 3 slots-per-pipeline = 12), so a single worker can never
        // host all 4 pipelines -- see the class-level Javadoc above for the full arithmetic.
        int slotNumPerWorker = 8;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);
        for (SeaTunnelConfig workerConfig :
                new SeaTunnelConfig[] {workerNode1Config, workerNode2Config}) {
            workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNumPerWorker);
        }
        // CoordinatorService binds its schedule strategy once, from the active master's own
        // EngineConfig (see CoordinatorService#scheduleStrategy / #isWaitStrategy), so only
        // masterNode1Config -- the only master this test starts -- needs this. The engine
        // default is REJECT, under which a resource pre-application attempt that cannot obtain
        // every slot a pipeline needs in one pass fails the job immediately with no retry (see
        // CoordinatorService#pendingJobSchedule). This job's very first pre-application (12
        // slots across both fresh workers) can transiently race the two workers still
        // registering their slot pools with the master's ResourceManager right after cluster
        // startup, so a partial grant here is possible under CI load. Switching to WAIT makes
        // that first attempt retry (3s sleep + requeue, unconditionally, no attempt cap) instead
        // of failing terminally, so the job reliably reaches RUNNING and this test can exercise
        // its actual target scenario: post-worker-kill restore contention over the fixed 8-slot
        // survivor pool, using the still-tight 12-of-16 slot budget described in the class-level
        // Javadoc above. This is unrelated to, and does not fix or mask, the separate confirmed
        // engine gap in CoordinatorService's job-scheduling epoch handling (silent job loss on
        // scheduler-epoch changes under REJECT, see pendingJobSchedule's own Javadoc) -- that gap
        // is tracked and handled independently of this test.
        masterNode1Config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            // waiting all node added to cluster (1 master + 2 workers)
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            log.warn(
                    "===================================All node is running==========================");
            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createManyPipelineTestResources(testCaseName, testRowNumber, pipelineNum);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            // Catch the job genuinely mid-flight (all 4 pipelines deployed and running across
            // both workers) before killing a worker. A tight poll minimizes the race against
            // these deliberately tiny/fast pipelines finishing on their own before we can react;
            // JobStatus only reaches RUNNING after every pipeline's own DEPLOYING step succeeds,
            // so by the time this is observed all 12 slots are already assigned on real workers.
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            CompletableFuture<JobResult> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobCompleteV2);

            // Kill one worker while several pipelines are running on it: every pipeline that had
            // any slot on this worker (coordinator or task group) must release ALL of its slots,
            // not just the lost one, and restore-race the survivor's fixed 8-slot pool.
            log.warn(
                    "=====================================shutdown workerNode1=================================");
            workerNode1.shutdown();

            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            // Generous terminal-state budget: pipelineMaxRestoreNum(3) *
            // pipelineRestoreIntervalSeconds(3) = 9s of guaranteed sleep alone is the theoretical
            // floor; real cancel/checkpoint-cancel/resource-release/RPC overhead per attempt (plus
            // this being a shared CI runner) makes the actual wall-clock budget considerably
            // larger, so this timeout is generous on purpose in both directions.
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));

            JobResult jobResult = objectCompletableFuture.get();
            JobStatus finalStatus = jobResult.getStatus();
            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            log.warn(
                    "==================final job status: {}, output line count: {}, error: {}==================",
                    finalStatus,
                    fileLineNumberFromDir,
                    jobResult.getError());

            // Both terminal outcomes documented in the class-level Javadoc above are accepted as
            // valid findings here -- this probe is not a hard regression gate on a single required
            // outcome, so it must not go red simply because the gap it exists to document actually
            // manifested:
            // 1) FINISHED: today's restore budget tolerated this contention level. Every row from
            //    every pipeline must be present, since every sink has is_enable_transaction=true,
            //    which guarantees a stranded/canceled attempt cannot have leaked partial output
            //    into this same count.
            // 2) FAILED with a NoEnoughResourceException surfacing in the job's recorded error: the
            //    documented gap actually manifested and some pipeline burned its entire restore
            //    budget purely on ResourceUtils#applyResourceForPipeline's synchronous,
            //    backoff-free allocation racing its siblings. This is only accepted once the error
            //    confirms that exact root cause, so this probe can never silently swallow an
            //    unrelated regression (e.g. a NullPointerException elsewhere) as if it were the
            //    finding it documents.
            // Any other terminal status, or a FAILED job whose error does not confirm the
            // NoEnoughResourceException root cause, is not one of the two documented findings and
            // still fails the test below.
            if (finalStatus == JobStatus.FINISHED) {
                log.warn(
                        "==========Finding: contention resolved within the restore budget, job FINISHED==========");
                Assertions.assertEquals(testRowNumber * pipelineNum, fileLineNumberFromDir);
            } else if (finalStatus == JobStatus.FAILED
                    && jobResult.getError() != null
                    && jobResult.getError().contains("NoEnoughResourceException")) {
                log.warn(
                        "==========Finding: a pipeline permanently failed with its restore budget exhausted purely on allocation timing, as this probe documents==========");
            } else {
                Assertions.fail(
                        "Unexpected terminal outcome, neither documented finding occurred: status="
                                + finalStatus
                                + ", error="
                                + jobResult.getError());
            }
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }

            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    /**
     * Guards the survivor's slot accounting and the scheduler's responsiveness for new work while a
     * multi-pipeline job restores under fixed-slot contention after a worker loss.
     *
     * <p><b>The contract under test.</b> This test reuses the engineered contention scenario of
     * {@link #testManyPipelinesRestoreContentionInWorkerDown()}: a 4-pipeline job needs 12 slots on
     * two fixed-slot-8 workers, so killing one worker strands parts of more than one pipeline and
     * forces them to restore-race the survivor's 8 slots. While that restore contention runs --
     * including the known stale-slot restore attempts -- two engine properties must hold:
     *
     * <ol>
     *   <li>the survivor's fixed pool stays internally consistent at every instant: every slot is
     *       either assigned or unassigned, so the pool can never over-admit a restoring pipeline
     *       onto a slot another task group owns, and it can never silently lose capacity either;
     *   <li>the shared scheduling path keeps serving new submissions: once the healthy sibling
     *       pipelines have finished and freed room, a freshly submitted one-pipeline job must be
     *       admitted and run to {@code FINISHED} with its full output, even while the first job's
     *       remaining pipelines are still restoring (or stalled).
     * </ol>
     *
     * <p><b>Why this boundary has real regression risk.</b> The restore-contention window is
     * exactly where the engine has been fragile: a restoring pipeline can attempt to deploy onto a
     * slot profile the worker already released (apache/seatunnel#12509), and the resulting failed
     * deployments wait out an untimed deploy RPC while holding the pipeline monitor. The historical
     * fear captured by apache/seatunnel#12202 is the blast radius of that fragility: one unhealthy
     * job freezing scheduling for the whole cluster, or the contention silently eroding the
     * survivor's usable capacity so later jobs starve on a partly idle cluster. Both failures are
     * invisible to the first job's status alone -- it reports a healthy {@code RUNNING} either way
     * -- and only a live pool-identity observation and a second job's admission expose them.
     *
     * <p><b>Why the existing coverage does not reach it.</b> {@code ConcurrentJobAdmissionIT}
     * samples pool identity during two jobs competing for admission, but never during a worker-loss
     * restore, which drives slots through release, re-apply and stale-profile rejection instead of
     * a clean first grant. The worker-down tests ({@code testBatchJobRestoreIn2NodeWorkerDown} and
     * the split-cluster family) assert only the single damaged job's data outcome; none of them
     * submits a new job while the damaged one is still mid-restore, and none observes the
     * survivor's pool identity during the contention. {@code PendingJobWorkerJoinAdmissionIT}
     * admits a queued job when a worker joins, which is capacity growth rather than the
     * release/re-request churn of a restore.
     *
     * <p><b>What this test does not assert.</b> The first job's own terminal state is deliberately
     * not asserted: on current dev it resolves to {@code FINISHED} with exact data in most runs,
     * but the restore path can still stall for minutes (tracked by #12202/#12509), and pinning that
     * resolution is the job of the disabled contention probe above once its gap is fixed. The first
     * job is only torn down with the cluster in the {@code finally} block.
     */
    @Test
    public void testSurvivorPoolAndSchedulerStayHealthyDuringRestoreContention() throws Exception {
        String testCaseName = "testSurvivorPoolAndSchedulerStayHealthyDuringRestoreContention";
        String testClusterName =
                "SplitClusterFaultToleranceIT_testSurvivorPoolAndSchedulerStayHealthy";
        long contentionRowNumber = 5000;
        int pipelineNum = 4;
        int slotNumPerWorker = 8;
        long probeRowNumber = 100;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl workerNode1 = null;
        HazelcastInstanceImpl workerNode2 = null;
        SeaTunnelClient engineClient = null;
        SeaTunnelClient probeClient = null;
        SlotPoolIdentitySampler sampler = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode2Config = getSeaTunnelConfig(testClusterName);
        for (SeaTunnelConfig workerConfig :
                new SeaTunnelConfig[] {workerNode1Config, workerNode2Config}) {
            workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNumPerWorker);
        }
        masterNode1Config.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);
            workerNode2 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode2Config);

            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            HazelcastInstanceImpl survivor = workerNode2;

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> contentionResources =
                    createManyPipelineTestResources(testCaseName, contentionRowNumber, pipelineNum);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment contentionEnv =
                    engineClient.createExecutionContext(
                            contentionResources.getRight(), jobConfig, seaTunnelConfig);
            ClientJobProxy contentionJob = contentionEnv.execute();

            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, contentionJob.getJobStatus()));

            // Pin the precondition: the full 12-slot demand is genuinely live on the two workers
            // before the kill, so the restore contention afterwards is real rather than an
            // artifact of a half-admitted job.
            Assertions.assertEquals(
                    pipelineNum * 3,
                    liveWorkerProfile(workerNode1).getAssignedSlots().length
                            + liveWorkerProfile(workerNode2).getAssignedSlots().length,
                    "the contention job should hold its full slot demand before the kill");

            // The sampler turns a transient over-admission or a lost slot into a deterministic
            // assertion instead of a race the final state could hide.
            sampler = new SlotPoolIdentitySampler(survivor, slotNumPerWorker);
            sampler.start();
            sampler.awaitFirstSample();

            log.warn(
                    "=====================================shutdown workerNode1=================================");
            workerNode1.shutdown();

            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            // Wait until the healthy sibling pipelines have finished and left room on the
            // survivor for a one-pipeline probe job (3 slots: enumerator, committer, and the
            // fused reader/writer group). This is the engine still making progress on the parts
            // of the damaged job that are healthy.
            Awaitility.await()
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            liveWorkerProfile(survivor).getUnassignedSlots().length
                                                    >= 3,
                                            "the survivor should free room for the probe job "
                                                    + "once healthy pipelines finish"));

            // Submit the probe while the contention job is still unresolved: the shared
            // scheduling path must keep serving new submissions through the whole window.
            String probeCaseName = testCaseName + "-probe";
            ImmutablePair<String, String> probeResources =
                    createTestResources(probeCaseName, JobMode.BATCH, probeRowNumber, 1);
            JobConfig probeJobConfig = new JobConfig();
            probeJobConfig.setName(probeCaseName);
            probeClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment probeEnv =
                    probeClient.createExecutionContext(
                            probeResources.getRight(), probeJobConfig, seaTunnelConfig);
            ClientJobProxy probeJob = probeEnv.execute();
            log.warn(
                    "probe job {} submitted while the contention job is {}",
                    probeJob.getJobId(),
                    contentionJob.getJobStatus());

            Awaitility.await()
                    .atMost(240000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FINISHED, probeJob.getJobStatus()));

            Assertions.assertEquals(
                    probeRowNumber,
                    FileUtils.getFileLineNumberFromDir(probeResources.getLeft()).longValue(),
                    "the probe job must write its full output");

            sampler.stop();
            sampler.assertNoAnomalies();
            log.warn(
                    "probe job finished with {} rows while the contention job is {}",
                    probeRowNumber,
                    contentionJob.getJobStatus());
        } finally {
            if (sampler != null) {
                sampler.stop();
            }
            if (engineClient != null) {
                engineClient.close();
            }
            if (probeClient != null) {
                probeClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (workerNode1 != null) {
                workerNode1.shutdown();
            }
            if (workerNode2 != null) {
                workerNode2.shutdown();
            }
        }
    }

    /**
     * Samples the survivor worker's live fixed pool while the restore contention runs. A fixed pool
     * owns exactly {@code poolSize} slots, every one of which is either assigned or unassigned, so
     * any sample that breaks that identity is a live over-admission (two task groups booked onto
     * one slot) or a capacity leak (a slot in neither map).
     */
    private static final class SlotPoolIdentitySampler {

        private static final long SAMPLE_INTERVAL_MILLIS = 20L;

        private final HazelcastInstanceImpl worker;
        private final int poolSize;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private final AtomicLong samples = new AtomicLong();
        private final CountDownLatch firstSample = new CountDownLatch(1);
        private Thread thread;

        SlotPoolIdentitySampler(HazelcastInstanceImpl worker, int poolSize) {
            this.worker = worker;
            this.poolSize = poolSize;
        }

        void start() {
            thread = new Thread(this::loop, "restore-contention-slot-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        /** Waits until the sampler has observed the pool at least once. */
        void awaitFirstSample() {
            try {
                Assertions.assertTrue(
                        firstSample.await(10000, TimeUnit.MILLISECONDS),
                        "The slot sampler did not produce a sample");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                Assertions.fail("Interrupted while waiting for the first slot sample", e);
            }
        }

        private void loop() {
            while (running.get()) {
                try {
                    WorkerProfile profile = liveWorkerProfile(worker);
                    int assigned = profile.getAssignedSlots().length;
                    int unassigned = profile.getUnassignedSlots().length;
                    if (assigned + unassigned != poolSize) {
                        anomalies.add(
                                "slot accounting lost or duplicated capacity: assigned="
                                        + assigned
                                        + ", unassigned="
                                        + unassigned
                                        + ", expected total="
                                        + poolSize);
                    }
                    samples.incrementAndGet();
                    firstSample.countDown();
                    Thread.sleep(SAMPLE_INTERVAL_MILLIS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Throwable t) {
                    anomalies.add("slot sampler failed: " + t);
                    return;
                }
            }
        }

        void stop() {
            running.set(false);
            Thread current = thread;
            if (current != null) {
                current.interrupt();
                try {
                    current.join(TimeUnit.SECONDS.toMillis(5L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        void assertNoAnomalies() {
            Assertions.assertTrue(
                    samples.get() > 0, "The slot sampler did not observe the fixed pool at all");
            Assertions.assertTrue(
                    anomalies.isEmpty(),
                    "The survivor's fixed pool was inconsistent during restore contention: "
                            + anomalies);
        }
    }

    /** Reads a worker's live slot pool through its in-JVM slot service. */
    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl worker) {
        SeaTunnelServer server =
                worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    /**
     * Create the test job config file based on {@code
     * cluster_batch_fake_to_localfile_slot_contention_template.conf}, which declares {@code
     * pipelineNum} independent (unrelated) FakeSource -> LocalFile chains so the planner splits
     * them into that many separate pipelines/SubPlans. It deletes the test sink target path before
     * returning the final job config file path, matching the sibling {@code createTestResources}
     * helpers in this class.
     *
     * @param testCaseName testCaseName, also used as the sink output directory name
     * @param rowNumber row.num for every FakeSource (parallelism is fixed at 1 in the template)
     * @param pipelineNum number of independent pipelines the template declares; must match the
     *     template file's actual source/sink count since this method only substitutes values, it
     *     does not generate the template's pipeline count
     */
    private ImmutablePair<String, String> createManyPipelineTestResources(
            @NonNull String testCaseName, long rowNumber, int pipelineNum) throws IOException {
        checkArgument(rowNumber > 0, "rowNumber must greater than 0");
        checkArgument(pipelineNum > 0, "pipelineNum must greater than 0");
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_TEST_CASE_NAME, testCaseName);
        valueMap.put(DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM, String.valueOf(rowNumber));

        String targetDir = "/tmp/hive/warehouse/" + testCaseName;
        targetDir = targetDir.replace("/", File.separator);

        // clear target dir before test
        FileUtils.createNewDir(targetDir);

        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(
                "cluster_batch_fake_to_localfile_slot_contention_template.conf",
                valueMap,
                targetConfigFilePath);

        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }
}
