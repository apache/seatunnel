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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.connectors.seatunnel.file.local.config.LocalFileHadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.local.sink.LocalFileSink;
import org.apache.seatunnel.connectors.seatunnel.file.local.sink.LocalFileSinkFactory;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.file.sink.commit.FileSinkAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.file.sink.state.FileSinkState;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.ImmutablePair;

import com.google.auto.service.AutoService;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import com.hazelcast.spi.impl.operationservice.impl.OperationServiceImpl;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

/**
 * Regression test for <a href="https://github.com/apache/seatunnel/issues/14364">#14364</a>: the
 * active master is lost while a batch job is running. After the new master takes over, the
 * destination must contain exactly the source rows: none missing and none written twice.
 */
public class SplitClusterBatchCommitMasterSwitchIT {

    private static final String JOB_CONFIG_TEMPLATE =
            "batch_localfile_to_localfile_commit_master_switch_template.conf";

    private static final String DYNAMIC_SINK_PLUGIN = "dynamic_sink_plugin";

    /**
     * The active master is killed while the job is still reading.
     *
     * <p>At that moment all tasks are RUNNING and the destination is still empty. The new master
     * must let the job go on, so that every source row is published exactly once.
     */
    @Test
    public void testMasterDownWhileReading() throws Exception {
        String testCaseName = "testMasterDownWhileReading";
        String testClusterName = "SplitClusterBatchCommitMasterSwitchIT_testMasterDownWhileReading";
        // About 10 seconds of reading, see read_limit.rows_per_second in the job config.
        List<String> expectedRows = createRows(5000);
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);

        try {
            // masterNode1 is active before masterNode2 joins, so masterNode2 is the standby
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            awaitCoordinatorActive(masterNode1);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, "LocalFile", expectedRows);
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

            awaitTaskStatesOnWorker(
                    masterNode1,
                    workerNode1,
                    clientJobProxy.getJobId(),
                    states -> states.stream().allMatch(ExecutionState.RUNNING::equals));

            // crash the active master, without a graceful shutdown
            Assertions.assertFalse(objectCompletableFuture.isDone());
            Assertions.assertEquals(
                    Collections.emptyList(), readSortedRows(testResources.getLeft()));
            masterNode1.getLifecycleService().terminate();
            awaitCoordinatorActive(masterNode2);

            Awaitility.await()
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));
            Assertions.assertEquals(JobStatus.FINISHED, objectCompletableFuture.get());
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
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
     * The active master is killed after the rows are written to the destination, but before the job
     * is finished.
     *
     * <p>At that moment the destination already has all source rows. Every task is FINISHED except
     * the sink committer: it has published the rows, but the test holds it in close(), so it has
     * not reported FINISHED to the master yet. The new master must only finish the job. If it ran
     * the pipeline again, the rows would be published a second time.
     */
    @Test
    public void testMasterDownAfterRowsPublished() throws Exception {
        String testCaseName = "testMasterDownAfterRowsPublished";
        String testClusterName =
                "SplitClusterBatchCommitMasterSwitchIT_testMasterDownAfterRowsPublished";
        List<String> expectedRows = createRows(1000);
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);

        PublishedLocalFileHoldSinkFactory.hold();
        try {
            // masterNode1 is active before masterNode2 joins, so masterNode2 is the standby
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            awaitCoordinatorActive(masterNode1);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            PublishedLocalFileHoldSinkFactory.IDENTIFIER,
                            expectedRows);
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

            // only the committer is still running, it published the rows and waits in close()
            awaitTaskStatesOnWorker(
                    masterNode1,
                    workerNode1,
                    clientJobProxy.getJobId(),
                    states ->
                            Collections.frequency(states, ExecutionState.RUNNING) == 1
                                    && Collections.frequency(states, ExecutionState.FINISHED)
                                            == states.size() - 1);

            // crash the active master, without a graceful shutdown
            Assertions.assertFalse(objectCompletableFuture.isDone());
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
            masterNode1.getLifecycleService().terminate();
            awaitCoordinatorActive(masterNode2);

            // let the committer finish only after the new master has restored the pipeline
            HazelcastInstanceImpl newMaster = masterNode2;
            long jobId = clientJobProxy.getJobId();
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .until(() -> getSubPlan(newMaster, jobId).isRunning);
            PublishedLocalFileHoldSinkFactory.release();

            Awaitility.await()
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));
            Assertions.assertEquals(JobStatus.FINISHED, objectCompletableFuture.get());
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
        } finally {
            PublishedLocalFileHoldSinkFactory.release();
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
     * The active master is killed after the rows are written to the destination and all tasks are
     * finished on the worker, but before the FINISHED messages reach it.
     *
     * <p>The messages are blocked until the end of the test, so the new master never gets them
     * either. It must ask the worker for the task states and finish the job, without running the
     * pipeline again.
     */
    @Test
    public void testFinishedStatusReachesNewMasterLate() throws Exception {
        String testCaseName = "testFinishedStatusReachesNewMasterLate";
        String testClusterName =
                "SplitClusterBatchCommitMasterSwitchIT_testFinishedStatusReachesNewMasterLate";
        List<String> expectedRows = createRows(1000);
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode2Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);

        AtomicBoolean holdTaskStates = new AtomicBoolean(true);
        AtomicInteger heldMessages = new AtomicInteger();
        try {
            // masterNode1 is active before masterNode2 joins, so masterNode2 is the standby
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            awaitCoordinatorActive(masterNode1);

            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalNode.getCluster().getMembers().size()));

            holdTaskStates(workerNode1, holdTaskStates, heldMessages);

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, "LocalFile", expectedRows);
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

            // all tasks are finished on the worker, but the active master does not know it
            awaitTaskStatesOnWorker(
                    masterNode1,
                    workerNode1,
                    clientJobProxy.getJobId(),
                    states -> states.stream().allMatch(ExecutionState.FINISHED::equals));

            // crash the active master, without a graceful shutdown
            Assertions.assertFalse(objectCompletableFuture.isDone());
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(heldMessages.get() > 0));
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
            masterNode1.getLifecycleService().terminate();
            awaitCoordinatorActive(masterNode2);

            // the messages are still held, so the new master must get the states from the worker

            Awaitility.await()
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));
            Assertions.assertEquals(JobStatus.FINISHED, objectCompletableFuture.get());
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
        } finally {
            holdTaskStates.set(false);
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
     * There is only one master, and publishing the rows fails once.
     *
     * <p>The master must restore the pipeline and publish again, so that the job still finishes
     * with exactly the source rows.
     */
    @Test
    public void testPublishFailsOnceWithoutStandbyMaster() throws Exception {
        String testCaseName = "testPublishFailsOnceWithoutStandbyMaster";
        String testClusterName =
                "SplitClusterBatchCommitMasterSwitchIT_testPublishFailsOnceWithoutStandbyMaster";
        List<String> expectedRows = createRows(1000);
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);

        PublishedLocalFileHoldSinkFactory.failCommits(1);
        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            awaitCoordinatorActive(masterNode1);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            PublishedLocalFileHoldSinkFactory.IDENTIFIER,
                            expectedRows);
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
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));
            Assertions.assertEquals(1, PublishedLocalFileHoldSinkFactory.failedCommits());
            Assertions.assertEquals(JobStatus.FINISHED, objectCompletableFuture.get());
            Assertions.assertEquals(expectedRows, readSortedRows(testResources.getLeft()));
        } finally {
            PublishedLocalFileHoldSinkFactory.failCommits(0);
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }
        }
    }

    /**
     * There is only one master, and publishing the rows always fails.
     *
     * <p>The job must end as FAILED once the retries are used up. It must not be reported as
     * FINISHED while the destination is empty.
     */
    @Test
    public void testPublishAlwaysFailsWithoutStandbyMaster() throws Exception {
        String testCaseName = "testPublishAlwaysFailsWithoutStandbyMaster";
        String testClusterName =
                "SplitClusterBatchCommitMasterSwitchIT_testPublishAlwaysFailsWithoutStandbyMaster";
        List<String> expectedRows = createRows(1000);
        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl workerNode1 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig masterNode1Config = getSeaTunnelConfig(testClusterName);
        SeaTunnelConfig workerNode1Config = getSeaTunnelConfig(testClusterName);

        PublishedLocalFileHoldSinkFactory.failCommits(Integer.MAX_VALUE);
        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            awaitCoordinatorActive(masterNode1);

            workerNode1 = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNode1Config);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = masterNode1;
            Awaitility.await()
                    .atMost(30000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            PublishedLocalFileHoldSinkFactory.IDENTIFIER,
                            expectedRows);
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
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(objectCompletableFuture.isDone()));
            Assertions.assertTrue(PublishedLocalFileHoldSinkFactory.failedCommits() > 1);
            Assertions.assertEquals(JobStatus.FAILED, objectCompletableFuture.get());
            Assertions.assertEquals(
                    Collections.emptyList(), readSortedRows(testResources.getLeft()));
        } finally {
            PublishedLocalFileHoldSinkFactory.failCommits(0);
            if (engineClient != null) {
                engineClient.close();
            }

            if (masterNode1 != null) {
                masterNode1.shutdown();
            }

            if (workerNode1 != null) {
                workerNode1.shutdown();
            }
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

    /** Creates the source rows 1 to rowNumber, sorted as text like {@link #readSortedRows}. */
    private static List<String> createRows(long rowNumber) {
        return LongStream.rangeClosed(1, rowNumber)
                .mapToObj(String::valueOf)
                .sorted()
                .collect(Collectors.toList());
    }

    /**
     * Writes the source file and the job config file, and clears the sink directory.
     *
     * @return the sink directory and the job config file path
     */
    private static ImmutablePair<String, String> createTestResources(
            String testCaseName, String sinkPlugin, List<String> sourceRows) throws IOException {
        String sourceDir = "/tmp/seatunnel_e2e_input/" + testCaseName;
        String targetDir = "/tmp/hive/warehouse/" + testCaseName;
        FileUtils.createNewDir(sourceDir);
        FileUtils.createNewDir(targetDir);
        Files.write(Paths.get(sourceDir, "input.txt"), sourceRows);

        String targetConfigFilePath = "/tmp/test_conf/" + testCaseName + ".conf";
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(SplitClusterFaultToleranceIT.DYNAMIC_TEST_CASE_NAME, testCaseName);
        valueMap.put(DYNAMIC_SINK_PLUGIN, sinkPlugin);
        TestUtils.createTestConfigFileFromTemplate(
                JOB_CONFIG_TEMPLATE, valueMap, targetConfigFilePath);
        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    /** Waits until the states of all tasks, as saved on the worker, match the condition. */
    private static void awaitTaskStatesOnWorker(
            HazelcastInstanceImpl masterNode,
            HazelcastInstanceImpl workerNode,
            long jobId,
            Predicate<List<ExecutionState>> condition) {
        Awaitility.await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                // the tasks may not be deployed yet
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            SubPlan subPlan = getSubPlan(masterNode, jobId);
                            List<PhysicalVertex> tasks =
                                    new ArrayList<>(subPlan.getCoordinatorVertexList());
                            tasks.addAll(subPlan.getPhysicalVertexList());
                            List<ExecutionState> states = new ArrayList<>();
                            for (PhysicalVertex task : tasks) {
                                states.add(
                                        getServer(workerNode)
                                                .getTaskExecutionService()
                                                .getExecutionContext(task.getTaskGroupLocation())
                                                .getState());
                            }
                            Assertions.assertTrue(
                                    condition.test(states), "Task states on worker: " + states);
                        });
    }

    /**
     * Keeps the task states sent by the worker from reaching any master while hold is true. The
     * worker sees each message fail and sends it again after 1 second.
     */
    private static void holdTaskStates(
            HazelcastInstanceImpl workerNode, AtomicBoolean hold, AtomicInteger heldMessages)
            throws Exception {
        InvocationFuture<Object> failedMessage = Mockito.mock(InvocationFuture.class);
        Mockito.when(failedMessage.get())
                .thenThrow(
                        new ExecutionException(
                                new SeaTunnelEngineException("The test holds the task states")));
        InvocationBuilder heldInvocation = Mockito.mock(InvocationBuilder.class);
        Mockito.when(heldInvocation.invoke()).thenReturn(failedMessage);

        NodeEngineImpl nodeEngine = Mockito.spy(workerNode.node.getNodeEngine());
        OperationServiceImpl operationService = Mockito.spy(nodeEngine.getOperationService());
        Mockito.doReturn(operationService).when(nodeEngine).getOperationService();
        Mockito.doAnswer(
                        invocation -> {
                            if (hold.get()) {
                                heldMessages.incrementAndGet();
                                return heldInvocation;
                            }
                            return invocation.callRealMethod();
                        })
                .when(operationService)
                .createInvocationBuilder(
                        Mockito.anyString(),
                        Mockito.any(NotifyTaskStatusOperation.class),
                        Mockito.any(Address.class));
        ReflectionUtils.setField(
                getServer(workerNode).getTaskExecutionService(), "nodeEngine", nodeEngine);
    }

    private static SubPlan getSubPlan(HazelcastInstanceImpl masterNode, long jobId) {
        return getServer(masterNode)
                .getCoordinatorService()
                .getJobMaster(jobId)
                .getPhysicalPlan()
                .getPipelineList()
                .get(0);
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl masterNode) {
        Awaitility.await()
                .atMost(60000, TimeUnit.MILLISECONDS)
                .ignoreException(SeaTunnelEngineException.class)
                .until(() -> getServer(masterNode).getCoordinatorService().isCoordinatorActive());
    }

    private static SeaTunnelServer getServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /** Reads all rows written by the sink, sorted so that they can be compared with the source. */
    private static List<String> readSortedRows(String dir) throws IOException {
        List<Path> files;
        try (Stream<Path> paths = Files.walk(Paths.get(dir))) {
            files =
                    paths.filter(Files::isRegularFile)
                            .filter(path -> !path.toString().endsWith(".crc"))
                            .collect(Collectors.toList());
        }
        List<String> rows = new ArrayList<>();
        for (Path file : files) {
            rows.addAll(Files.readAllLines(file));
        }
        Collections.sort(rows);
        return rows;
    }

    /**
     * Test-only LocalFile sink whose committer waits in {@code close()} until the test releases it.
     * The committer only closes after its commit succeeded, so the files are already published
     * while the committer task, and with it the job, is still running.
     *
     * <p>It can also fail the commit, see {@link #failCommits(int)}.
     */
    @AutoService(Factory.class)
    public static class PublishedLocalFileHoldSinkFactory extends LocalFileSinkFactory {

        public static final String IDENTIFIER = "PublishedLocalFileHoldTest";

        /** The cluster runs in the test JVM, so a static latch is shared with the committer. */
        private static volatile CountDownLatch latch = new CountDownLatch(0);

        /** Makes the committer wait in close() until {@link #release()} is called. */
        public static void hold() {
            latch = new CountDownLatch(1);
        }

        public static void release() {
            latch.countDown();
        }

        private static final AtomicInteger COMMITS_TO_FAIL = new AtomicInteger();

        private static final AtomicInteger FAILED_COMMITS = new AtomicInteger();

        /** Makes the next commits fail before any file is published. Use 0 to stop failing. */
        public static void failCommits(int times) {
            COMMITS_TO_FAIL.set(times);
            FAILED_COMMITS.set(0);
        }

        /** Number of commits that failed since the last call of {@link #failCommits(int)}. */
        public static int failedCommits() {
            return FAILED_COMMITS.get();
        }

        @Override
        public String factoryIdentifier() {
            return IDENTIFIER;
        }

        @Override
        public TableSink<SeaTunnelRow, FileSinkState, FileCommitInfo, FileAggregatedCommitInfo>
                createSink(TableSinkFactoryContext context) {
            return () -> new HoldSink(context.getOptions(), context.getCatalogTable());
        }

        private static class HoldSink extends LocalFileSink {

            private HoldSink(ReadonlyConfig readonlyConfig, CatalogTable catalogTable) {
                super(readonlyConfig, catalogTable);
            }

            @Override
            public Optional<SinkAggregatedCommitter<FileCommitInfo, FileAggregatedCommitInfo>>
                    createAggregatedCommitter() {
                return Optional.of(new HoldCommitter());
            }
        }

        private static class HoldCommitter extends FileSinkAggregatedCommitter {

            private HoldCommitter() {
                super(new LocalFileHadoopConf());
            }

            @Override
            public List<FileAggregatedCommitInfo> commit(
                    List<FileAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
                if (!aggregatedCommitInfos.isEmpty()
                        && COMMITS_TO_FAIL.getAndUpdate(times -> Math.max(0, times - 1)) > 0) {
                    FAILED_COMMITS.incrementAndGet();
                    // like the real committer, return what could not be published
                    return aggregatedCommitInfos;
                }
                return super.commit(aggregatedCommitInfos);
            }

            @Override
            public void close() throws IOException {
                try {
                    // the time limit only keeps a broken test from blocking the task forever
                    latch.await(5, TimeUnit.MINUTES);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                super.close();
            }
        }
    }
}
