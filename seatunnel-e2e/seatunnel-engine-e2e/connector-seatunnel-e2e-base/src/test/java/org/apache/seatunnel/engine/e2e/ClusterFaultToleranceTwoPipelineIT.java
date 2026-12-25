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
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.PipelineStatus;
import org.apache.seatunnel.engine.e2e.siblingrestore.RetryableFailureGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.ImmutablePair;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

/**
 * Cluster fault tolerance test. Test the job which have two pipelines can recovery capability and
 * data consistency assurance capability in case of cluster node failure
 */
@Slf4j
public class ClusterFaultToleranceTwoPipelineIT {

    public static final String TEST_TEMPLATE_FILE_NAME =
            "cluster_batch_fake_to_localfile_two_pipeline_template.conf";

    /**
     * Two independent pipelines: table_healthy is an ordinary bounded FakeSource -> LocalFile
     * pipeline, table_doomed's Assert sink always throws so its pipeline permanently fails. Used by
     * {@link #testOneUnrecoverablePipelineForceCancelsHealthySiblingPipeline()}.
     */
    public static final String ONE_PIPELINE_PERMANENTLY_FAILED_TEMPLATE_FILE_NAME =
            "cluster_batch_one_pipeline_permanently_failed_template.conf";

    /**
     * Two independent pipelines: table_healthy is an ordinary bounded FakeSource -> LocalFile
     * pipeline, table_flaky's test-only sink blocks on its first row until the test has observed
     * table_healthy FINISHED and then throws exactly once. Used by {@link
     * #testRecoverablePipelineFailureRestoresOnlyThatPipeline()}.
     */
    public static final String ONE_PIPELINE_RETRYABLE_FAILED_TEMPLATE_FILE_NAME =
            "cluster_batch_one_pipeline_retryable_failed_template.conf";

    public static final String DYNAMIC_TEST_CASE_NAME = "dynamic_test_case_name";

    public static final String DYNAMIC_JOB_MODE = "dynamic_job_mode";

    public static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";

    public static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    @Test
    public void testTwoPipelineBatchJobRunOkIn2Node() throws Exception {
        String testCaseName = "testTwoPipelineBatchJobRunOkIn2Node";
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineBatchJobRunOkIn2Node";
        long testRowNumber = 1000;
        int testParallelism = 6;

        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.BATCH,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================={}=================================\n",
                                        FileUtils.getFileLineNumberFromDir(
                                                testResources.getLeft()));
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(testRowNumber * testParallelism * 2, fileLineNumberFromDir);
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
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
            @NonNull String testCaseName,
            @NonNull JobMode jobMode,
            long rowNumber,
            int parallelism,
            @NonNull String templateFileName)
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
                templateFileName, valueMap, targetConfigFilePath);

        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    @Test
    public void testTwoPipelineStreamJobRunOkIn2Node() throws Exception {
        String testCaseName = "testTwoPipelineStreamJobRunOkIn2Node";
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineStreamJobRunOkIn2Node";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.STREAMING,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            clientJobProxy.getJobStatus().ordinal()
                                                    >= JobStatus.RUNNING.ordinal()));
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            Awaitility.await()
                    .atMost(5, TimeUnit.MINUTES)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertEquals(
                                        testRowNumber * testParallelism * 2, lineNumberFromDir);
                            });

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

            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(testRowNumber * testParallelism * 2, fileLineNumberFromDir);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    @Test
    public void testTwoPipelineBatchJobRestoreIn2NodeWorkerDown() throws Exception {
        String testCaseName = "testTwoPipelineBatchJobRestoreIn2NodeWorkerDown";
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineBatchJobRestoreIn2NodeWorkerDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.BATCH,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });
            // In the restore case, ensure that JabStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown on worker node
            node2.shutdown();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================={}=================================\n",
                                        FileUtils.getFileLineNumberFromDir(
                                                testResources.getLeft()));
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism * 2,
                    testRowNumber,
                    60_000L);
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    @Test
    @Disabled
    public void testFor() throws Exception {
        for (int i = 0; i < 200; i++) {
            testTwoPipelineStreamJobRestoreIn2NodeMasterDown();
        }
    }

    @Test
    public void testTwoPipelineStreamJobRestoreIn2NodeWorkerDown() throws Exception {
        String testCaseName = "testTwoPipelineStreamJobRestoreIn2NodeWorkerDown";
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineStreamJobRestoreIn2NodeWorkerDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.STREAMING,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });
            // In the restore case, ensure that JabStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(() -> clientJobProxy.waitForJobComplete());

            Thread.sleep(5000);
            // shutdown on worker node
            node2.shutdown();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism * 2,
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
                    testRowNumber * testParallelism * 2,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    @Test
    public void testTwoPipelineBatchJobRestoreIn2NodeMasterDown() throws Exception {
        String testCaseName =
                "testTwoPipelineBatchJobRestoreIn2NodeMasterDown" + System.currentTimeMillis();
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineBatchJobRestoreIn2NodeMasterDown"
                        + System.currentTimeMillis();
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.BATCH,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });
            // In the restore case, ensure that JabStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown master node
            node1.shutdown();

            log.info(
                    "=============================shutdown node1===================================");

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                log.warn(
                                        "\n================================={}=================================\n",
                                        FileUtils.getFileLineNumberFromDir(
                                                testResources.getLeft()));
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism * 2,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    @Test
    public void testTwoPipelineStreamJobRestoreIn2NodeMasterDown() throws Exception {
        String testCaseName =
                "testTwoPipelineStreamJobRestoreIn2NodeMasterDown" + System.currentTimeMillis();
        String testClusterName =
                "ClusterFaultToleranceTwoPipelineIT_testTwoPipelineStreamJobRestoreIn2NodeMasterDown"
                        + System.currentTimeMillis();
        long testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            // waiting all node added to cluster
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.STREAMING,
                            testRowNumber,
                            testParallelism,
                            TEST_TEMPLATE_FILE_NAME);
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
                    .atMost(360000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });
            // In the restore case, ensure that JabStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown master node
            node1.shutdown();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism * 2,
                    testRowNumber,
                    300_000L);
            clientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(350000, TimeUnit.MILLISECONDS)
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
                    testRowNumber * testParallelism * 2,
                    testRowNumber,
                    60_000L);

        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    /**
     * Documents PhysicalPlan's current, hardcoded cascade-cancel behavior: {@code
     * PhysicalPlan#makeJobEndWhenPipelineEnded} is unconditionally {@code true} (no config or
     * setter exists for it), so the moment ANY pipeline in a multi-pipeline job exhausts its
     * restore budget ({@code SubPlan#canRestorePipeline}, gated by {@code job.retry.times}) and
     * reaches a terminal {@link PipelineStatus#FAILED}, {@code PhysicalPlan#addPipelineEndCallback}
     * unconditionally calls {@code updateJobState(JobStatus.FAILING)}. That job-level transition's
     * {@code stateProcess()} then calls {@code jobMaster.neverNeedRestore()} followed by {@code
     * SubPlan#cancelPipeline} on every pipeline of the job, including ones that never touched the
     * failure and are still healthily RUNNING.
     *
     * <p>This is a documentation-of-current-behavior test, not a regression test for a fix: nothing
     * in the engine today isolates one pipeline's terminal failure from its siblings, so this test
     * intentionally PASSES by observing the cascade happen exactly as coded. If a future change
     * makes pipeline failures isolated (for example by making {@code makeJobEndWhenPipelineEnded}
     * configurable or conditional), this test will start failing and must be revisited deliberately
     * instead of silently.
     *
     * <p>The job submitted here has two independent pipelines built from {@link
     * #ONE_PIPELINE_PERMANENTLY_FAILED_TEMPLATE_FILE_NAME}: table_healthy is an ordinary bounded
     * FakeSource -> LocalFile pipeline that is paced (via {@code split.read-interval}) to still be
     * RUNNING for tens of seconds, and table_doomed's Assert sink always throws on its first row,
     * so it permanently fails and exhausts its (deliberately small, explicit) {@code
     * job.retry.times} restore budget within a few seconds. A single embedded node is enough here,
     * unlike the sibling tests in this class: this test targets {@code PhysicalPlan}'s
     * pipeline-level cascade logic, not cross-node fault tolerance, and {@code
     * slot-service.dynamic-slot} (see seatunnel.yaml) lets one node run both pipelines concurrently
     * without resource contention.
     */
    @Test
    public void testOneUnrecoverablePipelineForceCancelsHealthySiblingPipeline() throws Exception {
        String testCaseName = "testOneUnrecoverablePipelineForceCancelsHealthySiblingPipeline";
        String testClusterName = "ClusterFaultToleranceTwoPipelineIT_" + testCaseName;
        long testRowNumber = 500;
        int testParallelism = 2;

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.BATCH,
                            testRowNumber,
                            testParallelism,
                            ONE_PIPELINE_PERMANENTLY_FAILED_TEMPLATE_FILE_NAME);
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

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            // Resolve the physical plan now, while the job is confirmedly RUNNING, and keep this
            // reference for the post-completion assertions below instead of re-resolving it via
            // CoordinatorService#getJobMaster(jobId) after the job ends. SubPlan#getPipelineState
            // reads a volatile field on the SubPlan instance itself, so holding this reference is
            // race-free; re-resolving after completion would not be. The client observing
            // completion (via the waitForJobComplete RPC round trip below) and the server
            // forgetting the job (CoordinatorService#runningJobMasterMap.remove, in JobMaster#run's
            // finally block, once JobMaster#jobMasterCompleteFuture completes) are both triggered
            // by the same completion event with no ordering guarantee between them, so
            // getJobMaster(jobId) can already return null by the time a caller reacts to job
            // completion.
            PhysicalPlan physicalPlan = getPhysicalPlan(node, jobId);
            Assertions.assertNotNull(
                    physicalPlan, "Physical plan should be reachable while RUNNING");
            List<SubPlan> pipelines = physicalPlan.getPipelineList();
            Assertions.assertEquals(2, pipelines.size(), "Job should have exactly two pipelines");

            CompletableFuture<JobStatus> jobCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // job.retry.times=2 and job.retry.interval.seconds=1 in the template bound table_
            // doomed to 3 attempts (1 original + 2 restores) and 2 one-second sleeps between
            // them; each attempt fails instantly on the Assert sink's first row. 120s is a
            // generous bound even on a heavily loaded machine.
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(jobCompleteFuture.isDone());
                                // Documents today's actual, hardcoded outcome: the job ends
                                // FAILED, not a partial success, even though one of its two
                                // pipelines was healthy and would otherwise have finished on its
                                // own.
                                Assertions.assertEquals(JobStatus.FAILED, jobCompleteFuture.get());
                            });

            SubPlan doomedPipeline =
                    pipelines.stream()
                            .filter(p -> p.getPipelineState() == PipelineStatus.FAILED)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "Expected exactly one pipeline (table_doomed) to end FAILED"));
            SubPlan healthyPipeline =
                    pipelines.stream()
                            .filter(p -> p != doomedPipeline)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "Expected a second pipeline (table_healthy)"));

            // This is the crux of the documented behavior: the healthy pipeline never reached its
            // own natural FINISHED state. PhysicalPlan#stateProcess (case FAILING/CANCELING)
            // force-cancelled it purely as a side effect of the sibling pipeline's failure.
            // SubPlan#cancelPipeline() is a no-op on an already-terminal pipeline, so seeing
            // CANCELED here (rather than FINISHED) also proves it had not already finished on its
            // own before the cascade reached it.
            Assertions.assertEquals(
                    PipelineStatus.CANCELED,
                    healthyPipeline.getPipelineState(),
                    "Healthy pipeline should have been force-cancelled by the doomed sibling's cascade, not left to finish");

            // Corroborate from the data plane: the healthy pipeline's transactional LocalFile
            // sink only commits when the pipeline reaches its own natural completion. No periodic
            // checkpoint fires within this test's runtime (the cluster default checkpoint.interval
            // is 300s, see seatunnel.yaml), so a force-cancel before that point commits nothing,
            // and the committed line count must stay below the full expected total.
            long healthyPipelineLineCount =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertTrue(
                    healthyPipelineLineCount < testRowNumber * testParallelism,
                    "Healthy pipeline output should be incomplete because it was cancelled before "
                            + "it could finish, but found "
                            + healthyPipelineLineCount
                            + " lines");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node != null) {
                node.shutdown();
            }
        }
    }

    /**
     * Contract: a pipeline whose task fails at runtime while its restore budget is not exhausted
     * must be restored in isolation.
     *
     * <p>{@code SubPlan#stateProcess} restores a FAILED pipeline in place when {@code
     * SubPlan#checkNeedRestore} accepts it, so the pipeline future is never completed and {@code
     * PhysicalPlan#addPipelineEndCallback} never observes the failure. Two things must therefore
     * hold while that restore happens:
     *
     * <ul>
     *   <li>The job must stay RUNNING and must never be reported as {@code FAILING}/{@code FAILED}.
     *       Reporting one would defeat {@code job.retry.times} for the pipeline that still has
     *       budget left and would make the engine cancel every healthy pipeline of the job.
     *   <li>An already FINISHED sibling pipeline must stay FINISHED, must not be redeployed and
     *       must have a restore count of zero. Redeploying a finished batch sibling replays its
     *       output and makes the job's committed data depend on an unrelated failure.
     * </ul>
     *
     * <p>The fixture makes the ordering deterministic instead of timing-based: table_healthy is an
     * ordinary bounded FakeSource -> LocalFile pipeline that finishes within a couple of seconds,
     * while table_flaky's test-only sink parks on its first row until this test has observed
     * table_healthy FINISHED and only then throws once. The restored attempt of table_flaky runs
     * like a normal sink, so the job must end FINISHED with exactly one restore attempt on that
     * pipeline and exactly the healthy pipeline's original row count on disk.
     *
     * <p>The restore-related tests of this class only restore pipelines after a worker or the
     * master is lost, and {@link #testOneUnrecoverablePipelineForceCancelsHealthySiblingPipeline()}
     * documents the opposite path where the budget is exhausted and every pipeline is cancelled. No
     * existing test injects a single recoverable task failure, so neither the job-level
     * stay-RUNNING contract nor the leave-the-finished-sibling-alone contract is checked anywhere.
     */
    @Test
    public void testRecoverablePipelineFailureRestoresOnlyThatPipeline() throws Exception {
        String testCaseName = "testRecoverablePipelineFailureRestoresOnlyThatPipeline";
        String testClusterName = "ClusterFaultToleranceTwoPipelineIT_" + testCaseName;
        long healthyRowNumber = 1000;
        int parallelism = 1;
        long expectedHealthyRows = healthyRowNumber * parallelism;

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ScheduledExecutorService statusSampler = null;
        RetryableFailureGate.reset();

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            testCaseName,
                            JobMode.BATCH,
                            healthyRowNumber,
                            parallelism,
                            ONE_PIPELINE_RETRYABLE_FAILED_TEMPLATE_FILE_NAME);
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

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            // Sample the job-level status for the whole test. A recoverable pipeline failure must
            // never surface as a job failure, and sampling catches a transient FAILING as well as a
            // terminal FAILED.
            Set<JobStatus> observedJobStatuses = ConcurrentHashMap.newKeySet();
            statusSampler =
                    Executors.newSingleThreadScheduledExecutor(
                            runnable -> {
                                Thread thread = new Thread(runnable, "job-status-sampler");
                                thread.setDaemon(true);
                                return thread;
                            });
            statusSampler.scheduleAtFixedRate(
                    () -> {
                        try {
                            observedJobStatuses.add(clientJobProxy.getJobStatus());
                        } catch (Throwable ignored) {
                            // The client may briefly fail to reach the master; the contract is
                            // about statuses that are actually reported, not about transport
                            // glitches.
                        }
                    },
                    0,
                    100,
                    TimeUnit.MILLISECONDS);

            PhysicalPlan physicalPlan = awaitPhysicalPlan(node, jobId);
            List<SubPlan> pipelines = physicalPlan.getPipelineList();
            Assertions.assertEquals(2, pipelines.size(), "Job should have exactly two pipelines");

            SubPlan healthyPipeline = awaitPipelineFinished(pipelines);
            SubPlan flakyPipeline =
                    pipelines.get(0) == healthyPipeline ? pipelines.get(1) : pipelines.get(0);
            Assertions.assertFalse(
                    flakyPipeline.getPipelineState().isEndState(),
                    "The flaky pipeline must still be running when the healthy one finishes, but was "
                            + flakyPipeline.getPipelineState());
            Assertions.assertEquals(
                    0,
                    healthyPipeline.getPipelineRestoreNum(),
                    "The healthy pipeline must not have been restored");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    clientJobProxy.getJobStatus(),
                    "One finished pipeline must not end the job while its sibling still runs");
            Assertions.assertEquals(
                    expectedHealthyRows,
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft()),
                    "The healthy pipeline must have committed its full output before the failure");

            CompletableFuture<JobStatus> jobCompleteFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // The sink's first row is parked on this permit; opening it is what injects the single
            // recoverable failure, after the sibling is provably finished.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            "table_flaky", RetryableFailureGate.initialOutput()));
            // Editing the client file must not affect an in-place pipeline retry.
            Path submittedFile = Paths.get(testResources.getRight());
            String original = new String(Files.readAllBytes(submittedFile), StandardCharsets.UTF_8);
            Assertions.assertTrue(original.contains("table_flaky"));
            Files.write(
                    submittedFile,
                    original.replace("table_flaky", "table_updated")
                            .getBytes(StandardCharsets.UTF_8));
            RetryableFailureGate.permitFailure();
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(100, TimeUnit.MILLISECONDS)
                    .until(RetryableFailureGate::isFailureThrown);

            // The engine must restore the failed pipeline in place: one restore attempt, the
            // sibling untouched, and the job still RUNNING (never FAILING/FAILED).
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        flakyPipeline.getPipelineRestoreNum() >= 1,
                                        "The failed pipeline was not restored: state="
                                                + flakyPipeline.getPipelineState()
                                                + ", restoreNum="
                                                + flakyPipeline.getPipelineRestoreNum());
                                Assertions.assertEquals(
                                        PipelineStatus.FINISHED,
                                        healthyPipeline.getPipelineState(),
                                        "The finished sibling must not be redeployed or cancelled");
                                Assertions.assertEquals(
                                        0,
                                        healthyPipeline.getPipelineRestoreNum(),
                                        "The finished sibling must not be restored");
                                JobStatus jobStatus = clientJobProxy.getJobStatus();
                                Assertions.assertTrue(
                                        jobStatus == JobStatus.RUNNING
                                                || jobStatus == JobStatus.FINISHED,
                                        "A recoverable pipeline failure must not fail the job, but "
                                                + "the job was reported as "
                                                + jobStatus);
                            });

            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    jobCompleteFuture.get(180, TimeUnit.SECONDS),
                    "The job must finish after the restored pipeline completes");
            Assertions.assertEquals(PipelineStatus.FINISHED, healthyPipeline.getPipelineState());
            Assertions.assertEquals(
                    0,
                    healthyPipeline.getPipelineRestoreNum(),
                    "The finished sibling must never be restored");
            Assertions.assertEquals(PipelineStatus.FINISHED, flakyPipeline.getPipelineState());
            Assertions.assertEquals("table_flaky", RetryableFailureGate.restoredOutput());
            Assertions.assertEquals(
                    1,
                    flakyPipeline.getPipelineRestoreNum(),
                    "The injected failure must consume exactly one restore attempt");
            Assertions.assertEquals(
                    expectedHealthyRows,
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft()),
                    "Replaying the finished sibling would change its committed row count");

            for (JobStatus status : observedJobStatuses) {
                Assertions.assertFalse(
                        status == JobStatus.FAILING
                                || status == JobStatus.FAILED
                                || status == JobStatus.CANCELED
                                || status == JobStatus.SAVEPOINT_DONE,
                        "The job-level status must never report a failure or a stop for a "
                                + "recoverable pipeline failure, but "
                                + status
                                + " was observed");
            }
            Assertions.assertTrue(
                    observedJobStatuses.contains(JobStatus.RUNNING),
                    "The sampler must have observed the job RUNNING; observed="
                            + observedJobStatuses);
        } finally {
            if (statusSampler != null) {
                statusSampler.shutdownNow();
            }
            if (engineClient != null) {
                engineClient.close();
            }

            if (node != null) {
                node.shutdown();
            }
        }
    }

    /** Waits for the first pipeline of the job to reach FINISHED and returns it. */
    private static SubPlan awaitPipelineFinished(List<SubPlan> pipelines)
            throws InterruptedException {
        for (int attempt = 0; attempt < 600; attempt++) {
            for (SubPlan pipeline : pipelines) {
                if (PipelineStatus.FINISHED == pipeline.getPipelineState()) {
                    return pipeline;
                }
            }
            Thread.sleep(200);
        }
        StringBuilder states = new StringBuilder();
        for (SubPlan pipeline : pipelines) {
            states.append(pipeline.getPipelineState()).append(' ');
        }
        throw new AssertionError(
                "No pipeline finished within 120s, current pipeline states: " + states);
    }

    /** Waits until the running job master exposes its physical plan. */
    private static PhysicalPlan awaitPhysicalPlan(HazelcastInstanceImpl node, long jobId)
            throws InterruptedException {
        for (int attempt = 0; attempt < 300; attempt++) {
            PhysicalPlan plan = getPhysicalPlan(node, jobId);
            if (plan != null) {
                return plan;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Physical plan was never reachable for job " + jobId);
    }

    /**
     * Reads the current job master's physical plan from the SeaTunnel server embedded in the given
     * Hazelcast instance, so a test can inspect per-pipeline state directly rather than only the
     * aggregate job-level status.
     */
    private static PhysicalPlan getPhysicalPlan(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        return jobMaster == null ? null : jobMaster.getPhysicalPlan();
    }
}
