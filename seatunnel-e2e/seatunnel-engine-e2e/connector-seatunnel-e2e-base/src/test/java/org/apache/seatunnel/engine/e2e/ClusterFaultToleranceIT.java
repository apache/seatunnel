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

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.e2e.sink.inmemory.InMemoryAggregatedCommitter;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobMetricsRunner;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.SlotServiceConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.dag.physical.SubPlan;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.org.apache.commons.lang3.tuple.ImmutablePair;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.core.EntryView;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkArgument;

/**
 * Cluster fault tolerance test. Test the job recovery capability and data consistency assurance
 * capability in case of cluster node failure
 */
@Slf4j
public class ClusterFaultToleranceIT {

    public static final String DYNAMIC_TEST_CASE_NAME = "dynamic_test_case_name";

    public static final String DYNAMIC_JOB_MODE = "dynamic_job_mode";

    public static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";

    public static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    @Test
    public void testBatchJobRunOkIn2Node() throws Exception {
        String testCaseName = "testBatchJobRunOkIn2Node";
        String testClusterName = "ClusterFaultToleranceIT_testBatchJobRunOkIn2Node";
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
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            clientJobProxy.getJobStatus().ordinal()
                                                    >= JobStatus.RUNNING.ordinal()));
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
            Assertions.assertEquals(testRowNumber * testParallelism, fileLineNumberFromDir);
            log.info(engineClient.getJobMetrics(clientJobProxy.getJobId()));
            log.warn("========================clean test resource====================");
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
            @NonNull String testCaseName, @NonNull JobMode jobMode, long rowNumber, int parallelism)
            throws IOException {
        return createTestResources(
                "cluster_batch_fake_to_localfile_template.conf",
                testCaseName,
                jobMode,
                rowNumber,
                parallelism);
    }

    /**
     * Same as {@link #createTestResources(String, JobMode, long, int)}, but builds the job config
     * from the given template, which must use the same placeholders.
     */
    private ImmutablePair<String, String> createTestResources(
            @NonNull String templateName,
            @NonNull String testCaseName,
            @NonNull JobMode jobMode,
            long rowNumber,
            int parallelism)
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
        TestUtils.createTestConfigFileFromTemplate(templateName, valueMap, targetConfigFilePath);

        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    @Test
    public void testStreamJobRunOkIn2Node() throws Exception {
        String testCaseName = "testStreamJobRunOkIn2Node";
        String testClusterName = "ClusterFaultToleranceIT_testStreamJobRunOkIn2Node";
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
                    .pollInterval(2, TimeUnit.SECONDS)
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
                                        testRowNumber * testParallelism, lineNumberFromDir);
                            });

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

            Long fileLineNumberFromDir =
                    FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(testRowNumber * testParallelism, fileLineNumberFromDir);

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
    public void testBatchJobRestoreIn2NodeWorkerDown() throws Exception {
        String testCaseName = "testBatchJobRestoreIn2NodeWorkerDown";
        String testClusterName = "ClusterFaultToleranceIT_testBatchJobRestoreIn2NodeWorkerDown";
        long testRowNumber = 1000;
        int testParallelism = 2;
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

            log.info(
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
            log.info(
                    "=====================================shutdown node2=================================");
            node2.shutdown();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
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

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    /**
     * Regression guard for #11472, fixed by #11495: after a worker failure restores a batch
     * pipeline, the finished job must report the metrics of the restored attempt only.
     *
     * <p>Task locations are stable across pipeline restores and a new task seeds its metrics
     * context from the master's metrics store, so before #11495 the restored attempt continued
     * counting from the failed attempt's last reported snapshot: a FINISHED job reported {@code
     * SourceReceivedCount} and {@code SinkWriteCount} above the real row count and a non-zero
     * {@code IntermediateQueueSize}. #11495 clears the pipeline's snapshots in {@code
     * SubPlan#prepareRestorePipeline} through {@code JobMaster#clearPipelineMetricsForRestore}.
     *
     * <p>The existing worker-down tests only check the sink output and log the metrics, and the
     * unit coverage in {@code StateTransitionCleanupTest} mocks the restore, so nothing asserts the
     * metrics a real restored job reports.
     *
     * <p>The scenario is made deterministic as follows. Static slots with the {@code SLOT_RATIO}
     * strategy spread the task groups evenly over both nodes, so the surviving master node hosts at
     * least one reader and the shut down worker hosts at least one task group, which forces a
     * pipeline restore (asserted below). The worker is only shut down once every reader has emitted
     * rows, and the surviving node reports the final counters of its canceled readers to the store
     * when they finish, so the failed attempt's non-zero counts are in the store before the
     * restore. The job's checkpoint interval exceeds its runtime, so the restored attempt re-reads
     * every row from the start and its own counters equal the configured row count.
     */
    @Test
    public void testBatchJobMetricsResetAfterWorkerDownRestore() throws Exception {
        String testCaseName = "testBatchJobMetricsResetAfterWorkerDownRestore";
        String testClusterName =
                "ClusterFaultToleranceIT_testBatchJobMetricsResetAfterWorkerDownRestore";
        long testRowNumber = 1000;
        int testParallelism = 4;
        long expectedRows = testRowNumber * testParallelism;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setSlotNum(10);
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setAllocateStrategy(AllocateStrategy.SLOT_RATIO);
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

            // SLOT_RATIO can only spread the task groups over workers the resource manager
            // already knows, so wait until both workers are registered before submitting.
            SeaTunnelServer server =
                    node1.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
            Address node1Address = node1.node.address;
            Address node2Address = node2.node.address;
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        resourceManager
                                                .getRegisterWorker()
                                                .containsKey(node1Address));
                                Assertions.assertTrue(
                                        resourceManager
                                                .getRegisterWorker()
                                                .containsKey(node2Address));
                            });

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(
                            "cluster_batch_fake_to_localfile_no_periodic_checkpoint_template.conf",
                            testCaseName,
                            JobMode.BATCH,
                            testRowNumber,
                            testParallelism);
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

            // Every reader must have emitted rows in the first attempt, so the reader on the
            // surviving node leaves a non-zero snapshot behind when it is canceled.
            SeaTunnelClient finalEngineClient = engineClient;
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertEquals(
                                        testParallelism,
                                        countPositiveMeasurements(
                                                finalEngineClient, jobId, "SourceReceivedCount"));
                            });
            JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
            Assertions.assertNotNull(jobMaster);
            // In the restore case, ensure that JobStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> objectCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            log.info(
                    "Failed attempt metrics before shutting down node2: {}",
                    engineClient.getJobMetrics(jobId));
            node2.shutdown();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(objectCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, objectCompletableFuture.get());
                            });

            // Precondition: the worker shutdown really restored the pipeline. Without a restore
            // the counters below would be exact even with the #11472 bug.
            Assertions.assertFalse(jobMaster.getPhysicalPlan().getPipelineList().isEmpty());
            for (SubPlan subPlan : jobMaster.getPhysicalPlan().getPipelineList()) {
                Assertions.assertTrue(
                        subPlan.getPipelineRestoreNum() >= 1,
                        "Pipeline " + subPlan.getPipelineLocation() + " was never restored");
            }

            // Read the metrics from the finished-job history only: while the coordinator still
            // holds the job master the live metrics are merged into the history ones.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            server.getCoordinatorService().getJobMaster(jobId)));
            String jobMetrics = engineClient.getJobMetrics(jobId);
            log.info("Finished job metrics after the restore: {}", jobMetrics);
            JobMetricsRunner.JobMetricsSummary summary = engineClient.getJobMetricsSummary(jobId);
            Assertions.assertEquals(
                    expectedRows,
                    summary.getSourceReadCount(),
                    "SourceReceivedCount must not include rows read by the failed attempt");
            Assertions.assertEquals(
                    expectedRows,
                    summary.getSinkWriteCount(),
                    "SinkWriteCount must not include rows written by the failed attempt");
            JsonNode queueSizes =
                    JsonUtils.stringToJsonNode(jobMetrics).get("IntermediateQueueSize");
            if (queueSizes != null) {
                for (JsonNode queueSize : queueSizes) {
                    Assertions.assertEquals(
                            0L,
                            queueSize.get("value").asLong(),
                            "A finished job must not report queued rows: " + queueSize);
                }
            }

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(), expectedRows, testRowNumber, 60_000L);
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
     * Counts the measurements of {@code metricName} with a positive value, that is the number of
     * tasks that already reported progress for that metric. The metrics RPC can fail transiently
     * while task groups are being deployed; such a failure counts as no progress so the surrounding
     * poll retries instead of aborting.
     */
    private static long countPositiveMeasurements(
            SeaTunnelClient engineClient, long jobId, String metricName)
            throws JsonProcessingException {
        String jobMetrics;
        try {
            jobMetrics = engineClient.getJobMetrics(jobId);
        } catch (RuntimeException e) {
            log.warn(
                    "Transient failure reading metrics of job {}: {}",
                    jobId,
                    ExceptionUtils.getMessage(e));
            return 0;
        }
        JsonNode measurements = JsonUtils.stringToJsonNode(jobMetrics).get(metricName);
        long positive = 0;
        if (measurements != null) {
            for (JsonNode measurement : measurements) {
                if (measurement.get("value").asLong() > 0) {
                    positive++;
                }
            }
        }
        return positive;
    }

    @Test
    public void testStreamJobRestoreIn2NodeWorkerDown() throws Exception {
        String testCaseName = "testStreamJobRestoreIn2NodeWorkerDown";
        String testClusterName = "ClusterFaultToleranceIT_testStreamJobRestoreIn2NodeWorkerDown";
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
                    // Wait some tasks commit finished, and we can get rows from the sink target dir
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
            CompletableFuture<JobStatus> waitForCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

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
                                Assertions.assertTrue(waitForCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, waitForCompletableFuture.get());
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

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    /**
     * Regression guard for apache/seatunnel#12805, fixed by #12807: after a failover, the restored
     * aggregated commit infos must reach each table's {@code restoreCommit}, not its {@code
     * commit}.
     *
     * <p>Zeta's {@code SinkAggregatedCommitterTask#restoreState} calls {@code restoreCommit} on the
     * job's aggregated committer. {@code InMemorySink} implements {@code SupportMultiTableSink}, so
     * {@code MultiTableJobConfigParser#tryGenerateMultiTableSink} wraps even this single-table sink
     * in {@code MultiTableSink}, making that committer a {@code MultiTableSinkAggregatedCommitter}.
     * Before #12807 the wrapper did not override {@code restoreCommit} and fell through to its own
     * {@code commit}, which committed restored transactions as new ones (JDBC XA then failed with
     * XAER_NOTA). Existing fault-tolerance tests miss this because their sinks keep the default
     * {@code restoreCommit -> commit}, so both routes produce the same output; this test uses the
     * InMemory committer's recording {@code restoreCommit} override to tell them apart.
     *
     * <p>The fresh-start {@code restoreState} also calls {@code restoreCommit}, but with no state,
     * so only a non-empty {@code restoreCommit:<n>} event proves the restored checkpoint reached
     * it.
     */
    @Test
    public void testStreamJobRestoreCommitIn2NodeWorkerDown() throws Exception {
        String testCaseName = "testStreamJobRestoreCommitIn2NodeWorkerDown";
        String testClusterName =
                "ClusterFaultToleranceIT_testStreamJobRestoreCommitIn2NodeWorkerDown";
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy clientJobProxy = null;
        // The event store is a static list shared by every job in this JVM; reset it so events
        // left behind by earlier tests cannot satisfy or confuse the assertions below.
        List<String> commitEvents = InMemoryAggregatedCommitter.getCommitEvents();
        commitEvents.clear();

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Static slots with SLOT_RATIO spread the job's slots over both nodes, so shutting down
        // node2 deterministically kills running tasks and forces a pipeline restore.
        SlotServiceConfig slotServiceConfig =
                seaTunnelConfig.getEngineConfig().getSlotServiceConfig();
        slotServiceConfig.setSlotNum(10);
        slotServiceConfig.setDynamicSlot(false);
        slotServiceConfig.setAllocateStrategy(AllocateStrategy.SLOT_RATIO);
        try {
            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Address node1Address = node1.node.address;
            Address node2Address = node2.node.address;
            SeaTunnelServer server = node1.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            ResourceManager resourceManager = server.getCoordinatorService().getResourceManager();
            // Slot allocation only sees a worker after its first heartbeat.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        resourceManager
                                                .getRegisterWorker()
                                                .containsKey(node1Address));
                                Assertions.assertTrue(
                                        resourceManager
                                                .getRegisterWorker()
                                                .containsKey(node2Address));
                            });

            Common.setDeployMode(DeployMode.CLIENT);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            TestUtils.getResource("stream_fake_to_inmemory_restore_commit.conf"),
                            jobConfig,
                            seaTunnelConfig);
            ClientJobProxy finalJobProxy = jobExecutionEnv.execute();
            clientJobProxy = finalJobProxy;

            // Each completed checkpoint commits the writers' commit info, so two non-empty
            // commits mean the coordinator holds a completed checkpoint with committer state.
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, finalJobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        countNonEmpty(commitEvents, "commit:") >= 2,
                                        "expected >= 2 non-empty commits, got " + commitEvents);
                            });
            Assertions.assertEquals(
                    0L,
                    countNonEmpty(commitEvents, "restoreCommit:"),
                    "no checkpoint may be restored before a node goes down: " + commitEvents);
            // Precondition: node2 must host part of the job, otherwise its shutdown restores
            // nothing and the assertion below could not fail for the right reason.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                WorkerProfile node2Profile =
                                        resourceManager.getRegisterWorker().get(node2Address);
                                Assertions.assertNotNull(node2Profile);
                                Assertions.assertTrue(node2Profile.getAssignedSlots().length > 0);
                            });

            node2.shutdown();

            // The failover restores the pipeline from the latest completed checkpoint; that
            // checkpoint's aggregated commit info must reach the per-table restoreCommit.
            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            countNonEmpty(commitEvents, "restoreCommit:") >= 1,
                                            "restored commit info must be routed to "
                                                    + "restoreCommit, not commit: "
                                                    + commitEvents));
            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, finalJobProxy.getJobStatus()));
            clientJobProxy.cancelJob();
            Awaitility.await()
                    .atMost(180, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, finalJobProxy.getJobStatus()));
        } finally {
            if (clientJobProxy != null) {
                try {
                    if (!clientJobProxy.getJobStatus().isEndState()) {
                        clientJobProxy.cancelJob();
                    }
                } catch (Exception e) {
                    log.warn("Failed to cancel job of {} during cleanup", testCaseName, e);
                }
            }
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
     * Counts recorded {@code "<prefix><size>"} commit events whose size is greater than zero.
     *
     * <p>Empty calls are ignored: every fresh task start and every checkpoint without commit info
     * produce them, and they say nothing about restored state.
     */
    private static long countNonEmpty(List<String> commitEvents, String prefix) {
        return commitEvents.stream()
                .filter(event -> event.startsWith(prefix))
                .filter(event -> Integer.parseInt(event.substring(prefix.length())) > 0)
                .count();
    }

    @Test
    public void testBatchJobRestoreIn2NodeMasterDown() throws Exception {
        String testCaseName = "testBatchJobRestoreIn2NodeMasterDown";
        String testClusterName = "ClusterFaultToleranceIT_testBatchJobRestoreIn2NodeMasterDown";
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
                    testRowNumber * testParallelism,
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
    public void testStreamJobRestoreIn2NodeMasterDown() throws Exception {
        String testCaseName = "testStreamJobRestoreIn2NodeMasterDown";
        String testClusterName = "ClusterFaultToleranceIT_testStreamJobRestoreIn2NodeMasterDown";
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
                    testRowNumber * testParallelism,
                    testRowNumber,
                    300_000L);
            clientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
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

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    /**
     * Regression test for <a href="https://github.com/apache/seatunnel/issues/12385">#12385</a>,
     * fixed by <a href="https://github.com/apache/seatunnel/pull/12387">#12387</a>: after a master
     * switch, a normally submitted streaming job must restore its pipeline from its own latest
     * completed checkpoint. Before the fix {@code CheckpointManager} loaded a checkpoint only when
     * {@code restoreSourceJobId != null}, so the new master's {@code CheckpointCoordinator} started
     * without state and the restored pipeline re-read every source split from the beginning.
     *
     * <p>{@link #testStreamJobRestoreIn2NodeMasterDown()} cannot catch this because it only asserts
     * a lower bound on the output, which a full replay also satisfies, and the checkpoint id checks
     * in {@code CheckpointCoordinatorFailoverIT} still pass because the id counter lives in an
     * IMap.
     *
     * <p>The job is submitted while the master is the only member, so every task runs on it and the
     * whole pipeline must be redeployed and restored on the second node. The master is shut down
     * after at least half of the rows have been committed, which also proves that a checkpoint has
     * completed. Restoring from that checkpoint keeps the output within one FakeSource split per
     * reader of the total, while a replay from zero adds all rows again and exceeds that bound.
     */
    @Test
    public void testStreamJobRestoreFromOwnCheckpointAfterMasterDown() throws Exception {
        String testCaseName = "testStreamJobRestoreFromOwnCheckpointAfterMasterDown";
        String testClusterName =
                "ClusterFaultToleranceIT_testStreamJobRestoreFromOwnCheckpointAfterMasterDown";
        long testRowNumber = 1000;
        int testParallelism = 6;
        long totalRows = testRowNumber * testParallelism;
        // cluster_batch_fake_to_localfile_template.conf uses split.num = 5, so a split holds
        // row.num / 5 rows. Allow at most one replayed split per reader after the restore.
        long maxRowsAfterCheckpointRestore = totalRows + (testRowNumber / 5) * testParallelism;
        // Each reader reads its 5 splits with split.read-interval = 3000 ms and the job
        // checkpoints every 5000 ms, so a full replay is committed well within this window.
        long replayWindowMillis = 40_000L;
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

            // Deploy every task on the master before the second node joins.
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            HazelcastInstanceImpl finalNode = node1;
            Awaitility.await()
                    .atMost(10000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalNode.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(120000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft())
                                                >= totalRows / 2);
                                Assertions.assertNotNull(
                                        latestCompletedCheckpoint(finalNode, jobId),
                                        "A checkpoint must complete before the master is shut"
                                                + " down");
                            });
            CompletableFuture<JobStatus> waitForCompletableFuture =
                    CompletableFuture.supplyAsync(clientJobProxy::waitForJobComplete);

            // shutdown master node, which runs all tasks of the job
            node1.shutdown();
            node1 = null;
            long masterDownMillis = System.currentTimeMillis();

            // A checkpoint completed after the master is gone can only come from the pipeline
            // restored on node2, because a checkpoint needs the acknowledgement of every task.
            HazelcastInstanceImpl newMaster = node2;
            AtomicLong firstRestoredCheckpointMillis = new AtomicLong();
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointInfo checkpoint =
                                        latestCompletedCheckpoint(newMaster, jobId);
                                Assertions.assertNotNull(checkpoint);
                                Assertions.assertNotNull(checkpoint.getCompletedTimestamp());
                                Assertions.assertTrue(
                                        checkpoint.getCompletedTimestamp() >= masterDownMillis);
                                firstRestoredCheckpointMillis.set(
                                        checkpoint.getCompletedTimestamp());
                            });
            // Keep the restored job running long enough for a replay from zero to be committed.
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(1000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                CheckpointInfo checkpoint =
                                        latestCompletedCheckpoint(newMaster, jobId);
                                Assertions.assertNotNull(checkpoint);
                                Assertions.assertNotNull(checkpoint.getCompletedTimestamp());
                                Assertions.assertTrue(
                                        checkpoint.getCompletedTimestamp()
                                                >= firstRestoredCheckpointMillis.get()
                                                        + replayWindowMillis);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(), totalRows, testRowNumber, 300_000L);
            long lineNumberFromDir = FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertTrue(
                    lineNumberFromDir <= maxRowsAfterCheckpointRestore,
                    String.format(
                            "Expected the job to resume from its latest checkpoint after the"
                                    + " master switch with at most %d rows, but found %d rows,"
                                    + " which means the sources were replayed from the beginning",
                            maxRowsAfterCheckpointRestore, lineNumberFromDir));

            clientJobProxy.cancelJob();
            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(waitForCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, waitForCompletableFuture.get());
                            });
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
            testStreamJobRestoreInAllNodeDown();
        }
    }

    @Test
    public void testStreamJobRestoreInAllNodeDown() throws Exception {
        String testCaseName = "testStreamJobRestoreInAllNodeDown";
        String testClusterName =
                "ClusterFaultToleranceIT_testStreamJobRestoreInAllNodeDown_"
                        + System.currentTimeMillis();
        int testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        try {
            String yaml =
                    "hazelcast:\n"
                            + "  cluster-name: seatunnel\n"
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
                            + TestUtils.getClusterName(testClusterName)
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
            Config hazelcastConfig = Config.loadFromString(yaml);
            hazelcastConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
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
            Long jobId = clientJobProxy.getJobId();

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

            // engine_checkpoint_monitor matches the engine* map-store config, but it only holds
            // observability state: it keeps the job's checkpoint overview in memory and writes
            // nothing to the IMap storage, next to the engine maps that are persisted.
            IMap<Long, Object> checkpointMonitor =
                    finalNode.getMap(EngineStateStoreNames.CHECKPOINT_MONITOR);
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(checkpointMonitor.containsKey(jobId)));
            File imapStorageRoot =
                    new File("/tmp/seatunnel/imap", TestUtils.getClusterName(testClusterName));
            Assertions.assertTrue(
                    new File(imapStorageRoot, Constant.IMAP_RUNNING_JOB_STATE).isDirectory());
            Assertions.assertFalse(
                    new File(imapStorageRoot, EngineStateStoreNames.CHECKPOINT_MONITOR).exists());

            Thread.sleep(5000);
            // shutdown all node
            node1.shutdown();
            node2.shutdown();
            engineClient.close();

            log.warn(
                    "==========================================All node is done========================================");
            Thread.sleep(10000);

            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            log.warn(
                    "==========================================All node is start, begin check node size ========================================");
            // waiting all node added to cluster
            HazelcastInstanceImpl restoreFinalNode = node1;
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, restoreFinalNode.getCluster().getMembers().size()));

            log.warn(
                    "==========================================All node is running========================================");
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy newClientJobProxy = engineClient.createJobClient().getJobProxy(jobId);
            Awaitility.await()
                    .atMost(90000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus jobStatus = null;
                                try {
                                    jobStatus = newClientJobProxy.getJobStatus();
                                } catch (Exception e) {
                                    log.error(ExceptionUtils.getMessage(e));
                                }
                                Assertions.assertEquals(JobStatus.RUNNING, jobStatus);
                            });
            // In the restore case, ensure that JabStatus is in the RUNNING state before calling
            // waitForJobComplete.
            CompletableFuture<JobStatus> waitForCompletableFuture =
                    CompletableFuture.supplyAsync(newClientJobProxy::waitForJobComplete);

            Awaitility.await()
                    .atMost(100000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                Assertions.assertTrue(lineNumberFromDir > 1);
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
                    .pollDelay(2000, TimeUnit.MILLISECONDS)
                    .atMost(300000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, newClientJobProxy.getJobStatus());
                                Assertions.assertTrue(waitForCompletableFuture.isDone());
                                Assertions.assertEquals(
                                        JobStatus.CANCELED, waitForCompletableFuture.get());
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

            if (node1 != null) {
                node1.shutdown();
            }

            if (node2 != null) {
                node2.shutdown();
            }
        }
    }

    /**
     * A finished job is kept in the history maps with a TTL of {@code history-job-expire-minutes}.
     * Hazelcast does not delete expired entries from the map store, so the job must keep its
     * expiration time after the cluster restarts from the IMap file storage instead of being loaded
     * back without one and never expiring.
     */
    @Test
    public void testFinishedJobKeepsExpirationTimeAfterAllNodeDown() throws Exception {
        String testCaseName = "testFinishedJobKeepsExpirationTimeAfterAllNodeDown";
        String testClusterName =
                "ClusterFaultToleranceIT_testFinishedJobKeepsExpirationTimeAfterAllNodeDown_"
                        + System.currentTimeMillis();
        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        try {
            String yaml =
                    "hazelcast:\n"
                            + "  network:\n"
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
                            + TestUtils.getClusterName(testClusterName)
                            + "\n"
                            + "          fs.defaultFS: file:///\n";
            Config hazelcastConfig = Config.loadFromString(yaml);
            hazelcastConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, JobMode.BATCH, 100, 1);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy clientJobProxy =
                    engineClient
                            .createExecutionContext(
                                    testResources.getRight(), jobConfig, seaTunnelConfig)
                            .execute();
            Assertions.assertEquals(JobStatus.FINISHED, clientJobProxy.waitForJobComplete());
            Long jobId = clientJobProxy.getJobId();

            HazelcastInstanceImpl finalNode = node;
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotNull(
                                            finalNode
                                                    .getMap(Constant.IMAP_FINISHED_JOB_STATE)
                                                    .getEntryView(jobId)));
            long expirationTime =
                    node.getMap(Constant.IMAP_FINISHED_JOB_STATE)
                            .getEntryView(jobId)
                            .getExpirationTime();
            Assertions.assertNotEquals(Long.MAX_VALUE, expirationTime);

            engineClient.close();
            engineClient = null;
            node.shutdown();
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            EntryView<Object, Object> restored =
                    node.getMap(Constant.IMAP_FINISHED_JOB_STATE).getEntryView(jobId);
            Assertions.assertNotNull(restored);
            // Hazelcast keeps record times at second granularity.
            long drift = Math.abs(restored.getExpirationTime() - expirationTime);
            Assertions.assertTrue(
                    drift <= TimeUnit.SECONDS.toMillis(2),
                    "expiration time moved by " + drift + " ms across the restart");
        } finally {
            if (engineClient != null) {
                engineClient.close();
            }

            if (node != null) {
                node.shutdown();
            }
        }
    }

    @Test
    @Disabled
    public void testStreamJobRestoreFromOssInAllNodeDown() throws Exception {
        String OSS_BUCKET_NAME = "oss://your bucket name/";
        String OSS_ENDPOINT = "your oss endpoint";
        String OSS_ACCESS_KEY_ID = "oss accessKey id";
        String OSS_ACCESS_KEY_SECRET = "oss accessKey secret";

        String testCaseName = "testStreamJobRestoreFromOssInAllNodeDown";
        String testClusterName =
                "ClusterFaultToleranceIT_testStreamJobRestoreFromOssInAllNodeDown_"
                        + System.currentTimeMillis();
        int testRowNumber = 1000;
        int testParallelism = 6;
        HazelcastInstanceImpl node1 = null;
        HazelcastInstanceImpl node2 = null;
        SeaTunnelClient engineClient = null;

        try {
            String yaml =
                    "hazelcast:\n"
                            + "  cluster-name: seatunnel\n"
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
                            + "          namespace: /seatunnel-test/imap\n"
                            + "          storage.type: oss\n"
                            + "          clusterName: "
                            + TestUtils.getClusterName(testClusterName)
                            + "\n"
                            + "          oss.bucket: "
                            + OSS_BUCKET_NAME
                            + "\n"
                            + "          fs.oss.accessKeyId: "
                            + OSS_ACCESS_KEY_ID
                            + "\n"
                            + "          fs.oss.accessKeySecret: "
                            + OSS_ACCESS_KEY_SECRET
                            + "\n"
                            + "          fs.oss.endpoint: "
                            + OSS_ENDPOINT
                            + "\n"
                            + "  properties:\n"
                            + "    hazelcast.invocation.max.retry.count: 200\n"
                            + "    hazelcast.tcp.join.port.try.count: 30\n"
                            + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                            + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                            + "    hazelcast.logging.type: log4j2\n"
                            + "    hazelcast.operation.generic.thread.count: 200\n";

            Config hazelcastConfig = Config.loadFromString(yaml);
            hazelcastConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
            seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
            seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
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
            Long jobId = clientJobProxy.getJobId();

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

            Thread.sleep(5000);
            // shutdown all node
            node1.shutdown();
            node2.shutdown();

            log.info(
                    "==========================================All node is done========================================");
            Thread.sleep(10000);

            node1 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            node2 = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            log.info(
                    "==========================================All node is start, begin check node size ========================================");
            // waiting all node added to cluster
            HazelcastInstanceImpl restoreFinalNode = node1;
            Awaitility.await()
                    .atMost(60000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, restoreFinalNode.getCluster().getMembers().size()));

            log.info(
                    "==========================================All node is running========================================");
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobProxy newClientJobProxy = engineClient.createJobClient().getJobProxy(jobId);
            CompletableFuture<JobStatus> waitForJobCompleteFuture =
                    CompletableFuture.supplyAsync(newClientJobProxy::waitForJobComplete);

            Awaitility.await()
                    .atMost(100000, TimeUnit.MILLISECONDS)
                    .pollInterval(2000, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Long lineNumberFromDir =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                log.warn(
                                        "\n================================={}=================================\n",
                                        lineNumberFromDir);
                                JobStatus jobStatus = null;
                                try {
                                    jobStatus = newClientJobProxy.getJobStatus();
                                } catch (Exception e) {
                                    log.error(ExceptionUtils.getMessage(e));
                                }
                                Assertions.assertEquals(JobStatus.RUNNING, jobStatus);
                                Assertions.assertTrue(lineNumberFromDir > 1);
                            });

            FaultToleranceFakeSourceAssertions.assertOutputRecoveredAndStable(
                    testResources.getLeft(),
                    testRowNumber * testParallelism,
                    testRowNumber,
                    100_000L);
            log.info(
                    "==========================================Cancel Job========================================");
            newClientJobProxy.cancelJob();

            Awaitility.await()
                    .atMost(300000, TimeUnit.MILLISECONDS)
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
            log.info(
                    "==========================================Clean test resource ========================================");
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
     * Reads the latest completed checkpoint of pipeline 1 from the checkpoint overview, which the
     * active master publishes only after the checkpoint has been written to checkpoint storage.
     */
    private static CheckpointInfo latestCompletedCheckpoint(
            HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointOverview overview =
                server.getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(jobId);
        PipelineCheckpointOverview pipeline =
                overview == null ? null : overview.getPipelines().get(1);
        return pipeline == null ? null : pipeline.getLatestCompleted();
    }
}
