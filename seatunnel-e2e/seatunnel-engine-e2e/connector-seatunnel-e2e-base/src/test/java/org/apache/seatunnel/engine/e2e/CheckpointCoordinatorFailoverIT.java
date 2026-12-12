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

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCloseReason;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.PendingCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalVertex;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.SourceSeaTunnelTask;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
public class CheckpointCoordinatorFailoverIT {

    private static final String BATCH_TEMPLATE_CONF =
            "batch_fake_to_localfile_master_failover_template.conf";

    private static final String STREAM_TEMPLATE_CONF =
            "stream_fake_to_localfile_master_failover_template.conf";

    private static final String CLOSE_HANDSHAKE_TEMPLATE_CONF =
            "batch_fake_to_localfile_close_handshake_failover_template.conf";

    private static final String TRIGGER_DISPATCH_FAILURE_TEMPLATE_CONF =
            "stream_fake_to_localfile_checkpoint_trigger_dispatch_failure_template.conf";

    private static final String DYNAMIC_TEST_CASE_NAME = "dynamic_test_case_name";

    /** Must match the parallelism value set in the conf templates (env.parallelism). */
    private static final int SOURCE_PARALLELISM = 5;

    /**
     * Total starting (source) subtasks compiled from {@link #CLOSE_HANDSHAKE_TEMPLATE_CONF}: two
     * independent FakeSource operators (table_fast, table_slow), split by the pipeline generator
     * into two pipeline-local coordinators. {@code env.parallelism = 2} in that template controls
     * only the parallelism of each source's *reader* tasks; {@code
     * PhysicalPlanGenerator#getEnumeratorTask} allocates exactly one starting (split-enumerator
     * coordinator) subtask per source action regardless of reader parallelism, so the true total
     * here is one per pipeline, i.e. one for table_fast and one for table_slow. Used to detect a
     * partial close handshake: some, but not all, of these subtasks have reported ready to close.
     */
    private static final int CLOSE_HANDSHAKE_STARTING_SUBTASKS = 2;

    private static final String SAVEPOINT_TEMPLATE_CONF =
            "stream_fake_to_localfile_savepoint_failover_template.conf";

    /**
     * {@link #SAVEPOINT_TEMPLATE_CONF} defines exactly one pipeline; SeaTunnel numbers pipelines
     * starting from 1.
     */
    private static final int SAVEPOINT_TEST_PIPELINE_ID = 1;

    @Test
    public void testBatchJobCompletesAfterMasterFailover() throws Exception {
        String testCaseName = "testBatchJobCompletesAfterMasterFailover";
        String testClusterName =
                "CheckpointCoordinatorFailoverIT_testBatchJobCompletesAfterMasterFailover";
        // Per-source row.num must match batch_fake_to_localfile_master_failover_template.conf.
        // All sources use the same configuration (row.num=500) for stable failover timing.
        long rowNumPerSource = 500;
        int sourceCount = 5;
        final long expectedTotalRows = rowNumPerSource * sourceCount * SOURCE_PARALLELISM;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig config1 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config1.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config1.getEngineConfig().getHttpConfig().setEnabled(false);

        SeaTunnelConfig config2 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config2.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config2.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            masterNode1 = SeaTunnelServerStarter.createHazelcastInstance(config1);
            masterNode2 = SeaTunnelServerStarter.createHazelcastInstance(config2);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster1.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, BATCH_TEMPLATE_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, config1);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            long jobId = clientJobProxy.getJobId();
            long triggerThreshold = expectedTotalRows / 4;
            Awaitility.await()
                    .atMost(3, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                long observedRows =
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft());
                                Assertions.assertTrue(
                                        observedRows > triggerThreshold,
                                        String.format(
                                                "Waiting for sufficient output before failover "
                                                        + "(rows=%d, threshold=%d)",
                                                observedRows, triggerThreshold));
                            });

            log.info(
                    "Job {} is RUNNING with over {} rows written. "
                            + "Triggering master failover by shutting down masterNode1.",
                    jobId,
                    triggerThreshold);

            masterNode1.shutdown();
            masterNode1 = null;

            HazelcastInstanceImpl finalMaster2 = masterNode2;
            Awaitility.await()
                    .atMost(1, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1, finalMaster2.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(5, TimeUnit.MINUTES)
                    .pollInterval(3, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = clientJobProxy.getJobStatus();
                                Assertions.assertTrue(
                                        status == JobStatus.RUNNING || status == JobStatus.FINISHED,
                                        "Waiting for job status to recover after master failover, "
                                                + "current status: "
                                                + status);
                            });
            Assertions.assertEquals(JobStatus.FINISHED, clientJobProxy.waitForJobComplete());

            long actualRows = FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertTrue(
                    actualRows >= expectedTotalRows,
                    String.format(
                            "Expected at least %d rows after failover, but got %d",
                            expectedTotalRows, actualRows));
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
        }
    }

    @Test
    public void testStreamJobContinuesAfterMasterFailover() throws Exception {
        String testCaseName = "testStreamJobContinuesAfterMasterFailover";
        String testClusterName =
                "CheckpointCoordinatorFailoverIT_testStreamJobContinuesAfterMasterFailover";
        // Per-source row.num must match stream_fake_to_localfile_master_failover_template.conf.
        long[] rowNumPerSource = {100, 150, 200, 250, 300};
        long maxBoundedRows = 0;
        for (long rows : rowNumPerSource) {
            maxBoundedRows += rows * SOURCE_PARALLELISM;
        }

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig config1 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config1.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config1.getEngineConfig().getHttpConfig().setEnabled(false);

        SeaTunnelConfig config2 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config2.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config2.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            masterNode1 = SeaTunnelServerStarter.createHazelcastInstance(config1);
            masterNode2 = SeaTunnelServerStarter.createHazelcastInstance(config2);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster1.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, STREAM_TEMPLATE_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, config1);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            long jobId = clientJobProxy.getJobId();

            // Trigger failover after ~1/4 of the bounded data has been written; FakeSource
            // in STREAMING mode is UNBOUNDED, so total rows are still bounded by row.num
            // per split but the source itself never finishes.
            long triggerThreshold = maxBoundedRows / 4;
            Awaitility.await()
                    .atMost(3, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft())
                                                > triggerThreshold);
                            });

            log.info(
                    "Over {} rows written for streaming job {}. "
                            + "Triggering master failover by shutting down masterNode1.",
                    triggerThreshold,
                    jobId);

            masterNode1.shutdown();
            masterNode1 = null;

            HazelcastInstanceImpl finalMaster2 = masterNode2;
            Awaitility.await()
                    .atMost(1, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1, finalMaster2.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(3, TimeUnit.MINUTES)
                    .pollInterval(3, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.RUNNING, clientJobProxy.getJobStatus()));

            // Verify at least one pipeline's checkpoint id strictly grows on the new master.
            CounterStateStore<String> checkpointCounterStore = checkpointCounterStore(masterNode2);
            Map<Integer, Long> checkpointBefore = new HashMap<>();
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                checkpointBefore.clear();
                                for (int pipelineId = 1;
                                        pipelineId <= rowNumPerSource.length;
                                        pipelineId++) {
                                    String ckIdKey =
                                            StateStoreCheckpointIDCounter.convertLongIntToBase64(
                                                    jobId, pipelineId);
                                    Long value = checkpointCounterStore.get(ckIdKey);
                                    if (value != null) {
                                        checkpointBefore.put(pipelineId, value);
                                    }
                                }
                                Assertions.assertFalse(
                                        checkpointBefore.isEmpty(),
                                        "Waiting for checkpoint ids after failover");
                            });

            AtomicInteger observedPipelineId = new AtomicInteger(-1);
            AtomicLong ckIdBefore = new AtomicLong(-1);
            AtomicLong ckIdAfter = new AtomicLong(-1);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                boolean grew = false;
                                for (Map.Entry<Integer, Long> entry : checkpointBefore.entrySet()) {
                                    int pid = entry.getKey();
                                    long before = entry.getValue();
                                    String ckIdKey =
                                            StateStoreCheckpointIDCounter.convertLongIntToBase64(
                                                    jobId, pid);
                                    Long current = checkpointCounterStore.get(ckIdKey);
                                    if (current != null && current > before) {
                                        observedPipelineId.set(pid);
                                        ckIdBefore.set(before);
                                        ckIdAfter.set(current);
                                        grew = true;
                                        break;
                                    }
                                }
                                Assertions.assertTrue(
                                        grew,
                                        "Checkpoint id should grow after failover for at least"
                                                + " one pipeline");
                            });
            Assertions.assertTrue(
                    ckIdAfter.get() > ckIdBefore.get(),
                    String.format(
                            "Checkpoint id must continue to grow on the new master for at least"
                                    + " one pipeline (pipelineId=%d, before=%d, after=%d)",
                            observedPipelineId.get(), ckIdBefore.get(), ckIdAfter.get()));

            CheckpointCoordinator recoveredCoordinator =
                    getJobMaster(masterNode2, jobId)
                            .getCheckpointManager()
                            .getCheckpointCoordinator(observedPipelineId.get());
            Assertions.assertNotNull(recoveredCoordinator);
            clientJobProxy.cancelJob();
            // Recovery must also resolve cancellation through the job completion future.
            Assertions.assertEquals(JobStatus.CANCELED, clientJobProxy.waitForJobComplete());
            // Check before member shutdown, which would otherwise hide a replacement scheduler.
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                ScheduledExecutorService scheduler =
                                        (ScheduledExecutorService)
                                                ReflectionUtils.getField(
                                                                recoveredCoordinator, "scheduler")
                                                        .orElseThrow(
                                                                () ->
                                                                        new IllegalStateException(
                                                                                "Missing checkpoint scheduler"));
                                Assertions.assertTrue(
                                        scheduler.isShutdown(),
                                        "A canceled recovered pipeline must not recreate its scheduler");
                                Assertions.assertTrue(
                                        scheduler.isTerminated(),
                                        "All recovered checkpoint scheduler workers must exit after cancellation");
                            });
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
        }
    }

    /**
     * Regression test for the job-stuck-forever bug fixed by <a
     * href="https://github.com/apache/seatunnel/pull/10836">#10836</a> ("[Fix][Zeta] Job stuck
     * permanently after master failover, unable to complete"). That fix persists {@code
     * CheckpointCoordinator#readyToCloseStartingTask} - the set of bounded-source starting subtasks
     * that have already finished emitting data and are waiting for the final COMPLETED_POINT_TYPE
     * checkpoint to formally close the pipeline - into {@code runningJobStateIMap} (keyed by {@code
     * CheckpointCoordinator#getReadyToCloseImapKey()}) as each subtask reports in, and restores it
     * in {@code CheckpointCoordinator#restoreCoordinator} after a master failover. Before the fix
     * this bookkeeping lived only in the pre-failover master's JVM heap: a subtask that had already
     * reported ready to close never reports again (there is nothing left for it to signal), so a
     * fresh master starting from an empty set could never again observe {@code
     * readyToCloseStartingTask.size() == plan.getStartingSubtasks().size()}. The completing
     * checkpoint then never fired and the job stayed RUNNING forever even though every source had
     * already produced all of its data.
     *
     * <p>{@link #testBatchJobCompletesAfterMasterFailover()} above already covers master failover
     * for a BATCH job, but it deliberately triggers the kill once {@code observedRows >
     * expectedTotalRows / 4} - squarely in the middle of active source production, nowhere near the
     * close handshake this fix protects. This test targets that gap directly: instead of a
     * row-count threshold, the trigger condition is a white-box poll of the exact field the fix
     * introduced, so the master is killed while the close handshake itself is provably in flight.
     *
     * <p>Trigger construction: {@link #CLOSE_HANDSHAKE_TEMPLATE_CONF} defines two independent
     * FakeSource operators feeding one shared LocalFile sink. The pipeline generator splits this
     * two-input graph into two pipeline-local coordinators, each with exactly one starting subtask
     * (the split-enumerator coordinator; see {@link #CLOSE_HANDSHAKE_STARTING_SUBTASKS}). One
     * source is fast ({@code row.num = 5}, a single split) and the other is slow ({@code row.num =
     * 300} spread across 30 splits with a 300ms read interval between them, i.e. at least ~8.7
     * seconds to drain). {@code checkpoint.interval} is set far beyond this test's real runtime so
     * the completing checkpoint is the only checkpoint ever attempted. The test aggregates the two
     * coordinators' entries in {@code runningJobStateIMap}, via {@code
     * CheckpointCoordinator#getReadyToCloseImapKey()}, and waits until the aggregate is strictly
     * between 0 and {@link #CLOSE_HANDSHAKE_STARTING_SUBTASKS}, i.e. equal to 1: the fast source's
     * lone starting subtask has reported ready while the slow source's has not, so killing the
     * active master precisely exercises recovery of a non-empty, not-yet-complete close set. That
     * aggregate is transient, not stable, once it first turns non-zero -- see the tight poll
     * interval and accompanying comment on the {@code Awaitility} block below.
     *
     * <p>Unlike this class's other two tests, the cluster here uses two dedicated master-only nodes
     * (started via {@code createMasterHazelcastInstance}) plus a separate worker node (started via
     * {@code createWorkerHazelcastInstance}) that is never killed. This isolates the scenario to
     * coordinator-side recovery: the running source/sink tasks are never redeployed by the
     * failover, so no data can be duplicated or lost in flight, which lets the final assertion
     * check the row count exactly instead of with a ">=" tolerance.
     */
    @Test
    public void testBatchJobCompletesAfterMasterFailoverDuringCloseHandshake() throws Exception {
        String testCaseName = "testBatchJobCompletesAfterMasterFailoverDuringCloseHandshake";
        String testClusterName =
                "CheckpointCoordinatorFailoverIT_"
                        + "testBatchJobCompletesAfterMasterFailoverDuringCloseHandshake";
        // table_fast: parallelism 2 * row.num 5. table_slow: parallelism 2 * row.num 300.
        // Must match batch_fake_to_localfile_close_handshake_failover_template.conf.
        final long expectedTotalRows = 2 * 5 + 2 * 300;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig masterNode1Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        masterNode1Config
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        masterNode1Config.getEngineConfig().getHttpConfig().setEnabled(false);

        SeaTunnelConfig masterNode2Config = ConfigProvider.locateAndGetSeaTunnelConfig();
        masterNode2Config
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        masterNode2Config.getEngineConfig().getHttpConfig().setEnabled(false);

        SeaTunnelConfig workerNodeConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        workerNodeConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        workerNodeConfig.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, finalMaster1.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, CLOSE_HANDSHAKE_TEMPLATE_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, masterNode1Config);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            // Resolve both pipeline ids. PipelineGenerator intentionally splits the shared-sink
            // union into two coordinator-local pipelines, one for each FakeSource.
            HazelcastInstanceImpl finalMaster1ForPlan = masterNode1;
            AtomicInteger firstPipelineIdHolder = new AtomicInteger(-1);
            AtomicInteger secondPipelineIdHolder = new AtomicInteger(-1);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(50, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                JobMaster jobMaster = getJobMaster(finalMaster1ForPlan, jobId);
                                Assertions.assertNotNull(
                                        jobMaster, "job master should be registered by now");
                                PhysicalPlan physicalPlan = jobMaster.getPhysicalPlan();
                                Assertions.assertNotNull(
                                        physicalPlan, "physical plan should be built by now");
                                Assertions.assertEquals(
                                        2,
                                        physicalPlan.getPipelineList().size(),
                                        "the shared-sink union should split into one pipeline per"
                                                + " FakeSource");
                                firstPipelineIdHolder.set(
                                        physicalPlan.getPipelineList().get(0).getPipelineId());
                                secondPipelineIdHolder.set(
                                        physicalPlan.getPipelineList().get(1).getPipelineId());
                            });
            int firstPipelineId = firstPipelineIdHolder.get();
            int secondPipelineId = secondPipelineIdHolder.get();

            // Poll the fix's own persisted bookkeeping until it shows a partial close handshake:
            // table_fast's subtask has reported ready to close, table_slow's has not.
            //
            // This window is genuinely transient, not merely "eventually true and then stable":
            // CheckpointCoordinator#readyToClose persists table_fast's entry and, in the same
            // call, immediately triggers its COMPLETED_POINT_TYPE checkpoint since that pipeline
            // has only one starting subtask (see CLOSE_HANDSHAKE_STARTING_SUBTASKS); once that
            // checkpoint finishes, the pipeline reaches a terminal state and its
            // CheckpointCoordinator#shutdown removes this same IMap entry (readyToCloseImapKey)
            // because that path is a real completion, not a master-failover reset. For a 5-row,
            // one-split source this whole reported->completed->removed sequence can run to
            // completion inside a single JVM well under this loop's earlier poll interval, so a
            // sparser poll can sleep through the entire window and observe 0 both before and
            // after it existed. Polling every millisecond instead of every 20ms does not make the
            // window itself any wider, but it multiplies how many chances this loop gets to land
            // inside it before it closes.
            HazelcastInstanceImpl finalMaster1ForPoll = masterNode1;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                int readyCount =
                                        getReadyToCloseCount(
                                                        finalMaster1ForPoll, jobId, firstPipelineId)
                                                + getReadyToCloseCount(
                                                        finalMaster1ForPoll,
                                                        jobId,
                                                        secondPipelineId);
                                Assertions.assertTrue(
                                        readyCount > 0
                                                && readyCount < CLOSE_HANDSHAKE_STARTING_SUBTASKS,
                                        String.format(
                                                "Waiting for a partial close handshake"
                                                        + " (readyToClose=%d, total=%d)",
                                                readyCount, CLOSE_HANDSHAKE_STARTING_SUBTASKS));
                            });

            log.info(
                    "Job {} has partial close handshakes in flight (some but not all of {}"
                            + " starting subtasks reported ready to close). Triggering"
                            + " master failover by shutting down masterNode1.",
                    jobId,
                    CLOSE_HANDSHAKE_STARTING_SUBTASKS);

            masterNode1.shutdown();
            masterNode1 = null;

            HazelcastInstanceImpl finalMaster2 = masterNode2;
            Awaitility.await()
                    .atMost(1, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster2.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = clientJobProxy.getJobStatus();
                                Assertions.assertTrue(
                                        status == JobStatus.RUNNING || status == JobStatus.FINISHED,
                                        "Waiting for job status to recover after master failover,"
                                                + " current status: "
                                                + status);
                            });
            Assertions.assertEquals(JobStatus.FINISHED, clientJobProxy.waitForJobComplete());

            long actualRows = FileUtils.getFileLineNumberFromDir(testResources.getLeft());
            Assertions.assertEquals(
                    expectedTotalRows,
                    actualRows,
                    "The dedicated worker node hosting every source/sink task is never killed, so"
                            + " recovery from this failover is pure coordinator-side bookkeeping"
                            + " with nothing to redo: the row count must match exactly, not just"
                            + " satisfy a '>=' tolerance.");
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
            if (workerNode != null) {
                workerNode.shutdown();
            }
        }
    }

    /**
     * Closes a drained unbounded reader through the real idle-close checkpoint handshake, then
     * switches dedicated masters while its worker stays alive. A newly completed checkpoint must be
     * persisted after failover; allocating a checkpoint ID alone would miss a timeout caused by
     * waiting for the finished reader's acknowledgement. The fixed slot released by that reader
     * must also stay free after failover.
     */
    @Test
    public void testCheckpointCompletesAfterMasterFailoverWithIdleClosedReader() throws Exception {
        String testCaseName = "testCheckpointCompletesAfterMasterFailoverWithIdleClosedReader";
        String clusterName =
                TestUtils.getClusterName("CheckpointCoordinatorFailoverIT_" + testCaseName);
        SeaTunnelConfig firstConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        firstConfig.getHazelcastConfig().setClusterName(clusterName);
        firstConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        SeaTunnelConfig secondConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        secondConfig.getHazelcastConfig().setClusterName(clusterName);
        secondConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        SeaTunnelConfig workerConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        workerConfig.getHazelcastConfig().setClusterName(clusterName);
        workerConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Two reader/writer groups, an enumerator and a LocalFile committer.
        int initialSlots = 4;
        workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(initialSlots);
        HazelcastInstanceImpl first = null;
        HazelcastInstanceImpl second = null;
        HazelcastInstanceImpl worker = null;
        SeaTunnelClient client = null;
        try {
            first = SeaTunnelServerStarter.createMasterHazelcastInstance(firstConfig);
            second = SeaTunnelServerStarter.createMasterHazelcastInstance(secondConfig);
            worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
            HazelcastInstanceImpl originalMaster = first;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3, originalMaster.getCluster().getMembers().size()));
            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> resources =
                    createTestResources(
                            testCaseName,
                            "stream_fake_to_localfile_idle_reader_failover_template.conf");
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            client = new SeaTunnelClient(clientConfig);
            ClientJobProxy job =
                    client.createExecutionContext(resources.getRight(), jobConfig, firstConfig)
                            .execute();
            long jobId = job.getJobId();
            // FakeSource emits row.num=10 per reader at parallelism=2, then remains unbounded.
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertEquals(
                                        20,
                                        FileUtils.getFileLineNumberFromDir(resources.getLeft()));
                            });
            JobMaster jobMaster = getJobMaster(first, jobId);
            PhysicalVertex idleReader =
                    jobMaster.getPhysicalPlan().getPipelineList().get(0).getPhysicalVertexList()
                            .stream()
                            .filter(
                                    vertex ->
                                            vertex.getTaskGroup().getTasks().stream()
                                                    .anyMatch(
                                                            SourceSeaTunnelTask.class::isInstance))
                            .findFirst()
                            .orElseThrow(() -> new IllegalStateException("Missing source reader"));
            SourceSeaTunnelTask<?, ?> source =
                    (SourceSeaTunnelTask<?, ?>)
                            idleReader.getTaskGroup().getTasks().stream()
                                    .filter(SourceSeaTunnelTask.class::isInstance)
                                    .findFirst()
                                    .get();
            SeaTunnelServer workerServer =
                    worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
            Assertions.assertEquals(
                    initialSlots,
                    workerServer.getSlotService().getWorkerProfile().getAssignedSlots().length);
            jobMaster.getCheckpointManager().readyToCloseIdleTask(source.getTaskLocation());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        ExecutionState.FINISHED, idleReader.getExecutionState());
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                Assertions.assertEquals(
                                        initialSlots - 1,
                                        workerServer
                                                .getSlotService()
                                                .getWorkerProfile()
                                                .getAssignedSlots()
                                                .length);
                            });
            CompletedCheckpoint checkpointBefore = latestCompletedCheckpoint(first, jobId);
            Assertions.assertNotNull(checkpointBefore);
            first.shutdown();
            first = null;
            long failoverCompletedAt = System.currentTimeMillis();
            HazelcastInstanceImpl newMaster = second;
            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        2, newMaster.getCluster().getMembers().size());
                                Assertions.assertEquals(JobStatus.RUNNING, job.getJobStatus());
                                CompletedCheckpoint checkpoint =
                                        latestCompletedCheckpoint(newMaster, jobId);
                                Assertions.assertNotNull(checkpoint);
                                Assertions.assertTrue(
                                        checkpoint.getCheckpointId()
                                                > checkpointBefore.getCheckpointId());
                                Assertions.assertTrue(
                                        checkpoint.getCheckpointTimestamp() > failoverCompletedAt,
                                        "A checkpoint triggered after master shutdown must complete");
                            });
            Assertions.assertEquals(20, FileUtils.getFileLineNumberFromDir(resources.getLeft()));
            Assertions.assertEquals(
                    initialSlots - 1,
                    workerServer.getSlotService().getWorkerProfile().getAssignedSlots().length);
            job.cancelJob();
            Assertions.assertEquals(JobStatus.CANCELED, job.waitForJobComplete());
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            0,
                                            workerServer
                                                    .getSlotService()
                                                    .getWorkerProfile()
                                                    .getAssignedSlots()
                                                    .length));
        } finally {
            if (client != null) {
                client.close();
            }
            if (first != null) {
                first.shutdown();
            }
            if (second != null) {
                second.shutdown();
            }
            if (worker != null) {
                worker.shutdown();
            }
        }
    }

    /**
     * Regression test for the checkpoint-trigger failure in <a
     * href="https://github.com/apache/seatunnel/issues/10442">#10442</a>, fixed by <a
     * href="https://github.com/apache/seatunnel/pull/10448">#10448</a>. A synchronous
     * barrier-dispatch failure must fail the job through {@code CHECKPOINT_INSIDE_ERROR}, rather
     * than leave it RUNNING forever with a pending checkpoint that prevents subsequent triggers.
     *
     * <p>After a healthy checkpoint, remove this pipeline's real slot-profile bookkeeping so the
     * next dispatch fails in {@code JobMaster#queryTaskGroupAddress}. Completion notifications use
     * the same address lookup, so an allocated checkpoint ID alone is not a safe injection point.
     * Wait for {@code pendingCounter == 0}, which is reached after completion notifications, and
     * remove the entry while holding the coordinator's trigger lock. This excludes a new trigger
     * between the idle check and removal without changing the production error-handling path.
     */
    @Test
    public void testStreamJobFailsAfterCheckpointTriggerDispatchFailure() throws Exception {
        String testCaseName = "testStreamJobFailsAfterCheckpointTriggerDispatchFailure";
        String testClusterName = "CheckpointCoordinatorFailoverIT_" + testCaseName;
        // Single-pipeline job (one FakeSource, one LocalFile sink): PipelineGenerator assigns
        // pipeline ids starting at 1, so this is the fixed key identifying this job's sole
        // pipeline in ownedSlotProfilesIMap.
        int pipelineId = 1;

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;

        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config.getEngineConfig().getHttpConfig().setEnabled(false);

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(config);

            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, TRIGGER_DISPATCH_FAILURE_TEMPLATE_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, config);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();
            long jobId = clientJobProxy.getJobId();

            Awaitility.await()
                    .atMost(2, TimeUnit.MINUTES)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft())
                                                > 0,
                                        "Waiting for the source to start producing rows");
                            });

            CheckpointCoordinator coordinator =
                    getJobMaster(node, jobId)
                            .getCheckpointManager()
                            .getCheckpointCoordinator(pipelineId);
            // Reflectively access the private lock and pendingCounter to time fault injection.
            // Keep these field lookups in sync when refactoring CheckpointCoordinator.
            Object triggerLock =
                    ReflectionUtils.getField(coordinator, "lock")
                            .orElseThrow(
                                    () -> new IllegalStateException("Missing checkpoint lock"));
            AtomicInteger pendingCounter =
                    (AtomicInteger)
                            ReflectionUtils.getField(coordinator, "pendingCounter")
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "Missing pending checkpoint counter"));
            CounterStateStore<String> checkpointCounterStore = checkpointCounterStore(node);
            String checkpointIdKey =
                    StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, pipelineId);
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedSlotProfilesIMap =
                    node.getMap(Constant.IMAP_OWNED_SLOT_PROFILES);
            PipelineLocation pipelineLocation = new PipelineLocation(jobId, pipelineId);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                // Trigger creation and pendingCounter increment hold this lock.
                                // Completion only decrements pendingCounter after notify succeeds.
                                synchronized (triggerLock) {
                                    Long currentId = checkpointCounterStore.get(checkpointIdKey);
                                    Assertions.assertNotNull(
                                            currentId,
                                            "waiting for the first checkpoint id to be allocated");
                                    Assertions.assertTrue(
                                            currentId >= 2,
                                            "waiting for at least one checkpoint to be triggered");
                                    Assertions.assertEquals(
                                            0,
                                            pendingCounter.get(),
                                            "waiting for checkpoint completion notifications"
                                                    + " before injecting the dispatch failure");
                                    Map<TaskGroupLocation, SlotProfile> removedSlotProfiles =
                                            ownedSlotProfilesIMap.remove(pipelineLocation);
                                    Assertions.assertNotNull(
                                            removedSlotProfiles,
                                            "the running task's slot-profile bookkeeping should"
                                                    + " exist before injection");
                                    log.info(
                                            "Job {} has no pending checkpoint; removed pipeline {}'s"
                                                    + " slot-profile bookkeeping ({} task group(s))"
                                                    + " before the next checkpoint-barrier dispatch.",
                                            jobId,
                                            pipelineId,
                                            removedSlotProfiles.size());
                                }
                            });

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.FAILED, clientJobProxy.getJobStatus()));

            JobResult jobResult = clientJobProxy.waitForJobCompleteV2();
            Assertions.assertEquals(JobStatus.FAILED, jobResult.getStatus());
            Assertions.assertNotNull(
                    jobResult.getError(), "a FAILED job should carry a non-null error message");
            Assertions.assertTrue(
                    jobResult
                            .getError()
                            .contains(CheckpointCloseReason.CHECKPOINT_INSIDE_ERROR.message()),
                    () ->
                            "Expected the job failure to be attributed to the checkpoint"
                                    + " coordinator's CHECKPOINT_INSIDE_ERROR path (see"
                                    + " CheckpointCoordinator#handleCoordinatorError), but got: "
                                    + jobResult.getError());
            Assertions.assertTrue(
                    jobResult.getError().contains("can't find task group address"),
                    () ->
                            "Expected the injected address lookup failure, but got: "
                                    + jobResult.getError());
            Assertions.assertTrue(
                    jobResult.getError().contains("CheckpointCoordinator.triggerCheckpoint"),
                    () -> "Expected a barrier-dispatch failure, but got: " + jobResult.getError());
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
     * Regression test for the third scenario named in the original bug report (apache/seatunnel
     * #10834, fixed by #10836): a STREAMING job is asked to stop via savepoint, and a master
     * failover happens while that savepoint's shutdown sequence is genuinely in flight -- some
     * parallel source subtasks have already acknowledged the savepoint's checkpoint barrier while
     * others have not.
     *
     * <p>#10836 only fixed {@code readyToCloseStartingTask} loss on failover (see {@link
     * #testBatchJobCompletesAfterMasterFailover} and {@link
     * #testStreamJobContinuesAfterMasterFailover} above), which guards the natural end-of-data
     * completion path used by BATCH jobs and by a STREAMING source that exhausts itself. A
     * client-triggered savepoint is a different code path with no equivalent protection, confirmed
     * by reading the current restore path end to end:
     *
     * <ul>
     *   <li>{@code JobMaster#savePoint()} (seatunnel-engine-server/.../master/JobMaster.java,
     *       around line 1295) sets the job's top-level status to {@code JobStatus#DOING_SAVEPOINT}
     *       via {@code PhysicalPlan#savepointJob()} and then calls {@code
     *       CheckpointManager#triggerSavePointsAndWaitComplete()}, which creates a {@code
     *       SAVEPOINT_TYPE} {@code PendingCheckpoint} per pipeline and waits for every subtask to
     *       acknowledge it.
     *   <li>If the master dies before that {@code PendingCheckpoint} is fully acknowledged, {@code
     *       CoordinatorService#restoreJobFromMasterActiveSwitch}
     *       (seatunnel-engine-server/.../CoordinatorService.java, around line 1159) unconditionally
     *       calls {@code PhysicalPlan#updateJobState(JobStatus.PENDING)} on the restored job.
     *       {@code PhysicalPlan#stateProcess()}'s {@code PENDING} case
     *       (dag/physical/PhysicalPlan.java, around line 390) unconditionally cascades this
     *       straight through to {@code JobStatus#RUNNING} -- nothing in that restore path checks
     *       whether the job's status was {@code DOING_SAVEPOINT} before the failover, so that
     *       marker is silently lost.
     *   <li>{@code CheckpointCoordinator#restoreCoordinator} (checkpoint/CheckpointCoordinator
     *       .java, around line 673) independently discards the in-flight {@code SAVEPOINT_TYPE}
     *       {@code PendingCheckpoint} via {@code cleanPendingCheckpoint
     *       (CHECKPOINT_COORDINATOR_RESET)} and, once the pipeline's tasks are confirmed running
     *       again, re-triggers only a regular {@code CHECKPOINT_TYPE} checkpoint. Nothing
     *       re-derives "a savepoint was requested" from anywhere, and {@code startSavepoint()} is
     *       never called again.
     * </ul>
     *
     * <p>Net effect: the client's original savepoint request is silently and permanently dropped.
     * The job keeps running and periodically checkpointing as if the savepoint had never been
     * requested, which is exactly the "stuck permanently, unable to complete" signature #10834
     * describes -- for the one scenario its own fix and tests never actually exercised.
     *
     * <p>This is unlike the plain {@code cancelJob()} path (see {@link
     * #testStreamJobContinuesAfterMasterFailover}), which is not affected by the same restore
     * cascade: {@code SubPlan} has a real {@code PipelineStatus#CANCELING} state that survives
     * restore (see {@code SubPlan#restorePipelineState}, dag/physical/SubPlan.java around line 565,
     * and its {@code CANCELING} case in {@code SubPlan#stateProcess}, around line 724, which simply
     * re-sends {@code task.cancel()} to every task). Savepoint has no pipeline-level equivalent of
     * {@code CANCELING} to survive on -- the only markers that "a savepoint is in progress" ever
     * existed are the job-level {@code DOING_SAVEPOINT} status and the transient, in-memory {@code
     * PendingCheckpoint}, and both are discarded unconditionally by the restore path traced above.
     * Savepoint is therefore the scenario chosen for this regression test: of the two
     * shutdown-during-failover variants the issue names, it is both reliably triggerable with this
     * harness's existing primitives (the client's {@code savePointJob} call, mirroring how the two
     * tests above already drive cancel and natural completion) and, per the source trace above, the
     * one where the underlying gap is real and independently confirmed by reading the restore path
     * rather than assumed from the issue text.
     *
     * <p><b>Precise-timing technique:</b> the exact moment to kill the master is detected by
     * white-box polling {@code CheckpointCoordinator}'s private {@code pendingCheckpoints} field
     * via {@link ReflectionUtils#getField}, the same reflection idiom this module's own {@code
     * CheckpointCoordinatorTest} unit tests already use to reach the same field, applied here at
     * the live, in-process E2E level instead of against a mock -- this harness runs {@code
     * HazelcastInstanceImpl} directly in the test JVM, the same reach-into-the-live-instance
     * pattern {@link #checkpointCounterStore} above already relies on. A blind wall-clock or
     * row-count delay is not precise enough here, because the window between the savepoint barrier
     * being dispatched and the last parallel subtask acknowledging it is short and not observable
     * from outside the coordinator: the test instead waits until (a) the job's top-level status has
     * actually flipped to {@code DOING_SAVEPOINT} and (b) the coordinator holds a {@code
     * SAVEPOINT_TYPE} {@code PendingCheckpoint} whose completable future is not yet done -- i.e.
     * the barrier has been dispatched but not every subtask has acknowledged it -- before
     * terminating the master.
     *
     * <p><b>Proof that the redrive ran:</b> reaching {@code SAVEPOINT_DONE} is necessary but not
     * sufficient, because the pre-shutdown checks are check-then-act and the old master could in
     * principle still finish the savepoint in the instant before it goes down. The test therefore
     * also asserts that the client's own {@code savePointJob} call failed (it is pinned to the old
     * master's member uuid, so only the old master completing the savepoint could have answered it)
     * and that the savepoint which ended the job was triggered strictly after the one observed in
     * flight on the old master, i.e. it was created by the restored master's redrive.
     */
    @Test
    public void testStreamJobResolvesToSavepointDoneAfterMasterFailoverDuringSavepointShutdown()
            throws Exception {
        String testCaseName =
                "testStreamJobResolvesToSavepointDoneAfterMasterFailoverDuringSavepointShutdown";
        String testClusterName = "CheckpointCoordinatorFailoverIT_" + testCaseName;

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        SeaTunnelClient engineClient = null;
        AtomicReference<Throwable> savepointCallFailure = new AtomicReference<>();

        SeaTunnelConfig config1 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config1.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config1.getEngineConfig().getHttpConfig().setEnabled(false);

        SeaTunnelConfig config2 = ConfigProvider.locateAndGetSeaTunnelConfig();
        config2.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        config2.getEngineConfig().getHttpConfig().setEnabled(false);

        DeployMode originalDeployMode = Common.getDeployMode();
        ExecutorService savepointCaller = Executors.newSingleThreadExecutor();
        try {
            masterNode1 = SeaTunnelServerStarter.createHazelcastInstance(config1);
            masterNode2 = SeaTunnelServerStarter.createHazelcastInstance(config2);

            HazelcastInstanceImpl finalMaster1 = masterNode1;
            Awaitility.await()
                    .atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMaster1.getCluster().getMembers().size()));

            Common.setDeployMode(DeployMode.CLUSTER);
            ImmutablePair<String, String> testResources =
                    createTestResources(testCaseName, SAVEPOINT_TEMPLATE_CONF);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);
            ClientJobExecutionEnvironment jobExecutionEnv =
                    engineClient.createExecutionContext(
                            testResources.getRight(), jobConfig, config1);
            ClientJobProxy clientJobProxy = jobExecutionEnv.execute();

            long jobId = clientJobProxy.getJobId();

            // Wait until the job is genuinely streaming (row.num in the conf template is large
            // enough that it never finishes naturally within this test) and has produced some
            // output, mirroring the "wait for real progress before acting" pattern used above.
            Awaitility.await()
                    .atMost(3, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, clientJobProxy.getJobStatus());
                                Assertions.assertTrue(
                                        FileUtils.getFileLineNumberFromDir(testResources.getLeft())
                                                > 50);
                            });

            log.info("Job {} is RUNNING with output flowing. Triggering client savepoint.", jobId);

            // SeaTunnelClient#savePointJob blocks (join()) until the server-side savepoint
            // sequence finishes, so it must run off this thread: the test thread needs to keep
            // polling masterNode1's internal state and then kill masterNode1 while that sequence
            // is still genuinely in flight.
            SeaTunnelClient finalEngineClient = engineClient;
            Future<?> savepointCall =
                    savepointCaller.submit(
                            () -> {
                                try {
                                    finalEngineClient.savePointJob(jobId);
                                } catch (Throwable e) {
                                    // Recorded, never rethrown: the test thread decides what a
                                    // failure means. Before masterNode1.shutdown() it is a
                                    // harness failure and fails the test immediately (see
                                    // assertSavepointCallStillPending). After the shutdown it
                                    // is the expected outcome -- the RPC is pinned to
                                    // masterNode1's member uuid, so the old master dying while
                                    // it is in flight is the only way this call can end -- and
                                    // it is asserted below as proof that masterNode1 did not
                                    // complete the savepoint itself.
                                    savepointCallFailure.set(e);
                                    log.info(
                                            "savePointJob call for job {} ended with: {}",
                                            jobId,
                                            e.toString());
                                }
                            });

            // The poll ends as soon as either the savepoint is observably mid-shutdown or the
            // client call has already ended. It must not throw for the latter: ignoreExceptions()
            // (needed because the reflective read below can race the master's own state
            // transitions) swallows AssertionError too, so a fail-fast raised inside this lambda
            // would only ever surface as the 30 s ConditionTimeoutException. The verdict on a
            // finished call is therefore taken on the test thread, right after the poll.
            HazelcastInstanceImpl finalMaster1ForPoll = masterNode1;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(10, TimeUnit.MILLISECONDS)
                    .ignoreExceptions()
                    .until(
                            () ->
                                    savepointCall.isDone()
                                            || findInFlightSavepointCheckpoint(
                                                            finalMaster1ForPoll,
                                                            jobId,
                                                            SAVEPOINT_TEST_PIPELINE_ID)
                                                    != null);
            assertSavepointCallStillPending(
                    savepointCall, savepointCallFailure, "before master failover");

            log.info(
                    "Observed job {} DOING_SAVEPOINT with an unacknowledged savepoint checkpoint"
                            + " in flight. Triggering master failover now by shutting down"
                            + " masterNode1.",
                    jobId);

            assertSavepointCallStillPending(
                    savepointCall, savepointCallFailure, "immediately before master shutdown");
            PendingCheckpoint inFlightSavepoint =
                    findInFlightSavepointCheckpoint(
                            finalMaster1ForPoll, jobId, SAVEPOINT_TEST_PIPELINE_ID);
            Assertions.assertNotNull(
                    inFlightSavepoint,
                    "savepoint checkpoint completed on the old master before shutdown");
            // Captured now so the savepoint that eventually ends the job can be told apart from
            // this one after the failover (see the assertions following SAVEPOINT_DONE below).
            long inFlightSavepointTriggeredAt = inFlightSavepoint.getCheckpointTimestamp();
            PassiveCompletableFuture<CompletedCheckpoint> oldSavepointCompletion =
                    inFlightSavepoint.getCompletableFuture();
            masterNode1.shutdown();
            masterNode1 = null;

            // A reset or shutdown can resolve the pending checkpoint without a value or with
            // an exception. A non-null result means the old coordinator received every ACK,
            // even if the shutdown prevented its RPC response from reaching the client.
            assertOldSavepointDidNotComplete(oldSavepointCompletion);

            HazelcastInstanceImpl finalMaster2 = masterNode2;
            Awaitility.await()
                    .atMost(1, TimeUnit.MINUTES)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1, finalMaster2.getCluster().getMembers().size()));

            Awaitility.await()
                    .atMost(3, TimeUnit.MINUTES)
                    .pollInterval(2, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                JobStatus status = clientJobProxy.getJobStatus();
                                Assertions.assertTrue(
                                        status.isEndState(),
                                        "Waiting for the job to resolve to a terminal state"
                                                + " after master failover during savepoint"
                                                + " shutdown, current status: "
                                                + status);
                            });
            Assertions.assertEquals(
                    JobStatus.SAVEPOINT_DONE,
                    clientJobProxy.getJobStatus(),
                    "Job must resolve to SAVEPOINT_DONE, not silently resume running or finish"
                            + " through the wrong terminal status, after a master failover that"
                            + " hit mid-way through a savepoint shutdown");

            // SAVEPOINT_DONE alone does not prove the redrive ran: the checks above are
            // check-then-act, so masterNode1 could in principle still have finished the savepoint
            // in the instant before shutdown() took effect. Two independent facts rule that out.
            // (1) The client's own call failed. It is pinned to masterNode1's member uuid
            // (SeaTunnelHazelcastClient#requestOnMasterAndGetCompletableFuture), so a normal
            // return could only have come from masterNode1 answering it, i.e. completing the
            // savepoint itself.
            savepointCall.get(30, TimeUnit.SECONDS);
            Assertions.assertNotNull(
                    savepointCallFailure.get(),
                    "the client's savePointJob call returned normally, which means masterNode1"
                            + " completed the savepoint before it was shut down and the"
                            + " post-failover redrive was never exercised");
            // (2) The savepoint that ended the job was triggered strictly after the one that was
            // in flight on masterNode1, so it was created by masterNode2's redrive. The checkpoint
            // id cannot tell the two apart: CheckpointManager re-seeds the pipeline's id counter
            // from the latest *completed* checkpoint on restore (StateStoreCheckpointIDCounter
            // #setCount), so the redriven savepoint normally reuses the dropped one's id. Its
            // trigger timestamp is taken at creation (CheckpointCoordinator#startSavepoint) and is
            // therefore the discriminating field.
            CompletedCheckpoint redrivenSavepoint = latestCompletedCheckpoint(finalMaster2, jobId);
            Assertions.assertNotNull(
                    redrivenSavepoint,
                    "the restored master must have recorded a completed savepoint");
            Assertions.assertTrue(
                    redrivenSavepoint.getCheckpointType().isSavepoint(),
                    () ->
                            "the checkpoint that ended the job must be a savepoint, but was "
                                    + redrivenSavepoint.getCheckpointType());
            Assertions.assertTrue(
                    redrivenSavepoint.getCheckpointTimestamp() > inFlightSavepointTriggeredAt,
                    () ->
                            "the savepoint that ended the job (id "
                                    + redrivenSavepoint.getCheckpointId()
                                    + ", triggered at "
                                    + redrivenSavepoint.getCheckpointTimestamp()
                                    + ") is the one that was already in flight on masterNode1"
                                    + " (triggered at "
                                    + inFlightSavepointTriggeredAt
                                    + "), so it was completed by the old master and not"
                                    + " redriven by the restored master");

            // Recheck after the failed old RPC and the persisted redrive in case the old
            // completion callback was racing the first observation.
            assertOldSavepointDidNotComplete(oldSavepointCompletion);
        } finally {
            Common.setDeployMode(originalDeployMode);
            savepointCaller.shutdownNow();
            if (engineClient != null) {
                engineClient.close();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
        }
    }

    private static void assertOldSavepointDidNotComplete(
            PassiveCompletableFuture<CompletedCheckpoint> completion) {
        if (completion.isDone() && !completion.isCompletedExceptionally()) {
            Assertions.assertNull(
                    completion.getNow(null),
                    "old master fully acknowledged the savepoint before shutdown");
        }
    }

    private CompletedCheckpoint latestCompletedCheckpoint(HazelcastInstanceImpl master, long jobId)
            throws CheckpointStorageException {
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        // Completion monitoring is published only after storage finishes writing. Reading the
        // latest filename directly could race an empty/partial file in LocalFileStorage.
        CheckpointOverview overview =
                server.getEngineContext()
                        .getStateStores()
                        .auxiliary()
                        .checkpointOverviewStateStore()
                        .get(jobId);
        PipelineCheckpointOverview pipeline =
                overview == null ? null : overview.getPipelines().get(1);
        if (pipeline == null || pipeline.getLatestCompleted() == null) {
            return null;
        }
        PipelineState checkpoint =
                server.getCheckpointService()
                        .getCheckpointStorage()
                        .getCheckpoint(
                                String.valueOf(jobId),
                                "1",
                                String.valueOf(pipeline.getLatestCompleted().getCheckpointId()));
        return checkpoint == null
                ? null
                : new ProtoStuffSerializer()
                        .deserialize(checkpoint.getStates(), CompletedCheckpoint.class);
    }

    private ImmutablePair<String, String> createTestResources(
            @NonNull String testCaseName, String templateConf) throws IOException {
        Map<String, String> valueMap = new HashMap<>();
        valueMap.put(DYNAMIC_TEST_CASE_NAME, testCaseName);

        String targetDir = "/tmp/hive/warehouse/" + testCaseName;
        targetDir = targetDir.replace("/", File.separator);
        FileUtils.createNewDir(targetDir);

        String targetConfigFilePath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(templateConf, valueMap, targetConfigFilePath);

        return new ImmutablePair<>(targetDir, targetConfigFilePath);
    }

    private CounterStateStore<String> checkpointCounterStore(HazelcastInstanceImpl instance) {
        SeaTunnelServer server =
                instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getEngineContext().getStateStores().checkpointCounterStore();
    }

    /** Reads the current job master from the active SeaTunnel server embedded in the test node. */
    private static JobMaster getJobMaster(HazelcastInstanceImpl activeMaster, long jobId) {
        SeaTunnelServer server =
                activeMaster.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getJobMaster(jobId);
    }

    /**
     * Reads the exact bookkeeping the fix for <a
     * href="https://github.com/apache/seatunnel/pull/10836">#10836</a> persists: how many of a
     * pipeline's starting (source) subtasks have already called {@code
     * CheckpointCoordinator#readyToClose}, as recorded in {@code runningJobStateIMap} under the key
     * returned by {@code CheckpointCoordinator#getReadyToCloseImapKey()}. This is the same IMap
     * entry {@code restoreCoordinator} reads back after a master failover, so polling it directly -
     * rather than inferring readiness from a row-count threshold - reliably targets the exact
     * window that fix protects.
     *
     * <p>Returns 0 while the job master, checkpoint manager, or pipeline coordinator has not been
     * registered yet, instead of throwing, so callers can poll this from inside an Awaitility
     * {@code untilAsserted} block: Awaitility only retries on {@link AssertionError}, so any other
     * exception thrown here would abort the poll on its very first (too-early) invocation.
     */
    private static int getReadyToCloseCount(
            HazelcastInstanceImpl masterNode, long jobId, int pipelineId) {
        JobMaster jobMaster = getJobMaster(masterNode, jobId);
        if (jobMaster == null) {
            return 0;
        }
        CheckpointManager checkpointManager = jobMaster.getCheckpointManager();
        if (checkpointManager == null) {
            return 0;
        }
        CheckpointCoordinator coordinator;
        try {
            coordinator = checkpointManager.getCheckpointCoordinator(pipelineId);
        } catch (RuntimeException e) {
            // The coordinator for this pipeline has not been registered yet.
            return 0;
        }
        IMap<Object, Object> runningJobStateIMap =
                masterNode.getMap(Constant.IMAP_RUNNING_JOB_STATE);
        Object stored = runningJobStateIMap.get(coordinator.getReadyToCloseImapKey());
        return stored instanceof Set ? ((Set<?>) stored).size() : 0;
    }

    /**
     * Returns the savepoint checkpoint that is in flight for {@code jobId}'s pipeline {@code
     * pipelineId} on {@code instance} while a client-triggered savepoint shutdown is genuinely
     * mid-way: the top-level job status has already flipped to {@link JobStatus#DOING_SAVEPOINT}
     * and the coordinator holds a savepoint {@code PendingCheckpoint} whose barrier has been
     * dispatched but not yet acknowledged by every subtask. Used to pick the precise moment to kill
     * the master in {@link
     * #testStreamJobResolvesToSavepointDoneAfterMasterFailoverDuringSavepointShutdown} -- neither
     * "job status is DOING_SAVEPOINT" alone (the checkpoint might not have been created yet) nor "a
     * savepoint PendingCheckpoint exists" alone (it could already be fully acknowledged) is enough
     * on its own to prove the shutdown is genuinely in flight. The returned checkpoint's trigger
     * timestamp is what the test later compares the job-ending savepoint against.
     *
     * @param instance the live master node to inspect
     * @param jobId the job under test
     * @param pipelineId the pipeline to inspect (see {@link #SAVEPOINT_TEST_PIPELINE_ID})
     * @return the in-flight savepoint checkpoint, or null unless the savepoint's shutdown is
     *     provably neither un-started nor already complete
     */
    private PendingCheckpoint findInFlightSavepointCheckpoint(
            HazelcastInstanceImpl instance, long jobId, int pipelineId) {
        SeaTunnelServer server =
                instance.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        JobMaster jobMaster = server.getCoordinatorService().getJobMaster(jobId);
        if (jobMaster == null) {
            return null;
        }
        if (jobMaster.getPhysicalPlan().getJobStatus() != JobStatus.DOING_SAVEPOINT) {
            return null;
        }
        CheckpointCoordinator coordinator =
                jobMaster.getCheckpointManager().getCheckpointCoordinator(pipelineId);
        return findUnacknowledgedSavepointCheckpoint(coordinator);
    }

    /**
     * Fails the test immediately, with the original cause attached, if the asynchronous {@code
     * savePointJob} call has already ended at a point where it must still be blocked on
     * masterNode1. A finished call here means either the old master completed the savepoint (the
     * failover would then never exercise the redrive) or the call failed for an unrelated reason;
     * both are harness failures that must surface as such instead of as a later, misleading timeout
     * or a false pass.
     *
     * @param savepointCall the future wrapping the client's savePointJob call
     * @param savepointCallFailure the failure the call recorded, if it ended exceptionally
     * @param when describes the checkpoint of the test this guard protects, for the message
     */
    private static void assertSavepointCallStillPending(
            Future<?> savepointCall, AtomicReference<Throwable> savepointCallFailure, String when) {
        if (!savepointCall.isDone()) {
            return;
        }
        Throwable failure = savepointCallFailure.get();
        if (failure != null) {
            throw new AssertionError("savePointJob failed " + when, failure);
        }
        Assertions.fail("savePointJob completed " + when);
    }

    /**
     * Reflects into {@code CheckpointCoordinator}'s private {@code pendingCheckpoints} map -- the
     * same field this module's own {@code CheckpointCoordinatorTest} unit tests already reach into
     * via {@link ReflectionUtils#getField} -- to find a savepoint checkpoint that has been created
     * (its barrier dispatched to every starting subtask) but is not yet fully acknowledged. There
     * is no public accessor for this map; {@code PendingCheckpoint#isFullyAcknowledged()} exists
     * but is {@code protected}, so this reads the map directly and uses the public {@code
     * getCompletableFuture().isDone()} (that future completes exactly when the checkpoint becomes
     * fully acknowledged, see {@code PendingCheckpoint#acknowledgeTask}) instead of reflecting into
     * that method too.
     *
     * @param coordinator the pipeline's checkpoint coordinator to inspect
     * @return the savepoint checkpoint that is currently pending and not yet fully acknowledged, or
     *     null if there is none
     */
    @SuppressWarnings("unchecked")
    private PendingCheckpoint findUnacknowledgedSavepointCheckpoint(
            CheckpointCoordinator coordinator) {
        Map<Long, PendingCheckpoint> pendingCheckpoints =
                (Map<Long, PendingCheckpoint>)
                        ReflectionUtils.getField(coordinator, "pendingCheckpoints").orElse(null);
        if (pendingCheckpoints == null || pendingCheckpoints.isEmpty()) {
            return null;
        }
        for (PendingCheckpoint pendingCheckpoint : pendingCheckpoints.values()) {
            if (pendingCheckpoint.getCheckpointType().isSavepoint()
                    && !pendingCheckpoint.getCompletableFuture().isDone()) {
                return pendingCheckpoint;
            }
        }
        return null;
    }
}
