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
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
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
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.e2e.crashrestart.AutoResumeProbe;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobHistoryService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Boundary guard for the Zeta crash-recovery contract: a streaming job that is still RUNNING when
 * the WHOLE cluster (master and worker) dies must be resumed automatically by the restarted
 * cluster, from the checkpoint the crashed incarnation stored.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Every master-switch failover test
 * keeps at least one member of the original Hazelcast cluster alive, so the surviving master
 * inherits its coordinator state from memory. A full cluster restart is different in three ways
 * that are invisible to those tests: (1) the coordinator runtime, pending queue and resource
 * manager start empty and the stale RUNNING job state must come back from the IMap map store
 * ({@code CoordinatorService#initCoordinatorService} dispatches {@code
 * restoreAllRunningJobFromMasterNodeSwitch} on every activation, including the first one); (2) the
 * checkpoint id counter is a fresh JVM, so it must be seeded from checkpoint storage by the {@code
 * masterFailoverRestore} path of {@code CheckpointManager} - if the restored pipeline counted from
 * 1 again it would silently overwrite the checkpoints of the dead incarnation while still reporting
 * RUNNING and "completed" checkpoints; (3) the slot profiles the crashed worker persisted must not
 * block the redeployment of the restored job on the replacement worker. The damage shows up only
 * after the restart: a job that stays a PENDING/RUNNING zombie, a writer that is created fresh
 * instead of restored, or checkpoint ids that regress below the pre-crash ones.
 *
 * <p>The contract, on one master node plus one fixed-slot lite worker with {@code engine*} IMap
 * persistence enabled and one STREAMING FakeSource -> test-only probe sink pipeline:
 *
 * <ol>
 *   <li>Before the crash the job is RUNNING on a live JobMaster, has persisted several periodic
 *       checkpoints and its writer was created fresh exactly once.
 *   <li>The master and then the worker are shut down while the job is RUNNING, so the job state and
 *       its checkpoints are the dirty crash footprint: no cancellation, no terminal state.
 *   <li>The restarted cluster - without any client action - must rebuild the JobMaster, requeue the
 *       job as a restore, reset the dead attempt's RUNNING vertex states (the tasks died with the
 *       worker, so {@code initStateFuture} classifies them as not executing any more, which
 *       consumes one pipeline attempt of the job's {@code job.retry.times} budget), deploy the
 *       resumed attempt on the replacement worker and reach RUNNING again.
 *   <li>The writer of the resumed attempt must be a restored writer handed exactly the {@code
 *       (checkpointId, rows)} state the crashed incarnation stored for the restore point, not a
 *       fresh writer, and the row counter must never rewind below the restore point.
 *   <li>Checkpoint ids must stay strictly above every pre-crash id, the restore point itself must
 *       survive in storage, and exactly one writer generation must exist for the whole stability
 *       window (no duplicate redeployment).
 *   <li>The restored job must still end its lifecycle cleanly: cancelling reaches CANCELED with
 *       terminal state cleanup and a CANCELED history record, and the restarted cluster must then
 *       admit and finish a fresh batch job.
 * </ol>
 *
 * <p>No connector, transform, SQL or format semantics are asserted; the FakeSource and the probe
 * sink are simple fixtures for the engine's lifecycle, checkpoint and scheduling contracts.
 */
@Slf4j
public class CrashRestartAutoResumeIT {

    private static final String JOB_CONF =
            "crashrestart/stream_fake_to_auto_resume_probe_sink.conf";

    /** Key that binds the probe sink writers to this test's recorder. */
    private static final String PROBE_KEY = "crash_restart_auto_resume_probe";

    /** Bounded batch job submitted on the restarted cluster to prove it schedules fresh work. */
    private static final String BATCH_JOB_CONF = "batch_fake_to_console_minimal_slot.conf";

    /**
     * Fixed slots of the lite worker: two task groups for the streaming job plus batch headroom.
     */
    private static final int WORKER_SLOT_NUM = 6;

    /** Periodic checkpoints that must be durably stored before the cluster is crashed. */
    private static final int MIN_CHECKPOINTS_BEFORE_CRASH = 3;

    /** Terminal state cleanup delay of the cluster, so the CANCELED footprint settles quickly. */
    private static final long STATE_CLEANUP_DELAY_MILLIS = 2000L;

    @Test
    public void testRunningJobAutoResumesFromLastCheckpointAfterFullClusterCrashRestart()
            throws Exception {
        long runId = System.nanoTime();
        String testClusterName = TestUtils.getClusterName("CrashRestartAutoResumeIT_" + runId);
        String namespace = "/tmp/seatunnel/imap-crash-restart-auto-resume-" + runId;

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        HazelcastInstanceImpl restartedMasterNode = null;
        HazelcastInstanceImpl restartedWorkerNode = null;
        SeaTunnelClient firstClient = null;
        SeaTunnelClient restartedClient = null;
        DeployMode previousDeployMode = Common.getDeployMode();
        SeaTunnelConfig firstNodeConfig;
        SeaTunnelConfig restartedNodeConfig;

        try {
            AutoResumeProbe.remove(PROBE_KEY);
            // Phase 0: first incarnation - master plus fixed-slot lite worker with IMap
            // persistence. Both roles start from the same unique map-store namespace.
            firstNodeConfig = nodeConfig(testClusterName, namespace, false);
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(firstNodeConfig);
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            nodeConfig(testClusterName, namespace, true));

            HazelcastInstanceImpl finalMasterNode = masterNode;
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, finalMasterNode.getCluster().getMembers().size()));
            // The coordinator service becomes active asynchronously after the member joins.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .until(() -> isCoordinatorActive(finalMasterNode));
            CoordinatorService firstCoordinator = coordinatorService(masterNode);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            firstCoordinator
                                                    .getResourceManager()
                                                    .workerCount(Collections.emptyMap()),
                                            "Worker must register on the master"));
            CheckpointStorage checkpointStorage = checkpointStorage(masterNode);

            // Phase 1: submit the streaming job and let it build a checkpoint history.
            Common.setDeployMode(DeployMode.CLUSTER);
            firstClient = new SeaTunnelClient(clientConfig(testClusterName));
            ClientJobProxy firstProxy =
                    submitJob(firstClient, firstNodeConfig, JOB_CONF, "auto-resume");
            long jobId = firstProxy.getJobId();
            log.info("Submitted crash-restart candidate job {}", jobId);

            Set<Long> preCrashCheckpointIds = new HashSet<>();
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, firstProxy.getJobStatus());
                                Assertions.assertTrue(
                                        checkpointIds(checkpointStorage, jobId).size()
                                                >= MIN_CHECKPOINTS_BEFORE_CRASH,
                                        "Waiting for the pre-crash checkpoint history");
                            });
            preCrashCheckpointIds.addAll(checkpointIds(checkpointStorage, jobId));
            AutoResumeProbe.Recorder recorder = AutoResumeProbe.recorder(PROBE_KEY);
            List<AutoResumeProbe.OpenRecord> preCrashOpens = recorder.opens();
            Assertions.assertEquals(
                    1,
                    preCrashOpens.size(),
                    "The first deployment must create exactly one fresh writer");
            Assertions.assertEquals(
                    -1L,
                    preCrashOpens.get(0).getRestoredCheckpointId(),
                    "The first deployment must not be a restored writer");

            IMap<Object, Object> runningJobStateIMap =
                    masterNode.getMap(Constant.IMAP_RUNNING_JOB_STATE);
            Assertions.assertEquals(JobStatus.RUNNING, runningJobStateIMap.get(jobId));
            Assertions.assertNotNull(
                    firstCoordinator.getJobMaster(jobId),
                    "The job must have a live JobMaster before the crash");
            log.info("Pre-crash footprint: {} stored checkpoints", preCrashCheckpointIds.size());

            // Phase 2: full crash. The master is killed first (so nothing can fail the tasks),
            // then the worker, while the job is still RUNNING: no cancellation and no terminal
            // state transition ever runs, which is exactly the dirty footprint a crash leaves.
            log.info("Crashing the whole cluster while job {} is RUNNING", jobId);
            // terminate() skips the graceful member leave, matching what a process kill does to
            // the cluster: no partition handover, no coordinator shutdown handshake.
            masterNode.getLifecycleService().terminate();
            workerNode.getLifecycleService().terminate();

            // The storage of the dead incarnation is final now, so the restore point is read
            // after the crash: the periodic checkpoints kept completing between the last live
            // read and the kill, and the engine will resume from whatever is durable on disk.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Set<Long> finalIds = checkpointIds(checkpointStorage, jobId);
                                Assertions.assertFalse(
                                        finalIds.isEmpty(),
                                        "Crash footprint must keep readable checkpoints");
                                Assertions.assertTrue(
                                        finalIds.containsAll(preCrashCheckpointIds),
                                        "Every pre-crash checkpoint must still be readable");
                            });
            Set<Long> crashCheckpointIds = checkpointIds(checkpointStorage, jobId);
            Assertions.assertFalse(
                    crashCheckpointIds.isEmpty(), "Crash footprint must keep readable checkpoints");
            Assertions.assertTrue(
                    crashCheckpointIds.containsAll(preCrashCheckpointIds),
                    "Every pre-crash checkpoint must still be readable");
            long restorePointId = Collections.max(crashCheckpointIds);
            AutoResumeProbe.SnapshotRecord restorePointSnapshot = recorder.snapshot(restorePointId);
            Assertions.assertNotNull(
                    restorePointSnapshot,
                    "The restore point checkpoint must have a writer snapshot");
            long restorePointRows = restorePointSnapshot.getRows();
            Assertions.assertTrue(
                    restorePointRows > 0, "The restore point must carry consumed rows");
            log.info(
                    "Crash footprint: checkpoints={}, restorePoint=({}, {} rows)",
                    crashCheckpointIds.size(),
                    restorePointId,
                    restorePointRows);

            // Phase 3: second incarnation on the same namespace and cluster name. No client
            // resubmits anything; the restarted master must resume the dirty RUNNING job by
            // itself.
            restartedNodeConfig = nodeConfig(testClusterName, namespace, false);
            restartedMasterNode =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(restartedNodeConfig);
            restartedWorkerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            nodeConfig(testClusterName, namespace, true));

            HazelcastInstanceImpl finalRestartedMasterNode = restartedMasterNode;
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            finalRestartedMasterNode
                                                    .getCluster()
                                                    .getMembers()
                                                    .size()));
            // The coordinator service becomes active asynchronously after the member joins.
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .until(() -> isCoordinatorActive(finalRestartedMasterNode));
            CoordinatorService restartedCoordinator = coordinatorService(restartedMasterNode);
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            1,
                                            restartedCoordinator
                                                    .getResourceManager()
                                                    .workerCount(Collections.emptyMap()),
                                            "Replacement worker must register on the restarted"
                                                    + " master"));

            IMap<Object, Object> restartedJobStateIMap =
                    restartedMasterNode.getMap(Constant.IMAP_RUNNING_JOB_STATE);
            restartedClient = new SeaTunnelClient(clientConfig(testClusterName));
            ClientJobProxy restartedProxy = restartedClient.createJobClient().getJobProxy(jobId);

            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        recorder.opens().size() >= 2,
                                        "The restarted cluster must deploy a restored writer for"
                                                + " the dirty RUNNING job (opens: "
                                                + recorder.opens()
                                                + ")");
                            });
            // The stale persisted state also reports RUNNING, so the status assertions only
            // become meaningful once the restored writer has actually been deployed.
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    restartedProxy.getJobStatus(),
                    "The restarted cluster must auto-resume the dirty RUNNING job");
            Assertions.assertEquals(JobStatus.RUNNING, restartedJobStateIMap.get(jobId));
            Assertions.assertNotNull(
                    restartedCoordinator.getJobMaster(jobId),
                    "The restarted master must own a JobMaster for the resumed job");

            // Phase 4: the resumed attempt must continue from the stored checkpoint, not restart.
            List<AutoResumeProbe.OpenRecord> postCrashOpens = recorder.opens();
            Assertions.assertEquals(
                    2,
                    postCrashOpens.size(),
                    "Exactly one writer generation must exist after the restart: "
                            + postCrashOpens);
            AutoResumeProbe.OpenRecord restoredOpen = postCrashOpens.get(1);
            Assertions.assertEquals(
                    restorePointId,
                    restoredOpen.getRestoredCheckpointId(),
                    "The restored writer must be handed the restore point checkpoint id");
            Assertions.assertEquals(
                    restorePointRows,
                    restoredOpen.getRestoredRows(),
                    "The restored writer must be handed the row counter of the stored checkpoint");

            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Set<Long> currentIds = checkpointIds(checkpointStorage, jobId);
                                Assertions.assertTrue(
                                        currentIds.stream().anyMatch(id -> id > restorePointId),
                                        "The resumed job must complete a checkpoint with an id above"
                                                + " the restore point");
                                Assertions.assertTrue(
                                        currentIds.contains(restorePointId),
                                        "The restore point must survive in checkpoint storage");
                                Assertions.assertFalse(
                                        recorder.snapshotsOfGeneration(2).isEmpty(),
                                        "The resumed writer must keep snapshotting");
                            });
            Set<Long> postCrashIds = checkpointIds(checkpointStorage, jobId);
            for (long id : postCrashIds) {
                Assertions.assertTrue(
                        id > restorePointId || preCrashCheckpointIds.contains(id),
                        "Checkpoint id " + id + " regressed below the pre-crash history");
            }
            List<AutoResumeProbe.SnapshotRecord> restoredSnapshots =
                    recorder.snapshotsOfGeneration(2);
            for (AutoResumeProbe.SnapshotRecord snapshot : restoredSnapshots) {
                Assertions.assertTrue(
                        snapshot.getRows() >= restorePointRows,
                        "The restored writer must never rewind below the restore point: "
                                + snapshot);
            }
            // The resumed pipeline must keep consuming rows above the restore point; the first
            // snapshot can still carry the restored counter, so this is awaited, not sampled.
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            recorder.currentRows() > restorePointRows,
                                            "The resumed pipeline must keep consuming rows above"
                                                    + " the restore point (currentRows="
                                                    + recorder.currentRows()
                                                    + ")"));

            // Phase 5: stability window - one generation, RUNNING, no id regression.
            Set<Long> knownIds = new HashSet<>(postCrashIds);
            Awaitility.await()
                    .during(5, TimeUnit.SECONDS)
                    .atMost(20, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(2, recorder.opens().size());
                                Assertions.assertEquals(
                                        JobStatus.RUNNING, restartedProxy.getJobStatus());
                                Set<Long> ids = checkpointIds(checkpointStorage, jobId);
                                Assertions.assertTrue(ids.containsAll(knownIds));
                                Assertions.assertTrue(
                                        ids.stream()
                                                .filter(id -> !knownIds.contains(id))
                                                .allMatch(id -> id > restorePointId),
                                        "Only checkpoints above the restore point may be added");
                            });

            // Phase 6: the resumed job must still end its lifecycle cleanly.
            restartedProxy.cancelJob();
            Awaitility.await()
                    .atMost(60, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED, restartedProxy.getJobStatus()));
            IMap<Long, JobHistoryService.JobState> finishedJobStateIMap =
                    restartedMasterNode.getMap(Constant.IMAP_FINISHED_JOB_STATE);
            IMap<Long, JobInfo> runningJobInfoIMap =
                    restartedMasterNode.getMap(Constant.IMAP_RUNNING_JOB_INFO);
            Awaitility.await()
                    .atMost(30, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertNull(
                                        restartedJobStateIMap.get(jobId),
                                        "Terminal cleanup must remove the job state key");
                                Assertions.assertNull(
                                        runningJobInfoIMap.get(jobId),
                                        "Terminal cleanup must remove the job info entry");
                                JobHistoryService.JobState history =
                                        finishedJobStateIMap.get(jobId);
                                Assertions.assertNotNull(history, "Canceled history must exist");
                                Assertions.assertEquals(JobStatus.CANCELED, history.getJobStatus());
                            });

            // Phase 7: the restarted cluster must admit and finish fresh work on the freed slots.
            ClientJobProxy batchProxy =
                    submitJob(
                            restartedClient,
                            restartedNodeConfig,
                            BATCH_JOB_CONF,
                            "after-crash-batch");
            CompletableFuture<JobResult> batchResult =
                    CompletableFuture.supplyAsync(batchProxy::waitForJobCompleteV2);
            Awaitility.await()
                    .atMost(120, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(
                                        batchResult.isDone(), "The batch job must finish");
                                JobResult batchJobResult;
                                try {
                                    batchJobResult = batchResult.get(1, TimeUnit.SECONDS);
                                } catch (Exception e) {
                                    throw new AssertionError(
                                            "The batch job submitted after the restart failed: "
                                                    + e.getMessage(),
                                            e);
                                }
                                Assertions.assertEquals(
                                        JobStatus.FINISHED, batchJobResult.getStatus());
                            });
        } finally {
            closeQuietly(firstClient);
            closeQuietly(restartedClient);
            shutdownQuietly(workerNode);
            shutdownQuietly(masterNode);
            shutdownQuietly(restartedWorkerNode);
            shutdownQuietly(restartedMasterNode);
            try {
                FileUtils.deleteFile(namespace);
            } catch (Throwable e) {
                log.warn("Failed to delete the test map-store namespace {}", namespace, e);
            }
            AutoResumeProbe.remove(PROBE_KEY);
            Common.setDeployMode(previousDeployMode);
        }
    }

    /**
     * Builds the config of one cluster member. The Hazelcast config is reloaded for every node so
     * the lite-member flag of a previously created worker cannot leak into the next master, while
     * the {@code engine*} map store and the unique namespace stay identical across the restart.
     */
    private static SeaTunnelConfig nodeConfig(
            String testClusterName, String namespace, boolean workerSlots) {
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
                        + "        factory-class-name:"
                        + " org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory\n"
                        + "        properties:\n"
                        + "          type: hdfs\n"
                        + "          namespace: "
                        + namespace
                        + "\n"
                        + "          clusterName: "
                        + testClusterName
                        + "\n"
                        + "          fs.defaultFS: file:///\n"
                        + "  properties:\n"
                        + "    hazelcast.invocation.max.retry.count: 200\n"
                        + "    hazelcast.tcp.join.port.try.count: 30\n"
                        + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                        + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled:"
                        + " true\n"
                        + "    hazelcast.logging.type: log4j2\n"
                        + "    hazelcast.operation.generic.thread.count: 200\n";
        Config hazelcastConfig = Config.loadFromString(yaml);
        hazelcastConfig.setClusterName(testClusterName);

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        // Keep the whole checkpoint history of the test window readable: the assertions compare
        // the pre-crash id set with the post-restart one, so retention must not prune entries
        // inside the lifetime of this test.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setMaxRetainedCheckpoints(100);
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(STATE_CLEANUP_DELAY_MILLIS);
        if (workerSlots) {
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
            seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(WORKER_SLOT_NUM);
        }
        return seaTunnelConfig;
    }

    private static ClientConfig clientConfig(String testClusterName) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return clientConfig;
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            String jobConfigFile,
            String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment jobExecutionEnv =
                engineClient.createExecutionContext(
                        TestUtils.getResource(jobConfigFile), jobConfig, seaTunnelConfig);
        try {
            return jobExecutionEnv.execute();
        } catch (Exception e) {
            throw new RuntimeException("Failed to submit job " + jobName, e);
        }
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static CoordinatorService coordinatorService(HazelcastInstanceImpl masterNode) {
        return seaTunnelServer(masterNode).getCoordinatorService();
    }

    /**
     * Returns true when the node is a running master whose coordinator service finished
     * initialization. Activation happens asynchronously after the member joins, and the coordinator
     * accessor throws a retryable exception while that window is still open, so this predicate
     * collapses every pre-active state to {@code false} for Awaitility polling.
     */
    private static boolean isCoordinatorActive(HazelcastInstanceImpl masterNode) {
        if (masterNode == null || !masterNode.getLifecycleService().isRunning()) {
            return false;
        }
        try {
            return coordinatorService(masterNode).isCoordinatorActive();
        } catch (Exception e) {
            return false;
        }
    }

    private static CheckpointStorage checkpointStorage(HazelcastInstanceImpl masterNode) {
        return seaTunnelServer(masterNode).getCheckpointService().getCheckpointStorage();
    }

    /**
     * Lists the checkpoint ids persisted for a job. Read errors collapse to an empty set so that
     * callers inside Awaitility keep polling instead of aborting on a write racing the read.
     */
    private static Set<Long> checkpointIds(CheckpointStorage storage, long jobId) {
        try {
            return storage.getAllCheckpoints(String.valueOf(jobId)).stream()
                    .map(PipelineState::getCheckpointId)
                    .collect(Collectors.toSet());
        } catch (CheckpointStorageException e) {
            return Collections.emptySet();
        }
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node != null && node.getLifecycleService().isRunning()) {
            try {
                node.shutdown();
            } catch (Throwable e) {
                log.warn("Failed to shut down the test member", e);
            }
        }
    }

    private static void closeQuietly(SeaTunnelClient client) {
        if (client != null) {
            try {
                client.close();
            } catch (Throwable e) {
                log.warn("Failed to close the test client", e);
            }
        }
    }
}
