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
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end guard for the checkpoint scheduling contract between a job and the cluster it is
 * submitted to.
 *
 * <p><b>Contract under test.</b> Checkpoint scheduling is driven by a per-job {@code
 * CheckpointConfig} that {@code JobMaster#createJobCheckpointConfig} derives from the cluster-level
 * {@code seatunnel.engine.checkpoint} block and then overrides with the job's own {@code env}
 * options. A STREAMING job that declares no {@code checkpoint.interval} must therefore checkpoint
 * at the cluster cadence, while a job that does declare one must use its own value; a BATCH job
 * without an interval keeps checkpointing disabled. The derived config is rebuilt by every new
 * master during failover ({@code JobMaster#init} is called again on the new active master), and it
 * is rebuilt per job, so the same three properties must hold after a master switch, after a worker
 * replacement that restores the job from its latest checkpoint, and for the next job submitted on
 * the same cluster.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> None of these values raises an error
 * when it is wrong: a job that silently falls back to the built-in {@code 300000ms} default instead
 * of the configured cluster interval keeps running and keeps reporting itself healthy, it just
 * leaves a five-minute recovery window instead of the configured one. A job that leaks a sibling's
 * shorter interval checkpoints far more often than the operator asked for, and a failover that
 * rebuilds the job with the wrong interval only shows up as a change of recovery granularity after
 * the incident. Every existing engine E2E that asserts checkpoint progress sets the interval in the
 * job's own {@code env}; no test configures the interval on the cluster and leaves the job without
 * one, so the merge path (cluster value as default, job value as override, per-job isolation, and
 * the same merge on a new master) is only exercised by construction.
 *
 * <p><b>How the contract is pinned.</b> The test starts a split cluster (two masters and one
 * worker) whose checkpoint interval is {@code 1200ms} and submits the same streaming pipeline three
 * times: without any checkpoint option, with a job-level {@code checkpoint.interval = 200}, and
 * once more without any option after the override job has ended. It reads the completed checkpoints
 * from the engine's own checkpoint overview and asserts the cadence of their trigger timestamps:
 * the two default jobs must complete at least three checkpoints with gaps close to the cluster
 * interval, the override job must complete six with gaps far below it. It then shuts down the
 * active master and requires the job to keep producing checkpoints at the cluster cadence from the
 * new master, and finally replaces the only worker and requires the job to restore from its latest
 * checkpoint and continue checkpointing at the same cadence. A final cancel plus a same-footprint
 * BATCH probe proves the jobs released their slots.
 */
@Slf4j
public class ClusterCheckpointDefaultsIT {

    /** Streaming fixture that declares no checkpoint option at all. */
    private static final String STREAM_CLUSTER_DEFAULTS_CONF =
            "checkpoint-defaults/stream_fake_to_console_cluster_defaults.conf";

    /** Streaming fixture with a job-level checkpoint interval much shorter than the cluster one. */
    private static final String STREAM_JOB_INTERVAL_CONF =
            "checkpoint-defaults/stream_fake_to_console_job_interval.conf";

    /** BATCH fixture used to prove that the cancelled jobs released their slots. */
    private static final String BATCH_PROBE_CONF =
            "checkpoint-defaults/batch_fake_to_console_probe.conf";

    /** Cluster-level checkpoint interval, configured on every node before startup. */
    private static final long CLUSTER_CHECKPOINT_INTERVAL_MILLIS = 1200L;

    /** Job-level checkpoint interval of the override fixture. */
    private static final long JOB_CHECKPOINT_INTERVAL_MILLIS = 200L;

    /** Cluster-level checkpoint timeout, chosen long enough that no checkpoint can time out. */
    private static final long CLUSTER_CHECKPOINT_TIMEOUT_MILLIS = 60000L;

    private static final long CLUSTER_SCHEMA_CHANGE_TIMEOUT_MILLIS = 90000L;

    /** Upper bound to wait for the expected cluster membership. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;

    /** Upper bound for every job-status transition, including a failover or a restore. */
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;

    /** Deadline of one client control call, so a stuck coordinator cannot hang the fixture. */
    private static final long CONTROL_CALL_TIMEOUT_SECONDS = 60L;

    /** Upper bound for a whole phase of checkpoint arrivals. */
    private static final long CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS = 180000L;

    /**
     * Upper bound for a gap between two cluster-default checkpoints. It is deliberately generous
     * (about four intervals) to absorb a slow checkpoint on a loaded CI machine while still being
     * far below the built-in 300000ms default that a broken fallback would use.
     */
    private static final long CLUSTER_DEFAULT_MAX_GAP_MILLIS = 5000L;

    /** Upper bound for a gap between two checkpoints of the job-level interval override. */
    private static final long JOB_INTERVAL_MAX_GAP_MILLIS = 900L;

    /** Completed checkpoints required per phase to make the cadence assertion meaningful. */
    private static final int CHECKPOINTS_PER_PHASE = 3;

    /** Completed checkpoints required from the job that overrides the cluster interval. */
    private static final int OVERRIDE_CHECKPOINTS = 6;

    @Test
    public void testClusterCheckpointDefaultsAcrossFailoverAndRestore() throws Exception {
        String testCaseName = "testClusterCheckpointDefaultsAcrossFailoverAndRestore";
        String clusterName =
                TestUtils.getClusterName("ClusterCheckpointDefaultsIT_" + testCaseName);

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        HazelcastInstanceImpl replacementWorkerNode = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy streamingJob = null;
        ClientJobProxy overrideJob = null;
        ClientJobProxy postOverrideJob = null;

        try {
            masterNode1 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newClusterConfig(clusterName));
            masterNode2 =
                    SeaTunnelServerStarter.createMasterHazelcastInstance(
                            newClusterConfig(clusterName));
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            newClusterConfig(clusterName));
            awaitClusterSize(masterNode1, 3);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);
            SeaTunnelConfig clientSeaTunnelConfig = newClusterConfig(clusterName);

            // Phase 1: a STREAMING job without a job-level interval must follow the cluster
            // cadence.
            streamingJob =
                    submit(
                            engineClient,
                            clientSeaTunnelConfig,
                            STREAM_CLUSTER_DEFAULTS_CONF,
                            testCaseName + "-cluster-defaults");
            awaitJobStatus(streamingJob, JobStatus.RUNNING);
            List<Long> clusterDefaults =
                    awaitCompletedCheckpointTriggers(
                            masterNode2,
                            streamingJob.getJobId(),
                            CHECKPOINTS_PER_PHASE,
                            "cluster-default interval");
            assertCadence(
                    clusterDefaults,
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "cluster-default interval",
                    false);

            // Phase 2: a job-level interval wins over the cluster value.
            overrideJob =
                    submit(
                            engineClient,
                            clientSeaTunnelConfig,
                            STREAM_JOB_INTERVAL_CONF,
                            testCaseName + "-job-interval");
            awaitJobStatus(overrideJob, JobStatus.RUNNING);
            List<Long> jobInterval =
                    awaitCompletedCheckpointTriggers(
                            masterNode2,
                            overrideJob.getJobId(),
                            OVERRIDE_CHECKPOINTS,
                            "job-level interval");
            assertCadence(
                    jobInterval,
                    JOB_CHECKPOINT_INTERVAL_MILLIS,
                    JOB_INTERVAL_MAX_GAP_MILLIS,
                    "job-level interval",
                    false);

            // Phase 3: the override must not leak into the next job of the same cluster.
            postOverrideJob =
                    submit(
                            engineClient,
                            clientSeaTunnelConfig,
                            STREAM_CLUSTER_DEFAULTS_CONF,
                            testCaseName + "-post-override");
            awaitJobStatus(postOverrideJob, JobStatus.RUNNING);
            List<Long> postOverride =
                    awaitCompletedCheckpointTriggers(
                            masterNode2,
                            postOverrideJob.getJobId(),
                            CHECKPOINTS_PER_PHASE,
                            "post-override interval");
            assertCadence(
                    postOverride,
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "post-override interval",
                    false);

            cancelJob(overrideJob);
            overrideJob = null;
            cancelJob(postOverrideJob);
            postOverrideJob = null;

            // Phase 4: the new master must rebuild the same cadence after a master switch. Verify
            // the live ownership first: if the job master is not on the master that is about to be
            // shut down, this phase would measure an unrelated transition.
            long streamingJobId = streamingJob.getJobId();
            awaitJobMasterOwnedBy(masterNode1, streamingJobId);
            assertCheckpointTimeouts(jobMaster(masterNode1, streamingJobId));
            awaitJobOwnsSlots(workerNode, streamingJobId);
            long failoverBoundaryId = latestCompletedCheckpointId(masterNode2, streamingJobId);
            log.info(
                    "Shutting down the active master; the last completed checkpoint of job {} is id {}",
                    streamingJobId,
                    failoverBoundaryId);
            masterNode1.shutdown();
            masterNode1 = null;
            awaitClusterSize(masterNode2, 2);
            // The surviving master must own the job master again before the new checkpoints are
            // attributed to it. The trigger boundary is captured only after that ownership is
            // confirmed: a boundary taken before the shutdown would still admit a checkpoint that
            // the old master had triggered and that only completed after the switch, so the sample
            // would not be evidence of the new attempt's cadence.
            awaitJobMasterOwnedBy(masterNode2, streamingJobId);
            awaitJobStatus(streamingJob, JobStatus.RUNNING);
            assertCheckpointTimeouts(jobMaster(masterNode2, streamingJobId));
            long failoverTriggerBoundary = System.currentTimeMillis();
            List<Long> afterFailover =
                    awaitCheckpointsTriggeredAfter(
                            masterNode2,
                            streamingJobId,
                            failoverTriggerBoundary,
                            CHECKPOINTS_PER_PHASE,
                            "after master failover");
            assertCadence(
                    afterFailover,
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "after master failover",
                    true);

            // Phase 5: a worker replacement restores the job from its latest checkpoint, and the
            // restored job must keep the cluster cadence rather than fall back to the built-in one.
            replacementWorkerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            newClusterConfig(clusterName));
            awaitClusterSize(masterNode2, 3);
            awaitJobMasterOwnedBy(masterNode2, streamingJobId);
            awaitJobOwnsSlots(workerNode, streamingJobId);
            long workerLossBoundaryId = latestCompletedCheckpointId(masterNode2, streamingJobId);
            int restoreCountBeforeWorkerLoss = pipelineRestoreCount(masterNode2, streamingJobId);
            log.info(
                    "Shutting down the worker that owns job {}; the last completed checkpoint is id {}"
                            + " and the pipeline restore count is {}",
                    streamingJobId,
                    workerLossBoundaryId,
                    restoreCountBeforeWorkerLoss);
            workerNode.shutdown();
            workerNode = null;
            awaitJobStatus(streamingJob, JobStatus.RUNNING);
            // Slot ownership on the replacement worker is granted before the task attempt
            // initializes, so it alone does not show that the pipeline restored from its
            // checkpoint. Require the pipeline restore counter to advance as well, and only then
            // capture the boundary that attributes the counted checkpoints to the restored
            // attempt; a checkpoint triggered before the restore cannot enter the sample set.
            awaitJobOwnsSlots(replacementWorkerNode, streamingJobId);
            awaitPipelineRestoreCountAbove(
                    masterNode2, streamingJobId, restoreCountBeforeWorkerLoss);
            long workerRestoreTriggerBoundary = System.currentTimeMillis();
            List<Long> afterRestore =
                    awaitCheckpointsTriggeredAfter(
                            masterNode2,
                            streamingJobId,
                            workerRestoreTriggerBoundary,
                            CHECKPOINTS_PER_PHASE,
                            "after worker replacement");
            assertCadence(
                    afterRestore,
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "after worker replacement",
                    true);
            awaitJobStatus(streamingJob, JobStatus.RUNNING);

            // Phase 6: the long-lived job is still controllable and hands its slots back. Assert
            // the release of the cancelled job id directly instead of inferring it from a probe.
            cancelJob(streamingJob);
            streamingJob = null;
            awaitNoSlotsOwnedBy(replacementWorkerNode, streamingJobId);

            ClientJobProxy probeJob =
                    submit(
                            engineClient,
                            clientSeaTunnelConfig,
                            BATCH_PROBE_CONF,
                            testCaseName + "-probe");
            long probeJobId = probeJob.getJobId();
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    callWithinDeadline(
                            "wait for probe job " + probeJobId + " to finish",
                            JOB_STATUS_TIMEOUT_SECONDS,
                            probeJob::waitForJobComplete),
                    "The probe job must finish, which proves the cancelled jobs released their slots");
            awaitNoSlotsOwnedBy(replacementWorkerNode, probeJobId);
        } finally {
            final ClientJobProxy streamingJobToCancel = streamingJob;
            quietly(
                    "cancel the streaming job",
                    () -> {
                        if (streamingJobToCancel != null) {
                            cancelQuietly(streamingJobToCancel);
                        }
                    });
            final ClientJobProxy overrideJobToCancel = overrideJob;
            quietly(
                    "cancel the override job",
                    () -> {
                        if (overrideJobToCancel != null) {
                            cancelQuietly(overrideJobToCancel);
                        }
                    });
            final ClientJobProxy postOverrideJobToCancel = postOverrideJob;
            quietly(
                    "cancel the post-override job",
                    () -> {
                        if (postOverrideJobToCancel != null) {
                            cancelQuietly(postOverrideJobToCancel);
                        }
                    });
            final SeaTunnelClient clientToClose = engineClient;
            quietly(
                    "close the client",
                    () -> {
                        if (clientToClose != null) {
                            clientToClose.close();
                        }
                    });
            final HazelcastInstanceImpl replacementWorkerToStop = replacementWorkerNode;
            quietly(
                    "shut down the replacement worker",
                    () -> {
                        if (replacementWorkerToStop != null) {
                            replacementWorkerToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl workerToStop = workerNode;
            quietly(
                    "shut down the worker",
                    () -> {
                        if (workerToStop != null) {
                            workerToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl secondMasterToStop = masterNode2;
            quietly(
                    "shut down the second master",
                    () -> {
                        if (secondMasterToStop != null) {
                            secondMasterToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl firstMasterToStop = masterNode1;
            quietly(
                    "shut down the first master",
                    () -> {
                        if (firstMasterToStop != null) {
                            firstMasterToStop.shutdown();
                        }
                    });
        }
    }

    private static SeaTunnelConfig newClusterConfig(String clusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        CheckpointConfig checkpoint = config.getEngineConfig().getCheckpointConfig();
        checkpoint.setCheckpointInterval(CLUSTER_CHECKPOINT_INTERVAL_MILLIS);
        checkpoint.setCheckpointTimeout(CLUSTER_CHECKPOINT_TIMEOUT_MILLIS);
        checkpoint.setSchemaChangeCheckpointTimeout(CLUSTER_SCHEMA_CHANGE_TIMEOUT_MILLIS);
        return config;
    }

    private static void assertCheckpointTimeouts(JobMaster master) {
        CheckpointConfig checkpoint =
                (CheckpointConfig)
                        ReflectionUtils.getField(master, "jobCheckpointConfig").orElseThrow();
        Assertions.assertEquals(
                CLUSTER_CHECKPOINT_TIMEOUT_MILLIS, checkpoint.getCheckpointTimeout());
        Assertions.assertEquals(
                CLUSTER_SCHEMA_CHANGE_TIMEOUT_MILLIS,
                checkpoint.getSchemaChangeCheckpointTimeout());
    }

    private static ClientJobProxy submit(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            String confFile,
            String jobName)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, seaTunnelConfig);
        return executionEnvironment.execute();
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize,
                                        node.getCluster().getMembers().size(),
                                        "Waiting for the cluster membership to settle"));
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Waiting for job "
                                                + job.getJobId()
                                                + " to reach "
                                                + expectedStatus));
    }

    private static void cancelJob(ClientJobProxy job) throws Exception {
        Assertions.assertNotNull(job);
        cancelWithinDeadline(job);
        awaitJobStatus(job, JobStatus.CANCELED);
    }

    private static void cancelQuietly(ClientJobProxy job) {
        try {
            cancelWithinDeadline(job);
        } catch (Throwable e) {
            log.warn("Ignoring the failure to cancel job {} during teardown", job.getJobId(), e);
        }
    }

    /**
     * Cancels a job on a test-owned daemon executor and waits for the call with a deadline. The
     * client cancel joins a coordinator RPC, so an unanswered request must fail the test instead of
     * hanging the assertions or the teardown that follow.
     */
    private static void cancelWithinDeadline(ClientJobProxy job) throws Exception {
        callWithinDeadline(
                "cancel job " + job.getJobId(),
                CONTROL_CALL_TIMEOUT_SECONDS,
                () -> {
                    job.cancelJob();
                    return null;
                });
    }

    /**
     * Runs a client call on a test-owned daemon executor and returns its value within a deadline.
     */
    private static <T> T callWithinDeadline(String action, long timeoutSeconds, Callable<T> call)
            throws Exception {
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "cluster-checkpoint-defaults-control");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<T> future = executor.submit(call);
            try {
                return future.get(timeoutSeconds, TimeUnit.SECONDS);
            } catch (TimeoutException timeout) {
                future.cancel(true);
                throw new AssertionError(
                        "Timed out after " + timeoutSeconds + " s while trying to " + action,
                        timeout);
            }
        } finally {
            executor.shutdownNow();
        }
    }

    /** Runs one teardown step, so a throwing step cannot skip the remaining resources. */
    private static void quietly(String action, Runnable runnable) {
        try {
            runnable.run();
        } catch (Throwable t) {
            log.warn("Failed to {} during teardown", action, t);
        }
    }

    /** Fails unless the given node currently owns the job master of {@code jobId}. */
    private static void awaitJobMasterOwnedBy(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertNotNull(
                                        jobMaster(node, jobId),
                                        "Waiting for this master to own the job master of job "
                                                + jobId));
    }

    /**
     * Fails unless the job master this node owns has restored its pipeline since {@code
     * restoreCountBefore} was sampled. The counter lives in the in-memory physical plan of the
     * current master, so the read must target the master that owns the job master.
     */
    private static void awaitPipelineRestoreCountAbove(
            HazelcastInstanceImpl master, long jobId, int restoreCountBefore) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            int restoreCount = pipelineRestoreCount(master, jobId);
                            Assertions.assertTrue(
                                    restoreCount > restoreCountBefore,
                                    "Waiting for job "
                                            + jobId
                                            + " to restore its pipeline: the restore count was "
                                            + restoreCountBefore
                                            + " before the worker loss and is "
                                            + restoreCount
                                            + " now");
                        });
    }

    /** Sum of the pipeline restore counters of the job master, or -1 while it is not readable. */
    private static int pipelineRestoreCount(HazelcastInstanceImpl master, long jobId) {
        JobMaster jobMaster = jobMaster(master, jobId);
        if (jobMaster == null || jobMaster.getPhysicalPlan() == null) {
            return -1;
        }
        return jobMaster.getPhysicalPlan().getPipelineList().stream()
                .mapToInt(subPlan -> subPlan.getPipelineRestoreNum())
                .sum();
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl node, long jobId) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CoordinatorService coordinatorService = server.getCoordinatorService();
        return coordinatorService == null ? null : coordinatorService.getJobMaster(jobId);
    }

    private static void awaitJobOwnsSlots(HazelcastInstanceImpl worker, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        ownsSlots(worker, jobId),
                                        "Waiting for the worker to run task slots of job "
                                                + jobId));
    }

    private static void awaitNoSlotsOwnedBy(HazelcastInstanceImpl worker, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        ownsSlots(worker, jobId),
                                        "Job "
                                                + jobId
                                                + " must release all of its slots, but still owns "
                                                + ownedSlotCount(worker, jobId)));
    }

    private static boolean ownsSlots(HazelcastInstanceImpl worker, long jobId) {
        return Arrays.stream(liveWorkerProfile(worker).getAssignedSlots())
                .anyMatch(slot -> slot.getOwnerJobID() == jobId);
    }

    private static long ownedSlotCount(HazelcastInstanceImpl worker, long jobId) {
        return Arrays.stream(liveWorkerProfile(worker).getAssignedSlots())
                .filter(slot -> slot.getOwnerJobID() == jobId)
                .count();
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl worker) {
        SeaTunnelServer server =
                worker.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getSlotService().getWorkerProfile();
    }

    /**
     * Waits for at least {@code expectedCheckpoints} completed checkpoints and returns their
     * trigger timestamps, sorted.
     *
     * <p>A checkpoint only enters the sample once it has completed, so an abandoned attempt cannot
     * satisfy the count, but the timestamp that is measured is the trigger time. Trigger timestamps
     * measure the scheduling cadence itself, unlike completion timestamps, which are stretched by
     * variable checkpoint work and would make the cadence assertion depend on the machine load.
     */
    private static List<Long> awaitCompletedCheckpointTriggers(
            HazelcastInstanceImpl monitorNode, long jobId, int expectedCheckpoints, String phase)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS;
        List<Long> triggerTimestamps = Collections.emptyList();
        while (System.currentTimeMillis() < deadline) {
            triggerTimestamps =
                    completedCheckpointTriggers(monitorNode, jobId).values().stream()
                            .sorted()
                            .collect(Collectors.toList());
            if (triggerTimestamps.size() >= expectedCheckpoints) {
                return triggerTimestamps;
            }
            Thread.sleep(200L);
        }
        Assertions.fail(
                String.format(
                        "Job %d completed %d checkpoint(s) during the %s phase, expected at least %d"
                                + " within %d ms (cluster interval is %d ms)",
                        jobId,
                        triggerTimestamps.size(),
                        phase,
                        expectedCheckpoints,
                        CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS,
                        CLUSTER_CHECKPOINT_INTERVAL_MILLIS));
        return triggerTimestamps;
    }

    /** The newest completed checkpoint id of the job, i.e. the boundary of a topology change. */
    private static long latestCompletedCheckpointId(HazelcastInstanceImpl monitorNode, long jobId) {
        Map<Long, Long> completed = completedCheckpoints(monitorNode, jobId);
        Assertions.assertFalse(
                completed.isEmpty(),
                "Job " + jobId + " must complete a checkpoint before the topology changes");
        return Collections.max(completed.keySet());
    }

    /**
     * Waits for at least {@code expectedCheckpoints} completed checkpoints that were triggered
     * after {@code afterTriggerTimestamp} and returns their trigger timestamps, sorted.
     *
     * <p>The boundary must be sampled after the recovered attempt is confirmed, so every counted
     * checkpoint is attributed to that attempt: a checkpoint that the previous attempt had already
     * triggered cannot satisfy the bound even when it completes afterwards. Trigger timestamps,
     * unlike completion timestamps, measure the scheduling cadence itself and are not stretched by
     * variable checkpoint work.
     */
    private static List<Long> awaitCheckpointsTriggeredAfter(
            HazelcastInstanceImpl monitorNode,
            long jobId,
            long afterTriggerTimestamp,
            int expectedCheckpoints,
            String phase)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS;
        List<Long> triggerTimestamps = Collections.emptyList();
        while (System.currentTimeMillis() < deadline) {
            triggerTimestamps =
                    completedCheckpointTriggers(monitorNode, jobId).values().stream()
                            .filter(triggerTimestamp -> triggerTimestamp > afterTriggerTimestamp)
                            .sorted()
                            .collect(Collectors.toList());
            if (triggerTimestamps.size() >= expectedCheckpoints) {
                return triggerTimestamps;
            }
            Thread.sleep(200L);
        }
        Assertions.fail(
                String.format(
                        "Job %d triggered %d checkpoint(s) during the %s phase, expected at least %d"
                                + " after timestamp %d within %d ms",
                        jobId,
                        triggerTimestamps.size(),
                        phase,
                        expectedCheckpoints,
                        afterTriggerTimestamp,
                        CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS));
        return triggerTimestamps;
    }

    /** Completed checkpoints of the job keyed by checkpoint id, with their trigger timestamps. */
    private static Map<Long, Long> completedCheckpointTriggers(
            HazelcastInstanceImpl monitorNode, long jobId) {
        Map<Long, Long> triggered = new TreeMap<>();
        try {
            CheckpointOverview overview = readCheckpointOverview(monitorNode, jobId);
            if (overview == null) {
                return triggered;
            }
            for (PipelineCheckpointOverview pipeline : overview.getPipelines().values()) {
                addTrigger(pipeline.getLatestCompleted(), triggered);
                for (CheckpointHistoryEntry entry : pipeline.getHistory()) {
                    CheckpointInfo info = entry.getCheckpointInfo();
                    if (info != null && info.getStatus() == CheckpointStatus.COMPLETED) {
                        addTrigger(info, triggered);
                    }
                }
            }
        } catch (Exception e) {
            // The checkpoint overview is served by the active master; during a master switch the
            // request can fail transiently and the next poll retries it.
            log.warn("Could not read the checkpoint overview of job {}: {}", jobId, e.getMessage());
        }
        return triggered;
    }

    private static void addTrigger(CheckpointInfo info, Map<Long, Long> triggered) {
        if (info != null && info.getCompletedTimestamp() != null) {
            triggered.put(info.getCheckpointId(), info.getTriggerTimestamp());
        }
    }

    private static Map<Long, Long> completedCheckpoints(
            HazelcastInstanceImpl monitorNode, long jobId) {
        Map<Long, Long> completed = new TreeMap<>();
        try {
            CheckpointOverview overview = readCheckpointOverview(monitorNode, jobId);
            if (overview == null) {
                return completed;
            }
            for (PipelineCheckpointOverview pipeline : overview.getPipelines().values()) {
                addCompleted(pipeline.getLatestCompleted(), completed);
                for (CheckpointHistoryEntry entry : pipeline.getHistory()) {
                    CheckpointInfo info = entry.getCheckpointInfo();
                    if (info != null && info.getStatus() == CheckpointStatus.COMPLETED) {
                        addCompleted(info, completed);
                    }
                }
            }
        } catch (Exception e) {
            // The checkpoint overview is served by the active master; during a master switch the
            // request can fail transiently and the next poll retries it.
            log.warn("Could not read the checkpoint overview of job {}: {}", jobId, e.getMessage());
        }
        return completed;
    }

    /**
     * Reads the checkpoint overview from the master's {@link CheckpointMonitorService}. The
     * equivalent {@code JobClient#getCheckpointOverview} protocol call currently executes a
     * blocking {@code IMap#get} on a Hazelcast operation thread and fails, so the test reads the
     * same engine-owned overview directly from the test thread. The monitor service is shared by
     * both masters and its state store is a cluster-wide IMap, so any live master can serve the
     * read, including while the active master is switching.
     */
    private static CheckpointOverview readCheckpointOverview(
            HazelcastInstanceImpl monitorNode, long jobId) {
        SeaTunnelServer server =
                monitorNode.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        CheckpointMonitorService monitorService = server.getCheckpointMonitorService();
        return monitorService == null ? null : monitorService.getOverview(jobId).orElse(null);
    }

    private static void addCompleted(CheckpointInfo info, Map<Long, Long> completed) {
        if (info != null && info.getCompletedTimestamp() != null) {
            completed.put(info.getCheckpointId(), info.getCompletedTimestamp());
        }
    }

    /**
     * Asserts that consecutive completed checkpoints are paced by the expected interval. The upper
     * bound is what separates the configured interval from the built-in {@code 300000ms} default,
     * and the lower bound proves that the engine never checkpoints faster than the interval it was
     * given. The first gap is skipped after a disruption, because restarting the job legitimately
     * delays the first checkpoint after the recovery.
     */
    private static void assertCadence(
            List<Long> triggerTimestamps,
            long expectedIntervalMillis,
            long maximumGapMillis,
            String phase,
            boolean skipFirstGap) {
        Assertions.assertTrue(
                triggerTimestamps.size() >= CHECKPOINTS_PER_PHASE,
                String.format(
                        "The %s phase needs at least %d completed checkpoints to verify pacing, but"
                                + " only %d were observed",
                        phase, CHECKPOINTS_PER_PHASE, triggerTimestamps.size()));
        long minimumGap = expectedIntervalMillis / 2;
        int firstGap = skipFirstGap ? 2 : 1;
        for (int i = firstGap; i < triggerTimestamps.size(); i++) {
            long gap = triggerTimestamps.get(i) - triggerTimestamps.get(i - 1);
            Assertions.assertTrue(
                    gap >= minimumGap,
                    String.format(
                            "The %s phase checkpoint %d was triggered %d ms after checkpoint %d,"
                                    + " which is faster than the configured interval of %d ms",
                            phase, i, gap, i - 1, expectedIntervalMillis));
            Assertions.assertTrue(
                    gap <= maximumGapMillis,
                    String.format(
                            "The %s phase checkpoint %d was triggered %d ms after checkpoint %d,"
                                    + " which does not match the configured interval of %d ms",
                            phase, i, gap, i - 1, expectedIntervalMillis));
        }
    }
}
