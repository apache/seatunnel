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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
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
 * from the engine's own checkpoint overview and asserts the observed cadence: the two default jobs
 * must complete at least three checkpoints with gaps close to the cluster interval, the override
 * job must complete six with gaps far below it. It then shuts down the active master and requires
 * the job to keep producing checkpoints at the cluster cadence from the new master, and finally
 * replaces the only worker and requires the job to restore from its latest checkpoint and continue
 * checkpointing at the same cadence. A final cancel plus a same-footprint BATCH probe proves the
 * jobs released their slots.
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

    /** Upper bound to wait for the expected cluster membership. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;

    /** Upper bound for every job-status transition, including a failover or a restore. */
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 180L;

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
            Map<Long, Long> clusterDefaults =
                    awaitCheckpoints(
                            masterNode2,
                            streamingJob.getJobId(),
                            CHECKPOINTS_PER_PHASE,
                            "cluster-default interval");
            assertCadence(
                    new ArrayList<>(clusterDefaults.values()),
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
            Map<Long, Long> jobInterval =
                    awaitCheckpoints(
                            masterNode2,
                            overrideJob.getJobId(),
                            OVERRIDE_CHECKPOINTS,
                            "job-level interval");
            assertCadence(
                    new ArrayList<>(jobInterval.values()),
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
            Map<Long, Long> postOverride =
                    awaitCheckpoints(
                            masterNode2,
                            postOverrideJob.getJobId(),
                            CHECKPOINTS_PER_PHASE,
                            "post-override interval");
            assertCadence(
                    new ArrayList<>(postOverride.values()),
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "post-override interval",
                    false);

            cancelJob(overrideJob);
            overrideJob = null;
            cancelJob(postOverrideJob);
            postOverrideJob = null;

            // Phase 4: the new master must rebuild the same cadence after a master switch.
            long lastBeforeFailover =
                    Collections.max(
                            completedCheckpoints(masterNode2, streamingJob.getJobId()).values());
            log.info(
                    "Shutting down the active master; last completed checkpoint of job {} finished at {}",
                    streamingJob.getJobId(),
                    lastBeforeFailover);
            masterNode1.shutdown();
            masterNode1 = null;
            awaitClusterSize(masterNode2, 2);
            awaitJobStatus(streamingJob, JobStatus.RUNNING);
            List<Long> afterFailover =
                    awaitCheckpointsAfter(
                            masterNode2,
                            streamingJob.getJobId(),
                            lastBeforeFailover,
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
            long lastBeforeWorkerLoss =
                    Collections.max(
                            completedCheckpoints(masterNode2, streamingJob.getJobId()).values());
            log.info(
                    "Shutting down the worker that owns job {}; last completed checkpoint finished at {}",
                    streamingJob.getJobId(),
                    lastBeforeWorkerLoss);
            workerNode.shutdown();
            workerNode = null;
            List<Long> afterRestore =
                    awaitCheckpointsAfter(
                            masterNode2,
                            streamingJob.getJobId(),
                            lastBeforeWorkerLoss,
                            CHECKPOINTS_PER_PHASE,
                            "after worker replacement");
            assertCadence(
                    afterRestore,
                    CLUSTER_CHECKPOINT_INTERVAL_MILLIS,
                    CLUSTER_DEFAULT_MAX_GAP_MILLIS,
                    "after worker replacement",
                    true);
            awaitJobStatus(streamingJob, JobStatus.RUNNING);

            // Phase 6: the long-lived job is still controllable and hands its slots back.
            cancelJob(streamingJob);
            streamingJob = null;

            ClientJobProxy probeJob =
                    submit(
                            engineClient,
                            clientSeaTunnelConfig,
                            BATCH_PROBE_CONF,
                            testCaseName + "-probe");
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    probeJob.waitForJobComplete(),
                    "The probe job must finish, which proves the cancelled jobs released their slots");
        } finally {
            if (streamingJob != null) {
                cancelQuietly(streamingJob);
            }
            if (overrideJob != null) {
                cancelQuietly(overrideJob);
            }
            if (postOverrideJob != null) {
                cancelQuietly(postOverrideJob);
            }
            if (engineClient != null) {
                engineClient.close();
            }
            if (replacementWorkerNode != null) {
                replacementWorkerNode.shutdown();
            }
            if (workerNode != null) {
                workerNode.shutdown();
            }
            if (masterNode2 != null) {
                masterNode2.shutdown();
            }
            if (masterNode1 != null) {
                masterNode1.shutdown();
            }
        }
    }

    private static SeaTunnelConfig newClusterConfig(String clusterName) {
        SeaTunnelConfig config = ConfigProvider.locateAndGetSeaTunnelConfig();
        config.getHazelcastConfig().setClusterName(clusterName);
        config.getEngineConfig().getHttpConfig().setEnabled(false);
        config.getEngineConfig()
                .getCheckpointConfig()
                .setCheckpointInterval(CLUSTER_CHECKPOINT_INTERVAL_MILLIS);
        config.getEngineConfig()
                .getCheckpointConfig()
                .setCheckpointTimeout(CLUSTER_CHECKPOINT_TIMEOUT_MILLIS);
        return config;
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

    private static void cancelJob(ClientJobProxy job) {
        Assertions.assertNotNull(job);
        job.cancelJob();
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        JobStatus.CANCELED,
                                        job.getJobStatus(),
                                        "Waiting for job " + job.getJobId() + " to be cancelled"));
    }

    private static void cancelQuietly(ClientJobProxy job) {
        try {
            job.cancelJob();
        } catch (Throwable e) {
            log.warn("Ignoring the failure to cancel job {} during teardown", job.getJobId(), e);
        }
    }

    private static Map<Long, Long> awaitCheckpoints(
            HazelcastInstanceImpl monitorNode, long jobId, int expectedCheckpoints, String phase)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS;
        Map<Long, Long> completed = new TreeMap<>();
        while (System.currentTimeMillis() < deadline) {
            completed.putAll(completedCheckpoints(monitorNode, jobId));
            if (completed.size() >= expectedCheckpoints) {
                return completed;
            }
            Thread.sleep(200L);
        }
        Assertions.fail(
                String.format(
                        "Job %d completed %d checkpoint(s) during the %s phase, expected at least %d"
                                + " within %d ms (cluster interval is %d ms)",
                        jobId,
                        completed.size(),
                        phase,
                        expectedCheckpoints,
                        CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS,
                        CLUSTER_CHECKPOINT_INTERVAL_MILLIS));
        return completed;
    }

    private static List<Long> awaitCheckpointsAfter(
            HazelcastInstanceImpl monitorNode,
            long jobId,
            long afterExclusive,
            int expectedCheckpoints,
            String phase)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS;
        List<Long> timestamps = Collections.emptyList();
        while (System.currentTimeMillis() < deadline) {
            timestamps =
                    completedCheckpoints(monitorNode, jobId).values().stream()
                            .filter(timestamp -> timestamp > afterExclusive)
                            .sorted()
                            .collect(Collectors.toList());
            if (timestamps.size() >= expectedCheckpoints) {
                return timestamps;
            }
            Thread.sleep(200L);
        }
        Assertions.fail(
                String.format(
                        "Job %d completed %d new checkpoint(s) during the %s phase, expected at least"
                                + " %d after timestamp %d within %d ms",
                        jobId,
                        timestamps.size(),
                        phase,
                        expectedCheckpoints,
                        afterExclusive,
                        CHECKPOINT_ARRIVAL_TIMEOUT_MILLIS));
        return timestamps;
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
            List<Long> completedTimestamps,
            long expectedIntervalMillis,
            long maximumGapMillis,
            String phase,
            boolean skipFirstGap) {
        Assertions.assertTrue(
                completedTimestamps.size() >= CHECKPOINTS_PER_PHASE,
                String.format(
                        "The %s phase needs at least %d completed checkpoints to verify pacing, but"
                                + " only %d were observed",
                        phase, CHECKPOINTS_PER_PHASE, completedTimestamps.size()));
        long minimumGap = expectedIntervalMillis / 2;
        int firstGap = skipFirstGap ? 2 : 1;
        for (int i = firstGap; i < completedTimestamps.size(); i++) {
            long gap = completedTimestamps.get(i) - completedTimestamps.get(i - 1);
            Assertions.assertTrue(
                    gap >= minimumGap,
                    String.format(
                            "The %s phase checkpoint %d completed %d ms after checkpoint %d, which"
                                    + " is faster than the configured interval of %d ms",
                            phase, i, gap, i - 1, expectedIntervalMillis));
            Assertions.assertTrue(
                    gap <= maximumGapMillis,
                    String.format(
                            "The %s phase checkpoint %d completed %d ms after checkpoint %d, which"
                                    + " does not match the configured interval of %d ms",
                            phase, i, gap, i - 1, expectedIntervalMillis));
        }
    }
}
