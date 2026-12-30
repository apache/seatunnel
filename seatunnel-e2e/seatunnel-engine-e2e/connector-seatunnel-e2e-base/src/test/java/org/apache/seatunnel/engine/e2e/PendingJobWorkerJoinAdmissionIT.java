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
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.YamlSeaTunnelConfigBuilder;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * End-to-end regression coverage for a job that is submitted before the cluster has any worker and
 * therefore has no slot to run on yet.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Cluster bootstrap is not atomic: in
 * the usual deployment the master becomes active first and a job can arrive (CLI, REST, another
 * orchestrator) while the first worker is still starting. Such a submission must be accepted and
 * queued: {@code CoordinatorService#submitJob} creates the {@link JobMaster}, persists the job and
 * puts it into the pending queue, and only the pending-job scheduler decides when it may run. The
 * scheduler peeks the queue head and asks {@code JobMaster#preApplyResources()} whether the slots
 * exist, under {@link ScheduleStrategy#WAIT} it re-evaluates on its polling loop instead of failing
 * the job, and when capacity appears it runs the <em>same</em> {@code JobMaster} instance. Each of
 * those steps is a contract with a silent, user-visible failure mode: if a submission into an
 * empty-of-workers cluster is rejected or failed instead of queued, a rolling start cannot be
 * scripted; if the re-evaluation only reacts to job events (start, finish, cancel, failover) and
 * not to capacity that appears while the job already waits, the job stays {@code PENDING} forever
 * without any error; and if admission rebuilt the {@code JobMaster} instead of reusing it, the
 * plan/checkpoint state prepared at submission would be discarded. None of these failures raise an
 * exception - the job simply never runs - so only an end-to-end assertion on the state transition
 * can catch them.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code PendingJobsRestIT} submits against
 * a single node that owns slots from the start and asserts the REST view of the queue; {@code
 * SplitClusterPendingJobLifecycleFailoverIT} queues jobs behind a holder that occupies existing
 * capacity, then drives master failover. The cluster tests ({@code ClusterIT}, {@code
 * JobExecutionIT}, the checkpoint/savepoint tests) always await a complete master/worker cluster
 * before submitting. No test submits a job while {@code ResourceManager#workerCount} is zero and
 * then proves the job is admitted by worker registration alone, so the "queued job waits for the
 * first worker" path is only exercised by construction, never asserted.
 *
 * <p><b>How the contract is pinned.</b> The test starts a master-only cluster whose workers own a
 * two-slot fixed budget, submits a streaming job with {@code parallelism} = 1 - one source
 * enumerator coordinator task group plus one data task group, i.e. the whole slot budget of the
 * worker that joins later. It observes that the job is queued (client status {@code PENDING},
 * present in the coordinator's pending queue, job master allocated) and stays queued for a bounded
 * window while no worker exists, then starts the worker and requires that the job becomes {@code
 * RUNNING}, that it is the same {@link JobMaster} instance created at submission, that it leaves
 * the pending queue, and that periodic checkpoints start - all without resubmitting the job.
 * Finally it cancels the job, requires the terminal cleanup to remove the job master, and submits a
 * second identical job to prove that the slot budget consumed by the admitted job was released
 * again.
 */
@Slf4j
public class PendingJobWorkerJoinAdmissionIT {

    /**
     * Two-slot streaming fixture: FakeSource -> Console with {@code parallelism} = 1, i.e. one
     * source enumerator coordinator task group plus one data task group, checkpointing every
     * second.
     */
    private static final String CONF_FILE = "stream_fake_to_console_pending_worker_join.conf";

    /** Upper bound to wait for the cluster to reach an expected member/worker count. */
    private static final long CLUSTER_FORMATION_TIMEOUT_SECONDS = 60L;

    /** Upper bound to wait for a submitted or admitted job to reach a given status. */
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;

    /** Upper bound to wait for periodic checkpoints to complete. */
    private static final long CHECKPOINT_TIMEOUT_SECONDS = 180L;

    /** Upper bound to wait for the terminal cleanup of a canceled job. */
    private static final long JOB_CLEANUP_TIMEOUT_SECONDS = 120L;

    /** How long the job must remain queued while the cluster still has no worker. */
    private static final long NO_WORKER_OBSERVATION_MILLIS = 5000L;

    /**
     * Deadline for a single cancellation request. {@code ClientJobProxy#cancelJob} joins a future
     * bound to the master and has no timeout of its own, so a stalled master would otherwise stop
     * the test before the cancel is followed by its bounded status wait.
     */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    /**
     * Deadline for a single job-status read. {@code ClientJobProxy#getJobStatus} invokes the master
     * synchronously, so an unbounded read can stall the queued-window loop past its own deadline
     * and keep the sequence from ever starting the worker.
     */
    private static final long CLIENT_CALL_TIMEOUT_SECONDS = 30L;

    private static HazelcastInstanceImpl startMaster(String testClusterName) throws Exception {
        // Parse WAIT before the launcher assigns the master role.
        SeaTunnelConfig masterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        String yaml = "seatunnel:\n  engine:\n    job-schedule-strategy: WAIT\n";
        new YamlSeaTunnelConfigBuilder(
                        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)))
                .build(masterConfig);
        masterConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(testClusterName));
        masterConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
    }

    @Test
    public void testQueuedJobSurvivesMasterLossBeforeFirstWorkerJoins(@TempDir Path tempDir)
            throws Exception {
        String cluster = "PendingJobFailover_" + System.currentTimeMillis();
        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl standby = null;
        HazelcastInstanceImpl worker = null;
        ExecutorService clientCalls = boundedClientCallExecutor();
        try {
            master = startMaster(cluster);
            awaitActiveCoordinator(master);
            standby = startMaster(cluster);
            awaitClusterSize(master, 2);
            awaitClusterSize(standby, 2);
            Assertions.assertEquals(0, workerCount(master));

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(cluster));
            try (SeaTunnelClient client = new SeaTunnelClient(clientConfig)) {
                ClientJobProxy queued =
                        client.createExecutionContext(
                                        batchJobConfig(tempDir, "queued"),
                                        new JobConfig(),
                                        getSeaTunnelConfig(cluster))
                                .execute();
                long jobId = queued.getJobId();
                awaitJobStatus(clientCalls, queued, JobStatus.PENDING);
                awaitPendingQueueContains(master, jobId);
                assertStaysQueued(
                        clientCalls, master, queued, jobId, awaitJobMaster(master, jobId));

                master.shutdown();
                awaitClusterSize(standby, 1);
                awaitActiveCoordinator(standby);
                // The new coordinator waits for a worker before rebuilding its local queue.
                Assertions.assertEquals(0, workerCount(standby));
                Assertions.assertTrue(
                        standby.getMap(Constant.IMAP_RUNNING_JOB_INFO).containsKey(jobId));

                // The transactional file sink needs a third slot for its committer.
                SeaTunnelConfig workerConfig = getSeaTunnelConfig(cluster);
                workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(3);
                worker = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
                awaitClusterSize(standby, 2);
                awaitWorkerCount(standby, 1);
                awaitJobStatus(clientCalls, queued, JobStatus.FINISHED);
                awaitPendingQueueReleased(standby, jobId);
                awaitJobMasterRemoved(standby, jobId);
                assertCommittedRows(tempDir.resolve("queued"));

                // A second job needs all three slots on the same worker.
                ClientJobProxy next =
                        client.createExecutionContext(
                                        batchJobConfig(tempDir, "next"),
                                        new JobConfig(),
                                        getSeaTunnelConfig(cluster))
                                .execute();
                awaitJobStatus(clientCalls, next, JobStatus.FINISHED);
                assertCommittedRows(tempDir.resolve("next"));
            }
        } finally {
            clientCalls.shutdownNow();
            for (HazelcastInstanceImpl member : Arrays.asList(worker, standby, master)) {
                if (member != null && member.getLifecycleService().isRunning()) {
                    member.shutdown();
                }
            }
        }
    }

    private static String batchJobConfig(Path tempDir, String name) throws IOException {
        String conf = tempDir.resolve(name + ".conf").toString();
        TestUtils.createTestConfigFileFromTemplate(
                "batch_fake_to_localfile_pending_worker_join.conf",
                Collections.singletonMap(
                        "output_path", tempDir.resolve(name).toString().replace('\\', '/')),
                conf);
        return conf;
    }

    private static void assertCommittedRows(Path output) throws IOException {
        List<String> rows = new ArrayList<>();
        try (Stream<Path> files = Files.walk(output)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                rows.addAll(Files.readAllLines(file, StandardCharsets.UTF_8));
            }
        }
        Collections.sort(rows);
        Assertions.assertEquals(Arrays.asList("11,red", "23,blue", "47,red"), rows);
    }

    @Test
    public void testQueuedJobIsAdmittedWhenTheFirstWorkerJoins() throws Exception {
        String testClusterName = "PendingJobWorkerJoinAdmissionIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;
        // The cancel and status calls join master-bound futures. Run them on a test-owned daemon
        // executor and await each with a deadline, so a stalled RPC reports its own stage instead
        // of stranding the sequence before the worker starts or before teardown runs.
        ExecutorService clientCalls = boundedClientCallExecutor();
        try {
            masterNode = startMaster(testClusterName);
            awaitClusterSize(masterNode, 1);
            awaitActiveCoordinator(masterNode);
            Assertions.assertEquals(
                    0,
                    workerCount(masterNode),
                    "A master-only cluster must not register any worker slot");

            Common.setDeployMode(DeployMode.CLIENT);
            String confPath = TestUtils.getResource(CONF_FILE);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName("pending-until-worker-joins");

            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            ClientJobProxy queuedProxy =
                    engineClient
                            .createExecutionContext(
                                    confPath, jobConfig, getSeaTunnelConfig(testClusterName))
                            .execute();
            long jobId = queuedProxy.getJobId();

            // Submission must succeed and queue the job even though no worker can provide a slot.
            awaitJobStatus(clientCalls, queuedProxy, JobStatus.PENDING);
            JobMaster queuedJobMaster = awaitJobMaster(masterNode, jobId);
            awaitPendingQueueContains(masterNode, jobId);
            log.warn("Job {} is queued while the cluster has no worker", jobId);

            // The job must keep waiting, unchanged, while the cluster cannot place it: no state
            // transition, no replacement of the job master, no failure.
            assertStaysQueued(clientCalls, masterNode, queuedProxy, jobId, queuedJobMaster);

            // The first worker registering is the only event that makes capacity available.
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkerCount(masterNode, 1);

            awaitJobStatus(clientCalls, queuedProxy, JobStatus.RUNNING);
            Assertions.assertSame(
                    queuedJobMaster,
                    getJobMaster(masterNode, jobId),
                    "The job admitted from the pending queue must run on the JobMaster created at"
                            + " submission");
            awaitPendingQueueReleased(masterNode, jobId);
            // Admission has to start the checkpoint scheduling on the same job, not only the tasks.
            awaitCompletedCheckpointAbove(masterNode, jobId, 0L);
            log.warn("Job {} was admitted after the first worker joined", jobId);

            // The admitted job must be a fully operable job: cancel it and wait for the terminal
            // cleanup that removes its job master.
            cancelJobWithinDeadline(clientCalls, queuedProxy);
            awaitJobStatus(clientCalls, queuedProxy, JobStatus.CANCELED);
            awaitJobMasterRemoved(masterNode, jobId);

            // The worker's whole slot budget must be usable again: a second identical job has to
            // run immediately, without another worker registration or a second capacity event.
            JobConfig nextJobConfig = new JobConfig();
            nextJobConfig.setName("after-pending-admission");
            ClientJobProxy nextProxy =
                    engineClient
                            .createExecutionContext(
                                    confPath, nextJobConfig, getSeaTunnelConfig(testClusterName))
                            .execute();
            awaitJobStatus(clientCalls, nextProxy, JobStatus.RUNNING);
            cancelJobWithinDeadline(clientCalls, nextProxy);
            awaitJobStatus(clientCalls, nextProxy, JobStatus.CANCELED);
        } finally {
            // Nested finally blocks keep a throwing close from skipping the remaining owned
            // members, so a failed admission assertion still tears the whole fixture down.
            try {
                if (engineClient != null) {
                    engineClient.close();
                }
            } finally {
                try {
                    if (workerNode != null) {
                        workerNode.shutdown();
                    }
                } finally {
                    try {
                        if (masterNode != null) {
                            masterNode.shutdown();
                        }
                    } finally {
                        clientCalls.shutdownNow();
                    }
                }
            }
        }
    }

    /**
     * Asserts that the queued job stays queued and untouched for a bounded observation window.
     *
     * <p>This runs while the cluster has no worker at all, so any transition out of {@code PENDING}
     * would mean the engine either failed the job for the missing capacity or claimed to run it
     * without a slot.
     *
     * <p>Every status read is bounded, so a stalled master fails this stage instead of consuming
     * the observation window and preventing the worker from ever being started.
     *
     * @param clientCalls executor used to bound the master-bound client calls
     * @param masterNode master node of the cluster
     * @param queuedProxy client handle of the queued job
     * @param jobId id of the queued job
     * @param queuedJobMaster job master allocated at submission
     * @throws Exception when a bounded client call fails or the observation window is interrupted
     */
    private static void assertStaysQueued(
            ExecutorService clientCalls,
            HazelcastInstanceImpl masterNode,
            ClientJobProxy queuedProxy,
            long jobId,
            JobMaster queuedJobMaster)
            throws Exception {
        long deadline = System.currentTimeMillis() + NO_WORKER_OBSERVATION_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            Assertions.assertEquals(
                    JobStatus.PENDING,
                    jobStatusWithinDeadline(clientCalls, queuedProxy),
                    "A job submitted without any worker must stay queued instead of running or"
                            + " failing");
            Assertions.assertSame(
                    queuedJobMaster,
                    getJobMaster(masterNode, jobId),
                    "Waiting for capacity must not replace the job master created at submission");
            Assertions.assertTrue(
                    pendingQueueContains(masterNode, jobId),
                    "The queued job must stay in the pending queue while the cluster has no worker");
            Thread.sleep(200L);
        }
    }

    private static void awaitJobStatus(
            ExecutorService clientCalls, ClientJobProxy jobProxy, JobStatus expected) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected,
                                        jobStatusWithinDeadline(clientCalls, jobProxy),
                                        "Waiting for job status " + expected));
    }

    /** Reads the job status with a deadline, so a lost master cannot block the polling thread. */
    private static JobStatus jobStatusWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy jobProxy) throws Exception {
        return callWithinDeadline(
                clientCalls,
                "status of job " + jobProxy.getJobId(),
                CLIENT_CALL_TIMEOUT_SECONDS,
                jobProxy::getJobStatus);
    }

    /**
     * Cancels the job and requires the request itself to be served within {@link
     * #CANCEL_TIMEOUT_SECONDS}. {@code ClientJobProxy#cancelJob} joins the cancellation response
     * future inside the call, so waiting on it directly would skip the bounded status wait that
     * follows and keep the terminal cleanup unreachable.
     */
    private static void cancelJobWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy jobProxy) throws Exception {
        callWithinDeadline(
                clientCalls,
                "cancellation request of job " + jobProxy.getJobId(),
                CANCEL_TIMEOUT_SECONDS,
                () -> {
                    jobProxy.cancelJob();
                    return null;
                });
    }

    private static void awaitCompletedCheckpointAbove(
            HazelcastInstanceImpl masterNode, long jobId, long minimumExclusive) {
        Awaitility.await()
                .atMost(CHECKPOINT_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        latestCompletedCheckpointId(masterNode, jobId)
                                                > minimumExclusive,
                                        "Waiting for a completed checkpoint above "
                                                + minimumExclusive
                                                + ", latest is "
                                                + latestCompletedCheckpointId(masterNode, jobId)));
    }

    private static void awaitPendingQueueContains(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        pendingQueueContains(masterNode, jobId),
                                        "The submitted job must be visible in the pending queue"));
    }

    private static void awaitPendingQueueReleased(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertFalse(
                                        pendingQueueContains(masterNode, jobId),
                                        "An admitted job must be removed from the pending queue"));
    }

    private static void awaitJobMasterRemoved(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(JOB_CLEANUP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getJobMaster(masterNode, jobId),
                                        "The canceled job's master must be cleaned up"));
    }

    private static JobMaster awaitJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(() -> getJobMaster(masterNode, jobId) != null);
        JobMaster jobMaster = getJobMaster(masterNode, jobId);
        Assertions.assertNotNull(jobMaster, "The job master is not available yet");
        return jobMaster;
    }

    private static boolean pendingQueueContains(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        return server.getCoordinatorService() != null
                && server.getCoordinatorService().getPendingJobQueue().contains(jobId);
    }

    private static long latestCompletedCheckpointId(HazelcastInstanceImpl masterNode, long jobId) {
        CheckpointOverview overview = checkpointOverview(masterNode, jobId);
        if (overview == null) {
            return -1L;
        }
        return overview.getPipelines().values().stream()
                .map(PipelineCheckpointOverview::getLatestCompleted)
                .filter(info -> info != null)
                .mapToLong(CheckpointInfo::getCheckpointId)
                .max()
                .orElse(-1L);
    }

    private static CheckpointOverview checkpointOverview(
            HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        if (server.getEngineContext() == null) {
            return null;
        }
        return server.getEngineContext()
                .getStateStores()
                .auxiliary()
                .checkpointOverviewStateStore()
                .get(jobId);
    }

    private static JobMaster getJobMaster(HazelcastInstanceImpl masterNode, long jobId) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        return server.getCoordinatorService() == null
                ? null
                : server.getCoordinatorService().getJobMaster(jobId);
    }

    private static int workerCount(HazelcastInstanceImpl masterNode) {
        SeaTunnelServer server = seaTunnelServer(masterNode);
        return server.getCoordinatorService()
                .getResourceManager()
                .workerCount(Collections.emptyMap());
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expected) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expected, node.getCluster().getMembers().size()));
    }

    private static void awaitWorkerCount(HazelcastInstanceImpl masterNode, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertNotNull(
                                    seaTunnelServer(masterNode).getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    workerCount(masterNode),
                                    "Waiting for every worker to register its slots");
                        });
    }

    private static void awaitActiveCoordinator(HazelcastInstanceImpl masterNode) {
        Awaitility.await()
                .atMost(CLUSTER_FORMATION_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        seaTunnelServer(masterNode).isCoordinatorActive(),
                                        "The master node must activate its coordinator service"));
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Creates the daemon executor used to bound master-bound client calls. Daemon threads cannot
     * keep the JVM alive if an invocation ignores interruption, and the test's finally block calls
     * {@link ExecutorService#shutdownNow()} so the pool is always released.
     */
    private static ExecutorService boundedClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(runnable, "PendingJobWorkerJoinAdmissionIT-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Runs one client RPC on the bounded executor and fails once {@code timeoutSeconds} elapse.
     * {@code ClientJobProxy#cancelJob} joins a master-bound future and {@code getJobStatus} invokes
     * the master synchronously, so neither returns on its own when the master is gone. Turning that
     * into a bounded, self-describing failure keeps the test from hanging, and the abandoned call
     * is interrupted so the test-owned thread cannot leak.
     */
    private static <T> T callWithinDeadline(
            ExecutorService executor, String description, long timeoutSeconds, Callable<T> call)
            throws Exception {
        Future<T> future = executor.submit(call);
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "Timed out after " + timeoutSeconds + "s waiting for " + description, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw new IllegalStateException(description + " failed", cause);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for " + description, e);
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // Two fixed slots per worker keep the admission condition unambiguous: a parallelism-1
        // pipeline owns one coordinator task group and one data task group, so the job needs
        // exactly the whole capacity of the single worker that joins later.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        return seaTunnelConfig;
    }
}
