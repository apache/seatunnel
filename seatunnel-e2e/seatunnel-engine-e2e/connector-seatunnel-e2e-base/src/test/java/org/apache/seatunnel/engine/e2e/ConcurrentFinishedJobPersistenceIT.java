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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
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
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobHistoryService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * End-to-end guard for the persistence of concurrently written finished-job history.
 *
 * <p><b>The contract.</b> When several batch jobs reach a terminal state at the same time, the
 * engine writes their state, metrics and DAG into three cluster-wide IMaps. With the file map-store
 * enabled, those acknowledged writes must survive a full cluster shutdown and restart. A job that
 * was reported as {@code FINISHED} before the restart must still be {@code FINISHED} afterwards,
 * with the same name, submit/finish timestamps and readable metrics and DAG, rather than silently
 * disappearing from job history.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Hazelcast invokes the map store from
 * multiple partition threads concurrently whenever a completed-job cohort writes its history. The
 * file IMap storage publishes those writes through a bounded WAL ring buffer. A single producer
 * cursor shared by concurrent writers can acknowledge a put while one of the two competing events
 * is overwritten. The loss is invisible before a restart: the maps still contain the entries in
 * memory. Only closing every member and reloading the map store reveals that some finished jobs
 * vanished, so an ordinary in-process job-status test cannot catch it.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * ClusterFaultToleranceIT#testFinishedJobKeepsExpirationTimeAfterAllNodeDown} restarts one finished
 * job to check its TTL, and {@code ClusterFaultToleranceIT#testStreamJobRestoreInAllNodeDown}
 * restores a live streaming job. Neither writes a concurrent cohort of terminal histories. {@code
 * FinishedJobHistoryRetentionIT} exercises in-memory expiry, not a restart. The existing {@code
 * WALDisruptorTest} proves the lower-level ring buffer accepts concurrent publishers but never goes
 * through Hazelcast, the engine's file map store or a cluster restart.
 *
 * <p><b>Determinism.</b> Eight independent clients submit a fixed cohort of short batch jobs in
 * parallel. No assertions depend on job ordering. Every job is awaited to {@code FINISHED}; all
 * three history maps are read before shutdown to capture the exact expected records, then the
 * member is shut down and restarted against the same uniquely named file storage directory. The
 * restarted member must serve every previously captured record.
 */
@Slf4j
public class ConcurrentFinishedJobPersistenceIT {

    /**
     * A deliberately minimal batch fixture. Its only purpose is to produce finished-job history; no
     * connector, transform or SQL semantics are asserted.
     */
    private static final String JOB_CONF = "batch_fake_to_console_minimal_slot.conf";

    private static final int WRITER_THREADS = 8;
    private static final int JOBS_PER_THREAD = 6;
    private static final int JOB_COUNT = WRITER_THREADS * JOBS_PER_THREAD;

    private static final int HAZELCAST_PORT_COUNT = 100;
    private static final int HISTORY_RETENTION_MINUTES = 30;
    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long SUBMISSION_TIMEOUT_SECONDS = 90L;
    private static final long JOB_TIMEOUT_SECONDS = 180L;
    private static final long HISTORY_TIMEOUT_SECONDS = 120L;

    @Test
    public void testConcurrentFinishedJobHistorySurvivesFullClusterRestart() throws Exception {
        long runId = System.nanoTime();
        String namespace = "/tmp/seatunnel/imap-concurrent-finished-jobs-" + runId;
        String clusterName =
                TestUtils.getClusterName("ConcurrentFinishedJobPersistenceIT_" + runId);
        int hazelcastPort = TestUtils.getAvailablePort(HAZELCAST_PORT_COUNT);
        SeaTunnelConfig config = buildSeaTunnelConfig(clusterName, hazelcastPort, namespace);

        DeployMode previousDeployMode = Common.getDeployMode();
        HazelcastInstanceImpl node = null;
        List<SeaTunnelClient> clients = new ArrayList<>();
        ExecutorService jobExecutor = null;

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            awaitCoordinatorActive(node);

            Common.setDeployMode(DeployMode.CLIENT);
            for (int writer = 0; writer < WRITER_THREADS; writer++) {
                clients.add(
                        new SeaTunnelClient(
                                clientConfig(
                                        clusterName,
                                        node.getCluster().getLocalMember().getAddress())));
            }

            jobExecutor = Executors.newFixedThreadPool(WRITER_THREADS);
            CountDownLatch startSubmitting = new CountDownLatch(1);
            List<Future<List<ClientJobProxy>>> submissionFutures = new ArrayList<>();
            for (int writer = 0; writer < WRITER_THREADS; writer++) {
                final int writerIndex = writer;
                final SeaTunnelClient client = clients.get(writer);
                submissionFutures.add(
                        jobExecutor.submit(
                                () -> {
                                    startSubmitting.await();
                                    List<ClientJobProxy> submitted = new ArrayList<>();
                                    for (int i = 0; i < JOBS_PER_THREAD; i++) {
                                        int jobIndex = writerIndex * JOBS_PER_THREAD + i;
                                        submitted.add(
                                                submitBatchJob(
                                                        client,
                                                        config,
                                                        "concurrent_finished_job_" + jobIndex));
                                    }
                                    return submitted;
                                }));
            }
            startSubmitting.countDown();

            List<ClientJobProxy> jobs = new ArrayList<>();
            Map<Long, String> expectedJobNames = new LinkedHashMap<>();
            for (int writer = 0; writer < submissionFutures.size(); writer++) {
                List<ClientJobProxy> submitted =
                        submissionFutures
                                .get(writer)
                                .get(SUBMISSION_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                for (int i = 0; i < submitted.size(); i++) {
                    ClientJobProxy job = submitted.get(i);
                    String jobName = "concurrent_finished_job_" + (writer * JOBS_PER_THREAD + i);
                    Assertions.assertNull(
                            expectedJobNames.put(job.getJobId(), jobName),
                            "job ids must be unique across concurrent clients");
                    jobs.add(job);
                }
            }
            Assertions.assertEquals(
                    JOB_COUNT,
                    jobs.size(),
                    "the whole concurrent job cohort must have been submitted");

            waitForAllJobsToFinish(jobExecutor, jobs);
            jobExecutor.shutdownNow();
            jobExecutor = null;

            IMap<Long, JobHistoryService.JobState> finishedJobStateImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_STATE);
            IMap<Long, JobMetrics> finishedJobMetricsImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_METRICS);
            IMap<Long, JobDAGInfo> finishedJobDagInfoImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO);

            Map<Long, JobHistoryService.JobState> expectedStates = new LinkedHashMap<>();
            awaitAllHistoryPresent(
                    finishedJobStateImap,
                    finishedJobMetricsImap,
                    finishedJobDagInfoImap,
                    expectedJobNames.keySet());
            for (Long jobId : expectedJobNames.keySet()) {
                JobHistoryService.JobState state = finishedJobStateImap.get(jobId);
                Assertions.assertEquals(
                        JobStatus.FINISHED,
                        state.getJobStatus(),
                        "job " + jobId + " must have finished before the restart");
                Assertions.assertEquals(
                        expectedJobNames.get(jobId),
                        state.getJobName(),
                        "the stored history must belong to the job that was submitted: " + jobId);
                expectedStates.put(jobId, state);
            }
            Assertions.assertEquals(
                    JOB_COUNT,
                    finishedJobMetricsImap.getAll(expectedJobNames.keySet()).size(),
                    "every finished job must have a metrics record before the restart");
            Assertions.assertEquals(
                    JOB_COUNT,
                    finishedJobDagInfoImap.getAll(expectedJobNames.keySet()).size(),
                    "every finished job must have a DAG record before the restart");
            log.warn(
                    "Stored {} concurrently finished job histories before stopping the cluster",
                    JOB_COUNT);

            for (SeaTunnelClient client : clients) {
                client.close();
            }
            clients.clear();
            node.shutdown();
            node = null;

            // Reopen the same single-member cluster against the same file map-store namespace.
            node = SeaTunnelServerStarter.createHazelcastInstance(config);
            awaitCoordinatorActive(node);

            IMap<Long, JobHistoryService.JobState> restartedJobStateImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_STATE);
            IMap<Long, JobMetrics> restartedJobMetricsImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_METRICS);
            IMap<Long, JobDAGInfo> restartedJobDagInfoImap =
                    node.getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO);

            awaitAllHistoryPresent(
                    restartedJobStateImap,
                    restartedJobMetricsImap,
                    restartedJobDagInfoImap,
                    expectedJobNames.keySet());

            for (Long jobId : expectedJobNames.keySet()) {
                JobHistoryService.JobState expected = expectedStates.get(jobId);
                JobHistoryService.JobState restored = restartedJobStateImap.get(jobId);
                Assertions.assertNotNull(
                        restored,
                        "the finished history of job "
                                + jobId
                                + " disappeared after the cluster restart");
                Assertions.assertEquals(
                        JobStatus.FINISHED,
                        restored.getJobStatus(),
                        "the restored state must still report FINISHED for job " + jobId);
                Assertions.assertEquals(
                        expected.getJobName(),
                        restored.getJobName(),
                        "the restored history must belong to the same job: " + jobId);
                Assertions.assertEquals(
                        expected.getSubmitTime(),
                        restored.getSubmitTime(),
                        "the restored submit time must match for job " + jobId);
                Assertions.assertEquals(
                        expected.getFinishTime(),
                        restored.getFinishTime(),
                        "the restored finish time must match for job " + jobId);
                Assertions.assertNotNull(
                        restartedJobMetricsImap.get(jobId),
                        "the finished metrics of job " + jobId + " disappeared after the restart");
                Assertions.assertNotNull(
                        restartedJobDagInfoImap.get(jobId),
                        "the finished DAG of job " + jobId + " disappeared after the restart");
            }

            CoordinatorService restartedCoordinator = coordinatorOf(node);
            for (Long jobId : expectedJobNames.keySet()) {
                Assertions.assertEquals(
                        JobStatus.FINISHED,
                        restartedCoordinator.getJobStatus(jobId),
                        "the restarted master must still know job " + jobId + " as FINISHED");
            }
        } finally {
            for (SeaTunnelClient client : clients) {
                try {
                    client.close();
                } catch (Throwable e) {
                    log.warn("Failed to close the test client", e);
                }
            }
            if (jobExecutor != null) {
                jobExecutor.shutdownNow();
            }
            if (node != null) {
                try {
                    node.shutdown();
                } catch (Throwable e) {
                    log.warn("Failed to shut down the test member", e);
                }
            }
            try {
                FileUtils.deleteFile(namespace);
            } catch (Throwable e) {
                log.warn("Failed to delete the test file map-store namespace {}", namespace, e);
            }
            Common.setDeployMode(previousDeployMode);
        }
    }

    private static SeaTunnelConfig buildSeaTunnelConfig(
            String clusterName, int hazelcastPort, String namespace) {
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
                        + "      port: "
                        + hazelcastPort
                        + "\n"
                        + "  map:\n"
                        + "    engine*:\n"
                        + "      map-store:\n"
                        + "        enabled: true\n"
                        + "        initial-mode: EAGER\n"
                        + "        factory-class-name: org.apache.seatunnel.engine.server.persistence.FileMapStoreFactory\n"
                        + "        properties:\n"
                        + "          type: hdfs\n"
                        + "          namespace: "
                        + namespace
                        + "\n"
                        + "          clusterName: "
                        + clusterName
                        + "\n"
                        + "          fs.defaultFS: file:///\n"
                        + "  properties:\n"
                        + "    hazelcast.invocation.max.retry.count: 200\n"
                        + "    hazelcast.tcp.join.port.try.count: 30\n"
                        + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                        + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                        + "    hazelcast.logging.type: log4j2\n"
                        + "    hazelcast.operation.generic.thread.count: 200\n";
        Config hazelcastConfig = Config.loadFromString(yaml);
        hazelcastConfig.setClusterName(clusterName);

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(true);
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(HISTORY_RETENTION_MINUTES);
        return seaTunnelConfig;
    }

    private static ClientConfig clientConfig(String clusterName, Address masterAddress) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        clientConfig
                .getNetworkConfig()
                .setAddresses(
                        Collections.singletonList(
                                masterAddress.getHost() + ":" + masterAddress.getPort()));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return clientConfig;
    }

    private static ClientJobProxy submitBatchJob(
            SeaTunnelClient client, SeaTunnelConfig config, String jobName) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                client.createExecutionContext(TestUtils.getResource(JOB_CONF), jobConfig, config);
        return environment.execute();
    }

    private static void waitForAllJobsToFinish(ExecutorService executor, List<ClientJobProxy> jobs)
            throws Exception {
        List<Future<JobStatus>> statusFutures = new ArrayList<>();
        for (ClientJobProxy job : jobs) {
            statusFutures.add(executor.submit(job::waitForJobComplete));
        }
        for (Future<JobStatus> statusFuture : statusFutures) {
            try {
                Assertions.assertEquals(
                        JobStatus.FINISHED,
                        statusFuture.get(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                        "every member of the concurrent batch cohort must finish");
            } catch (TimeoutException e) {
                statusFuture.cancel(true);
                throw e;
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof Exception) {
                    throw (Exception) cause;
                }
                throw e;
            }
        }
    }

    private static void awaitAllHistoryPresent(
            IMap<Long, JobHistoryService.JobState> stateImap,
            IMap<Long, JobMetrics> metricsImap,
            IMap<Long, JobDAGInfo> dagInfoImap,
            Set<Long> jobIds) {
        Awaitility.await()
                .atMost(HISTORY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () -> {
                            Set<Long> missingStates = new HashSet<>();
                            for (Long jobId : jobIds) {
                                JobHistoryService.JobState state = stateImap.get(jobId);
                                if (state == null || state.getJobStatus() != JobStatus.FINISHED) {
                                    missingStates.add(jobId);
                                }
                                Assertions.assertNotNull(
                                        metricsImap.get(jobId),
                                        "finished metrics missing for " + jobId);
                                Assertions.assertNotNull(
                                        dagInfoImap.get(jobId),
                                        "finished DAG missing for " + jobId);
                            }
                            Assertions.assertTrue(
                                    missingStates.isEmpty(),
                                    "finished job states missing: " + missingStates);
                        });
    }

    private static CoordinatorService coordinatorOf(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService();
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        coordinatorOf(node).isCoordinatorActive(),
                                        "the single member must become the active coordinator"));
    }
}
