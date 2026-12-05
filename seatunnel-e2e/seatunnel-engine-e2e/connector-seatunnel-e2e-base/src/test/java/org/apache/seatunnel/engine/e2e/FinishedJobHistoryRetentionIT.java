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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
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
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.map.IMap;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * End-to-end guard for the retention of finished-job history in the Zeta state store.
 *
 * <p><b>The contract.</b> A job that reaches a terminal state leaves its status, metrics and DAG in
 * the finished-job IMaps so that clients and the Web UI can still read them after the {@code
 * JobMaster} is gone. That history must be <i>bounded</i>: every entry is written with a finite TTL
 * derived from {@code history-job-expire-minutes}, and when the window passes the entries are
 * evicted, each configured expiry listener is observed to fire at least once for its store, and the
 * job becomes unknown to the coordinator. Job state that belongs to a <i>running</i> job is
 * different: it is the input to failover restoration and to every status query, so it must never
 * carry an expiry, no matter how long the job runs. Evicting one job's history must not touch
 * another job's live state.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The three finished-job IMaps and the
 * running-job state IMap are all cluster-wide in-memory structures. A missing TTL silently turns
 * them into an unbounded memory leak for every job a long-lived master ever ran, and the leak is
 * invisible to functional tests because nothing fails while it grows. A TTL applied to the wrong
 * IMap is worse: a streaming job that outlives the retention window would lose the state that the
 * coordinator, the failover restore path and the REST API read, and the job would silently become
 * {@code UNKNOWABLE}. A unit of measure change ({@code MINUTES} to {@code SECONDS}) would delete
 * finished-job history minutes after a job ends while every status-code assertion still passes.
 * Only an end-to-end run can see all three, because they are TTL metadata on entries written deep
 * inside the job terminal-state cleanup path.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code
 * JobHistoryServiceListenerCleanupTest} only checks that listener registrations are deregistered
 * when the coordinator is cleared, and it never runs a job. {@code JobInfoDagStabilityRestIT} and
 * {@code RecoveryLifecycleRestApiIT} read job info while it is present but never wait for the
 * retention window to elapse. The REST page tests assert what a page renders, not when the
 * underlying entries expire. No existing E2E inspects the TTL of the finished-job entries, and none
 * proves that a running job's state has no TTL at all.
 *
 * <p><b>Determinism.</b> The retention window is set explicitly to one minute on the cluster
 * config, so the expected TTL is known without reading private fields. The test observes the
 * cluster through the public {@code IMap} API (entry TTLs and presence), the coordinator's own
 * status and metrics accessors, and the history service's eviction counters. Expiry is awaited with
 * a generous deadline instead of a fixed sleep, and the long-lived streaming job is asserted to
 * still be {@code RUNNING} with an intact state entry after the finished job's history is gone.
 */
@Slf4j
public class FinishedJobHistoryRetentionIT {

    private static final String STREAMING_JOB_CONF_FILE =
            "history-retention/stream_fake_to_console_history_retention.conf";

    /**
     * Reuses the minimal single-slot batch job: a terminal job is all this test needs, and reusing
     * it keeps the fixture set small.
     */
    private static final String BATCH_JOB_CONF_FILE = "batch_fake_to_console_minimal_slot.conf";

    /** Retention window configured for the cluster under test, in minutes. */
    private static final int RETENTION_MINUTES = 1;

    private static final long RETENTION_MILLIS = TimeUnit.MINUTES.toMillis(RETENTION_MINUTES);

    /**
     * A finished-job entry is read a few seconds after the job ends, so its entry TTL metadata must
     * still be well above half the configured window. This rejects a unit change (for example
     * seconds instead of minutes) that a plain "TTL is positive and finite" check would accept. The
     * value is the configured entry TTL reported by the map, not a countdown of remaining
     * wall-clock time.
     */
    private static final long MIN_ENTRY_TTL_MILLIS = RETENTION_MILLIS / 2;

    /**
     * Delay before the coordinator removes the terminal job's own running-state entries. Kept far
     * below the retention window so the finished-job history is the only thing still readable when
     * the test asserts the retained view, and clearly gone by the time the window elapses.
     */
    private static final long STATE_CLEANUP_DELAY_MILLIS = 2_000L;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long JOB_TIMEOUT_SECONDS = 120L;
    private static final long HISTORY_TIMEOUT_SECONDS = 60L;
    private static final long EXPIRY_TIMEOUT_SECONDS = 180L;
    private static final long CANCEL_TIMEOUT_SECONDS = 60L;

    /**
     * Deadline for the best-effort cancellation attempted during teardown. It is shorter than
     * {@link #CANCEL_TIMEOUT_SECONDS} because teardown only needs to give a still-wedged request a
     * bounded chance to finish; it must never keep the suite waiting for a master that already
     * swallowed the main path's request.
     */
    private static final long TEARDOWN_CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testFinishedJobHistoryExpiresWhileRunningJobStateDoesNot() throws Exception {
        String testClusterName = TestUtils.getClusterName("FinishedJobHistoryRetentionIT");

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy streamingJob = null;
        ClientJobProxy batchJob = null;
        ExecutorService cancelExecutor = null;

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(RETENTION_MINUTES);
        seaTunnelConfig.getEngineConfig().setStateCleanupDelayMillis(STATE_CLEANUP_DELAY_MILLIS);
        // The deploy mode is process-wide state shared with every other test in the JVM.
        DeployMode previousDeployMode = Common.getDeployMode();

        try {
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            HazelcastInstanceImpl finalNode = node;

            CoordinatorService coordinator = coordinatorOf(finalNode);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            coordinator.isCoordinatorActive(),
                                            "the coordinator service of the single node must become"
                                                    + " active before any job is submitted"));

            IMap<Long, Object> runningJobStateImap =
                    finalNode.getMap(Constant.IMAP_RUNNING_JOB_STATE);
            IMap<Long, JobHistoryService.JobState> finishedJobStateImap =
                    finalNode.getMap(Constant.IMAP_FINISHED_JOB_STATE);
            IMap<Long, JobMetrics> finishedJobMetricsImap =
                    finalNode.getMap(Constant.IMAP_FINISHED_JOB_METRICS);
            IMap<Long, JobDAGInfo> finishedJobDagInfoImap =
                    finalNode.getMap(Constant.IMAP_FINISHED_JOB_VERTEX_INFO);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(testClusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            // A long-lived streaming job: its state must survive the whole test, including the
            // finished job's retention window.
            streamingJob =
                    submit(
                            engineClient,
                            seaTunnelConfig,
                            STREAMING_JOB_CONF_FILE,
                            "history_retention_streaming");
            final ClientJobProxy streaming = streamingJob;
            long streamingJobId = streaming.getJobId();
            awaitJobStatus(streaming, JobStatus.RUNNING, JOB_TIMEOUT_SECONDS);

            // The live job state is the input of every status query and of failover restoration,
            // so it must be stored without any expiry.
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    runningJobStateImap.get(streamingJobId),
                    "a running job must keep its job state in the running-state map");
            assertNoExpiry(
                    runningJobStateImap.getEntryView(streamingJobId).getTtl(),
                    "the state of a running job");

            // A short batch job that becomes terminal while the streaming job keeps running.
            batchJob =
                    submit(
                            engineClient,
                            seaTunnelConfig,
                            BATCH_JOB_CONF_FILE,
                            "history_retention_batch");
            final ClientJobProxy batch = batchJob;
            long batchJobId = batch.getJobId();
            awaitJobStatus(batch, JobStatus.FINISHED, JOB_TIMEOUT_SECONDS);

            // The finished job must be served by its history once its JobMaster is released; that
            // is exactly the state the retention window has to cover.
            Awaitility.await()
                    .atMost(HISTORY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNull(
                                            coordinator.getJobMaster(batchJobId),
                                            "the terminal job's JobMaster must be released before"
                                                    + " its history is read"));

            Assertions.assertNotNull(
                    finishedJobStateImap.get(batchJobId),
                    "a terminal job must keep its finished status in the history state map");
            Assertions.assertNotNull(
                    finishedJobMetricsImap.get(batchJobId),
                    "a terminal job must keep its metrics in the finished-job metrics map");
            JobDAGInfo retained = finishedJobDagInfoImap.get(batchJobId);
            Assertions.assertNotNull(retained, "a terminal job must retain its 3.1 DAG record");
            Assertions.assertEquals(batchJobId, retained.getJobId());

            long stateTtl = finishedJobStateImap.getEntryView(batchJobId).getTtl();
            long metricsTtl = finishedJobMetricsImap.getEntryView(batchJobId).getTtl();
            long dagTtl = finishedJobDagInfoImap.getEntryView(batchJobId).getTtl();
            assertBoundedRetention(stateTtl, "finished job state");
            assertBoundedRetention(metricsTtl, "finished job metrics");
            assertBoundedRetention(dagTtl, "finished job DAG");

            // While the window is open the terminal job stays fully observable, even though no
            // JobMaster exists any more.
            Assertions.assertEquals(
                    JobStatus.FINISHED,
                    coordinator.getJobStatus(batchJobId),
                    "the finished status must be readable from the retained history");
            Assertions.assertFalse(
                    coordinator.getJobMetrics(batchJobId).getMetrics().isEmpty(),
                    "the finished job's metrics must be readable from the retained history");
            Assertions.assertNotNull(
                    coordinator.getJobInfo(batchJobId),
                    "the finished job's DAG must be readable from the retained history");

            // The streaming job must still be running and observable while the batch history is
            // retained.
            Assertions.assertEquals(JobStatus.RUNNING, streaming.getJobStatus());
            Awaitility.await()
                    .atMost(HISTORY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            coordinator
                                                    .getJobMetrics(streamingJobId)
                                                    .getMetrics()
                                                    .isEmpty(),
                                            "a running job must expose live metrics"));
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    runningJobStateImap.get(streamingJobId),
                    "the running job's state must survive while the finished history is retained");
            assertNoExpiry(
                    runningJobStateImap.getEntryView(streamingJobId).getTtl(),
                    "the state of a running job while another job's history is retained");

            // Wait for the retention window to elapse. Expiry is driven by Hazelcast's expiration
            // task, so poll instead of sleeping for an exact interval.
            Awaitility.await()
                    .atMost(EXPIRY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(1, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertNull(
                                        finishedJobStateImap.get(batchJobId),
                                        "the finished job state must be evicted after the"
                                                + " retention window");
                                Assertions.assertNull(
                                        finishedJobMetricsImap.get(batchJobId),
                                        "the finished job metrics must be evicted after the"
                                                + " retention window");
                                Assertions.assertNull(
                                        finishedJobDagInfoImap.get(batchJobId),
                                        "the finished job DAG must be evicted after the retention"
                                                + " window");
                            });

            // Each finished-job store must report the eviction through its expiration listener at
            // least once. The listener runs asynchronously: the final get above may itself detect
            // the expiry and only enqueue the event, so poll a fresh snapshot instead of reading
            // the counters once.
            Awaitility.await()
                    .atMost(HISTORY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Map<String, Long> cleanupTotals =
                                        coordinator
                                                .getJobHistoryService()
                                                .getFinishedJobCleanupTotals();
                                Assertions.assertTrue(
                                        cleanupTotals.getOrDefault(
                                                        Constant.IMAP_FINISHED_JOB_STATE, 0L)
                                                >= 1L,
                                        "evicting the finished job state must be counted: "
                                                + cleanupTotals);
                                Assertions.assertTrue(
                                        cleanupTotals.getOrDefault(
                                                        Constant.IMAP_FINISHED_JOB_METRICS, 0L)
                                                >= 1L,
                                        "evicting the finished job metrics must be counted: "
                                                + cleanupTotals);
                                Assertions.assertTrue(
                                        cleanupTotals.getOrDefault(
                                                        Constant.IMAP_FINISHED_JOB_VERTEX_INFO, 0L)
                                                >= 1L,
                                        "evicting the finished job DAG must be counted: "
                                                + cleanupTotals);
                            });

            // After the window the terminal job is gone from the engine's view, and nothing else
            // was evicted with it.
            Assertions.assertEquals(
                    JobStatus.UNKNOWABLE,
                    coordinator.getJobStatus(batchJobId),
                    "a job whose history expired must no longer be reported as a known status");
            Assertions.assertTrue(
                    coordinator.getJobMetrics(batchJobId).getMetrics().isEmpty(),
                    "the metrics of an expired job must be gone");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    streaming.getJobStatus(),
                    "expiring another job's history must not stop the running job");
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    runningJobStateImap.get(streamingJobId),
                    "expiring another job's history must not evict the running job's state");
            assertNoExpiry(
                    runningJobStateImap.getEntryView(streamingJobId).getTtl(),
                    "the state of a running job that outlived the retention window");
            Assertions.assertFalse(
                    coordinator.getJobMetrics(streamingJobId).getMetrics().isEmpty(),
                    "the running job must keep exposing metrics after the retention window");

            // A cancelled job takes the same bounded path: it must leave a readable history entry
            // with a finite TTL and must not poison the streaming job it ran next to.
            cancelExecutor = Executors.newSingleThreadExecutor();
            cancelJobWithinDeadline(streaming, cancelExecutor);
            awaitJobStatus(streaming, JobStatus.CANCELED, JOB_TIMEOUT_SECONDS);

            Awaitility.await()
                    .atMost(HISTORY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertNotNull(
                                            finishedJobStateImap.get(streamingJobId),
                                            "a cancelled job must leave its terminal status in the"
                                                    + " finished-job state map"));
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    finishedJobStateImap.get(streamingJobId).getJobStatus(),
                    "the retained history of the cancelled job must carry its terminal status");
            assertBoundedRetention(
                    finishedJobStateImap.getEntryView(streamingJobId).getTtl(),
                    "cancelled job state");
        } finally {
            // Teardown must not hide the failure that brought us here, and it must not hang
            // either: the main path may already have timed out on this very cancellation, so
            // calling cancelJob() synchronously here could block on the same wedged master.
            try {
                cancelJobBestEffort(streamingJob);
                if (cancelExecutor != null) {
                    cancelExecutor.shutdownNow();
                }
                if (engineClient != null) {
                    try {
                        engineClient.close();
                    } catch (Throwable e) {
                        log.warn("Teardown of the engine client failed", e);
                    }
                }
                if (node != null) {
                    try {
                        node.shutdown();
                    } catch (Throwable e) {
                        log.warn("Teardown of the cluster member failed", e);
                    }
                }
            } finally {
                Common.setDeployMode(previousDeployMode);
            }
        }
    }

    private static CoordinatorService coordinatorOf(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService();
    }

    private static ClientJobProxy submit(
            SeaTunnelClient client,
            SeaTunnelConfig seaTunnelConfig,
            String confFile,
            String jobName)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                client.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, seaTunnelConfig);
        return environment.execute();
    }

    private static void awaitJobStatus(
            ClientJobProxy job, JobStatus expectedStatus, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .ignoreExceptions()
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "unexpected status for job " + job.getJobId()));
    }

    /**
     * A history entry must carry an entry TTL inside the configured window and must not be much
     * shorter than it: the entry is read a few seconds after the job ended, so its TTL metadata is
     * expected to be close to the full window. The check accepts any value in {@code
     * (RETENTION_MILLIS / 2, RETENTION_MILLIS]} and does not pin the exact configured TTL; it
     * rejects a missing TTL and a unit change (seconds instead of minutes), which are the
     * regressions this assertion targets.
     */
    private static void assertBoundedRetention(long ttlMillis, String what) {
        Assertions.assertTrue(
                ttlMillis > 0 && ttlMillis <= RETENTION_MILLIS,
                String.format(
                        "%s must carry a finite TTL inside the %d minute history window, but its"
                                + " TTL was %dms",
                        what, RETENTION_MINUTES, ttlMillis));
        Assertions.assertTrue(
                ttlMillis > MIN_ENTRY_TTL_MILLIS,
                String.format(
                        "%s must carry almost the whole %d minute window, but its entry TTL was"
                                + " only %dms; a shorter TTL means the configured retention window"
                                + " is not applied in minutes",
                        what, RETENTION_MINUTES, ttlMillis));
    }

    /**
     * {@code 0} means "no expiry" for a Hazelcast entry; some versions report {@link
     * Long#MAX_VALUE} for the same state, so both are accepted. Any other finite value would mean a
     * live job's state could be evicted behind its back.
     */
    private static void assertNoExpiry(long ttlMillis, String what) {
        Assertions.assertTrue(
                ttlMillis <= 0 || ttlMillis == Long.MAX_VALUE,
                String.format("%s must not expire, but its TTL was %dms", what, ttlMillis));
    }

    /**
     * Cancels the job on the test-owned executor and fails if the master-bound RPC does not return
     * within {@link #CANCEL_TIMEOUT_SECONDS}; a wedged master must not hang the suite before
     * teardown. The single-thread executor creates a non-daemon thread, so teardown shuts it down.
     */
    private static void cancelJobWithinDeadline(ClientJobProxy job, ExecutorService executor)
            throws Exception {
        Future<Void> future =
                executor.submit(
                        () -> {
                            job.cancelJob();
                            return null;
                        });
        try {
            future.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "Timed out after "
                            + CANCEL_TIMEOUT_SECONDS
                            + "s cancelling job "
                            + job.getJobId(),
                    e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new AssertionError("Cancelling the job failed", cause);
        }
    }

    /**
     * Best-effort cancellation used by teardown: it runs on its own daemon thread, waits at most
     * {@link #TEARDOWN_CANCEL_TIMEOUT_SECONDS} and never throws. Using a fresh executor instead of
     * the main path's one keeps the attempt independent of a request that is still stuck there, and
     * swallowing the outcome keeps the original failure visible to the test report.
     */
    private static void cancelJobBestEffort(ClientJobProxy job) {
        if (job == null) {
            return;
        }
        ExecutorService executor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread =
                                    new Thread(runnable, "finished-job-history-teardown-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            Future<Void> future =
                    executor.submit(
                            () -> {
                                try {
                                    job.cancelJob();
                                } catch (Throwable e) {
                                    log.warn("Teardown cancellation of the job failed", e);
                                }
                                return null;
                            });
            future.get(TEARDOWN_CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            log.warn(
                    "Teardown cancellation did not return within {}s; continuing with teardown",
                    TEARDOWN_CANCEL_TIMEOUT_SECONDS,
                    e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Teardown cancellation was interrupted", e);
        } catch (ExecutionException e) {
            log.warn("Teardown cancellation failed", e.getCause() == null ? e : e.getCause());
        } finally {
            executor.shutdownNow();
        }
    }
}
