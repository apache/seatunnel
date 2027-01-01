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
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.path.json.JsonPath;
import io.restassured.response.Response;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static io.restassured.RestAssured.given;

@Slf4j
public class PendingJobsRestIT {

    private static final String HOST = "http://localhost:";
    private static final String JOB_FILE = "pending_jobs_streaming.conf";
    /** One split enumerator task group plus one chained source/sink task group. */
    private static final String HANDOFF_JOB_FILE =
            "pending-diagnostics/stream_fake_to_console_long_running.conf";

    private static final int HANDOFF_TASK_GROUPS = 2;
    private static final long REST_TIMEOUT_SECONDS = 120L;

    /**
     * Upper bound for a job lifecycle RPC. A hung cancellation RPC must fail the test instead of
     * stranding the cluster until the wall clock runs out.
     */
    private static final long JOB_RPC_TIMEOUT_SECONDS = 120L;

    private HazelcastInstanceImpl node;
    private SeaTunnelClient engineClient;
    private SeaTunnelConfig seaTunnelConfig;
    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();
    private final ExecutorService jobRpcExecutor = Executors.newCachedThreadPool();
    private int httpPort;

    @BeforeEach
    void setUp() throws Exception {
        String testClusterName = TestUtils.getClusterName("PendingJobsRestIT");
        seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(testClusterName);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(2);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(18082);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setContextPath("/seatunnel");
        httpPort = seaTunnelConfig.getEngineConfig().getHttpConfig().getPort();

        node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(testClusterName);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterEach
    void tearDown() {
        for (ClientJobProxy job : submittedJobs) {
            try {
                callJobRpc(() -> job.cancelJob(), "cancel job " + job.getJobId() + " in teardown");
            } catch (Throwable e) {
                log.warn("Failed to cancel job {}: {}", job.getJobId(), e.getMessage());
            }
        }
        submittedJobs.clear();
        try {
            if (engineClient != null) {
                engineClient.close();
            }
        } catch (Throwable e) {
            log.warn("Failed to close the engine client", e);
        }
        try {
            if (node != null) {
                node.shutdown();
            }
        } catch (Throwable e) {
            log.warn("Failed to shut down the test node", e);
        }
        jobRpcExecutor.shutdownNow();
    }

    @Test
    void testPendingJobsEndpoint() {
        String jobName = "pending_waiting_job";
        ClientJobProxy pendingJob = submitStreamingJob(jobName);
        waitForStatus(pendingJob, JobStatus.PENDING);

        assertPendingJobVisible(pendingJob.getJobId(), jobName, JobStatus.PENDING);
    }

    /**
     * Pins the scheduling state that the pending-job diagnostics report, across a full slot
     * hand-off.
     *
     * <p>The cluster has two fixed slots and the scheduling strategy is {@code WAIT}, so one
     * two-task-group streaming job owns the pool and two more jobs of the same shape have to queue.
     * The diagnostics endpoint is not a cosmetic listing: it is how an operator tells <em>why</em>
     * a job waits and <em>which</em> job holds the slots. A regression here silently misdirects
     * operators, so these invariants are asserted against the real scheduler and the real resource
     * manager:
     *
     * <ul>
     *   <li>the queue summary counts exactly the queued jobs, reports the configured strategy and
     *       sums the task groups that are still missing; the cluster snapshot reports the pool that
     *       actually exists (one fixed-slot worker, no invented capacity) and the jobs that really
     *       own its assigned slots;
     *   <li>every queued job reports a self-consistent task-group accounting ({@code allocated +
     *       lacking == total}, at least one group lacking) and lists one lacking-group entry per
     *       missing group, so a job that pre-applied a partial grant is described as such instead
     *       of looking fully blocked or fully scheduled;
     *   <li>a queued job's {@code blockingJobIds} is exactly the set of <em>other</em> jobs that
     *       own an assigned slot at the time the diagnostic is produced — never an empty list while
     *       the pool is taken, and never the job itself;
     *   <li>after the holder is cancelled and its slot is inherited by the job at the head of the
     *       queue, the still-queued job's refreshed snapshot names the new owner and no longer
     *       names the cancelled job;
     *   <li>once the queue drains, the endpoint reports no pending job and no missing task groups,
     *       and the cluster snapshot follows the last admitted job until it is cancelled and the
     *       slots are free again.
     * </ul>
     *
     * <p>{@code FakeSource -> Console} is only a long-running fixture that keeps the fixed pool
     * busy. No connector, transform or SQL semantics are asserted here.
     */
    @Test
    void testPendingJobDiagnosticsFollowSlotHandOff() throws Exception {
        ClientJobProxy holder = submitJob("pending_diagnostics_holder", HANDOFF_JOB_FILE);
        waitForStatus(holder, JobStatus.RUNNING);
        long holderId = holder.getJobId();

        ClientJobProxy first = submitJob("pending_diagnostics_first", HANDOFF_JOB_FILE);
        waitForStatus(first, JobStatus.PENDING);
        // Keep the enqueue timestamps distinct so the limit ordering below is deterministic.
        Thread.sleep(300L);
        ClientJobProxy second = submitJob("pending_diagnostics_second", HANDOFF_JOB_FILE);
        waitForStatus(second, JobStatus.PENDING);
        long firstId = first.getJobId();
        long secondId = second.getJobId();

        awaitPendingJobs(
                "both waiters queued behind the holder",
                pending -> {
                    List<Long> slotOwners = assertClusterSnapshot(pending);
                    List<Map<String, Object>> jobs = pending.getList("pendingJobs");
                    Assertions.assertEquals(2, jobs.size(), "both waiters must be listed: " + jobs);
                    // The holder owns both slots, so neither waiter can hold a partial grant: the
                    // summary and every per-job entry must report all task groups lacking.
                    Assertions.assertEquals(
                            Collections.singletonList(holderId),
                            slotOwners,
                            "The running holder must own both assigned slots: " + slotOwners);
                    assertQueueSummary(pending, 2, 2 * HANDOFF_TASK_GROUPS);
                    assertWaitingDiagnostic(
                            diagnosticOf(pending, firstId),
                            firstId,
                            "pending_diagnostics_first",
                            slotOwners,
                            HANDOFF_TASK_GROUPS);
                    assertWaitingDiagnostic(
                            diagnosticOf(pending, secondId),
                            secondId,
                            "pending_diagnostics_second",
                            slotOwners,
                            HANDOFF_TASK_GROUPS);
                    log.warn(
                            "Queued jobs {} and {} while holder {} ran; slot owners {}",
                            firstId,
                            secondId,
                            holderId,
                            slotOwners);
                });

        JsonPath filtered = fetchPendingJobs("?" + RestConstant.JOB_ID + "=" + firstId);
        Assertions.assertEquals(
                1,
                filtered.getList("pendingJobs").size(),
                "A jobId query must return exactly that pending job: " + filtered.prettify());
        Assertions.assertEquals(
                firstId, longValue(diagnosticOf(filtered, firstId).get(RestConstant.JOB_ID)));

        JsonPath limited = fetchPendingJobs("?" + RestConstant.LIMIT + "=1");
        List<Map<String, Object>> limitedJobs = limited.getList("pendingJobs");
        Assertions.assertEquals(1, limitedJobs.size(), "limit=1 must return a single pending job");
        Assertions.assertEquals(
                firstId,
                longValue(limitedJobs.get(0).get(RestConstant.JOB_ID)),
                "limit must return the oldest queued job first");

        cancel(holder);
        waitForStatus(first, JobStatus.RUNNING);
        Assertions.assertEquals(
                JobStatus.PENDING,
                second.getJobStatus(),
                "The second waiter must stay queued while the first one owns the pool");

        awaitPendingJobs(
                "the remaining waiter names the newly admitted slot owner",
                pending -> {
                    List<Long> slotOwners = assertClusterSnapshot(pending);
                    List<Map<String, Object>> jobs = pending.getList("pendingJobs");
                    Assertions.assertEquals(
                            1, jobs.size(), "only the second waiter may stay queued: " + jobs);
                    Assertions.assertEquals(
                            secondId, longValue(jobs.get(0).get(RestConstant.JOB_ID)));
                    Map<String, Object> remaining = jobs.get(0);
                    Assertions.assertEquals(
                            Collections.singletonList(firstId),
                            slotOwners,
                            "The admitted job must own both assigned slots: " + slotOwners);
                    assertQueueSummary(pending, 1, HANDOFF_TASK_GROUPS);
                    Assertions.assertFalse(
                            slotOwners.contains(holderId),
                            "The cancelled holder must not be reported as a slot owner: "
                                    + slotOwners);
                    assertWaitingDiagnostic(
                            remaining,
                            secondId,
                            "pending_diagnostics_second",
                            slotOwners,
                            HANDOFF_TASK_GROUPS);
                    log.warn(
                            "After the hand-off job {} owns the slots; queued job {} reports it as"
                                    + " its blocker",
                            firstId,
                            secondId);
                });

        cancel(first);
        waitForStatus(second, JobStatus.RUNNING);

        awaitPendingJobs(
                "the queue is empty after the last waiter is admitted",
                pending -> {
                    List<Long> slotOwners = assertClusterSnapshot(pending);
                    assertQueueSummary(pending, 0, 0);
                    Assertions.assertTrue(
                            pending.getList("pendingJobs").isEmpty(),
                            "An admitted job must not stay in the pending diagnostics: "
                                    + pending.prettify());
                    Assertions.assertEquals(
                            java.util.Collections.singletonList(secondId),
                            slotOwners,
                            "The last admitted job must be the only slot owner");
                });
        Assertions.assertTrue(
                fetchPendingJobs("?" + RestConstant.JOB_ID + "=" + secondId)
                        .getList("pendingJobs")
                        .isEmpty(),
                "A running job must not be reported as pending even when queried by id");

        cancel(second);
        waitForStatus(second, JobStatus.CANCELED);
        awaitPendingJobs(
                "the pool is free again after the last job stopped",
                pending -> {
                    assertQueueSummary(pending, 0, 0);
                    Assertions.assertTrue(pending.getList("pendingJobs").isEmpty());
                    Assertions.assertTrue(
                            assertClusterSnapshot(pending).isEmpty(),
                            "A cancelled job must not keep any slot owner behind");
                });
    }

    private ClientJobProxy submitStreamingJob(String jobName) {
        return submitJob(jobName, JOB_FILE);
    }

    private ClientJobProxy submitJob(String jobName, String jobFile) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        String filePath = TestUtils.getResource(jobFile);
        ClientJobExecutionEnvironment env =
                engineClient.createExecutionContext(filePath, jobConfig, seaTunnelConfig);
        ClientJobProxy jobProxy;
        try {
            jobProxy = env.execute();
        } catch (ExecutionException | InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to submit job " + jobName, e);
        }
        submittedJobs.add(jobProxy);
        return jobProxy;
    }

    private void waitForStatus(ClientJobProxy jobProxy, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .until(() -> jobProxy.getJobStatus() == expectedStatus);
    }

    private void cancel(ClientJobProxy jobProxy) {
        try {
            callJobRpc(jobProxy::cancelJob, "cancel job " + jobProxy.getJobId());
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "Cancelling job " + jobProxy.getJobId() + " did not return in time", e);
        } catch (Exception e) {
            throw new RuntimeException("Failed to cancel job " + jobProxy.getJobId(), e);
        }
    }

    /**
     * Runs a job lifecycle RPC with a deadline on a test-owned executor, so a hung coordinator call
     * fails the test instead of hanging the main thread and every later cleanup step.
     */
    private void callJobRpc(CheckedRunnable call, String description) throws Exception {
        Future<?> future =
                jobRpcExecutor.submit(
                        () -> {
                            call.run();
                            return null;
                        });
        try {
            future.get(JOB_RPC_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            TimeoutException timeout =
                    new TimeoutException(description + " did not return in time");
            timeout.initCause(e);
            throw timeout;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw new RuntimeException(description + " failed", cause);
        }
    }

    /** A job lifecycle call that may throw a checked exception. */
    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    private JsonPath fetchPendingJobs(String query) {
        String baseUrl =
                HOST
                        + httpPort
                        + seaTunnelConfig.getEngineConfig().getHttpConfig().getContextPath()
                        + RestConstant.REST_URL_PENDING_JOBS;
        Response response =
                given().get(baseUrl + (query == null ? "" : query))
                        .then()
                        .statusCode(200)
                        .extract()
                        .response();
        return response.jsonPath();
    }

    /**
     * Re-reads the endpoint until the given assertions hold. The pending scheduler only refreshes
     * the cached per-job snapshot once per scheduling cycle, so every observation here is
     * eventually-consistent by design and must be retried instead of sampled once.
     */
    private void awaitPendingJobs(String description, Consumer<JsonPath> assertions) {
        try {
            Awaitility.await()
                    .atMost(REST_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(() -> assertions.accept(fetchPendingJobs(null)));
        } catch (AssertionError e) {
            throw new AssertionError(
                    "The pending-job diagnostics never reported the expected state: " + description,
                    e);
        }
    }

    private void assertQueueSummary(JsonPath pending, int expectedSize, int expectedLacking) {
        Map<String, Object> summary = pending.getMap("queueSummary");
        Assertions.assertNotNull(summary, "The response must contain a queue summary");
        Assertions.assertEquals(
                expectedSize, intValue(summary.get("size")), "queue size: " + summary);
        Assertions.assertEquals(
                ScheduleStrategy.WAIT.name(),
                summary.get("scheduleStrategy"),
                "The summary must report the configured strategy: " + summary);
        Assertions.assertEquals(
                expectedLacking,
                intValue(summary.get("lackingTaskGroups")),
                "queued jobs' missing task groups: " + summary);
        if (expectedSize > 0) {
            Assertions.assertTrue(
                    longValue(summary.get("oldestEnqueueTimestamp")) > 0,
                    "A non-empty queue must expose its oldest enqueue time: " + summary);
            Assertions.assertTrue(
                    longValue(summary.get("newestEnqueueTimestamp"))
                            >= longValue(summary.get("oldestEnqueueTimestamp")),
                    "The enqueue time range must be ordered: " + summary);
        }
    }

    /**
     * Asserts the cluster snapshot describes the fixed two-slot pool and returns the distinct job
     * ids that own its assigned slots according to the same response.
     */
    private List<Long> assertClusterSnapshot(JsonPath pending) {
        Map<String, Object> cluster = pending.getMap("clusterSnapshot");
        Assertions.assertNotNull(cluster, "The response must contain a cluster snapshot");
        int totalSlots = intValue(cluster.get("totalSlots"));
        int assignedSlots = intValue(cluster.get("assignedSlots"));
        int freeSlots = intValue(cluster.get("freeSlots"));
        Assertions.assertEquals(
                HANDOFF_TASK_GROUPS, totalSlots, "the fixed pool is two slots: " + cluster);
        Assertions.assertEquals(
                totalSlots,
                assignedSlots + freeSlots,
                "assigned and free slots must cover the pool: " + cluster);
        Assertions.assertEquals(
                1, intValue(cluster.get("workerCount")), "one worker registered: " + cluster);

        List<Map<String, Object>> workers = asListOfMaps(cluster.get("workers"));
        Assertions.assertEquals(1, workers.size(), "worker entries: " + cluster);
        Map<String, Object> worker = workers.get(0);
        Assertions.assertEquals(
                assignedSlots, intValue(worker.get("usedSlots")), "worker slots: " + worker);
        Assertions.assertEquals(
                freeSlots, intValue(worker.get("freeSlots")), "worker slots: " + worker);
        Assertions.assertEquals(
                totalSlots, intValue(worker.get("totalSlots")), "worker slots: " + worker);
        Assertions.assertEquals(
                Boolean.FALSE,
                worker.get("dynamicSlot"),
                "The worker must report the fixed-slot mode it was configured with: " + worker);
        return toLongs(worker.get("runningJobIds"));
    }

    private void assertWaitingDiagnostic(
            Map<String, Object> diagnostic,
            long expectedJobId,
            String expectedJobName,
            List<Long> slotOwners,
            int expectedLackingTaskGroups) {
        Assertions.assertEquals(expectedJobId, longValue(diagnostic.get(RestConstant.JOB_ID)));
        Assertions.assertEquals(expectedJobName, diagnostic.get(RestConstant.JOB_NAME));
        Assertions.assertEquals(
                JobStatus.PENDING.name(),
                diagnostic.get(RestConstant.JOB_STATUS),
                "Only a queued job may be reported here: " + diagnostic);

        int totalTaskGroups = intValue(diagnostic.get("totalTaskGroups"));
        int allocatedTaskGroups = intValue(diagnostic.get("allocatedTaskGroups"));
        int lackingTaskGroups = intValue(diagnostic.get("lackingTaskGroups"));
        Assertions.assertEquals(
                HANDOFF_TASK_GROUPS, totalTaskGroups, "task group accounting: " + diagnostic);
        Assertions.assertEquals(
                expectedLackingTaskGroups,
                lackingTaskGroups,
                "A queued job behind a full pool must report every task group lacking: "
                        + diagnostic);
        Assertions.assertEquals(
                totalTaskGroups - expectedLackingTaskGroups,
                allocatedTaskGroups,
                "No task group can be allocated while another job owns the whole pool: "
                        + diagnostic);
        Assertions.assertEquals(
                totalTaskGroups,
                allocatedTaskGroups + lackingTaskGroups,
                "allocated and lacking task groups must cover the job: " + diagnostic);

        List<Long> expectedBlockers =
                slotOwners.stream()
                        .filter(owner -> owner != expectedJobId)
                        .distinct()
                        .sorted()
                        .collect(Collectors.toList());
        Assertions.assertEquals(
                expectedBlockers,
                sorted(toLongs(diagnostic.get("blockingJobIds"))),
                "A queued job must name the jobs that own the assigned slots as its blockers: "
                        + diagnostic);

        Assertions.assertTrue(
                longValue(diagnostic.get("enqueueTimestamp")) > 0,
                "A queued job must expose when it was enqueued: " + diagnostic);
        Assertions.assertTrue(
                longValue(diagnostic.get("waitDurationMs")) >= 0,
                "A queued job must expose how long it has waited: " + diagnostic);
        Assertions.assertNotNull(
                diagnostic.get("pendingSourceState"),
                "A queued job must expose the state of its pending slot request: " + diagnostic);
        Assertions.assertTrue(
                ((Map<?, ?>) diagnostic.get("tagFilter")).isEmpty(),
                "No tag filter was configured for this job: " + diagnostic);
        assertNonBlankString(diagnostic, "failureReason", "why the job waits");
        assertNonBlankString(diagnostic, "failureMessage", "the failure message");

        List<Map<String, Object>> pipelines = asListOfMaps(diagnostic.get("pipelines"));
        Assertions.assertEquals(1, pipelines.size(), "pipeline entries: " + diagnostic);
        Map<String, Object> pipeline = pipelines.get(0);
        Assertions.assertTrue(
                intValue(pipeline.get("pipelineId")) >= 0,
                "A pipeline must be identifiable: " + pipeline);
        Assertions.assertEquals(
                totalTaskGroups,
                intValue(pipeline.get("totalTaskGroups")),
                "pipeline task group accounting: " + pipeline);
        Assertions.assertEquals(
                allocatedTaskGroups,
                intValue(pipeline.get("allocatedTaskGroups")),
                "pipeline task group accounting: " + pipeline);
        Assertions.assertEquals(
                lackingTaskGroups,
                intValue(pipeline.get("lackingTaskGroups")),
                "pipeline task group accounting: " + pipeline);

        List<Map<String, Object>> lackingGroups =
                asListOfMaps(diagnostic.get("lackingTaskGroupDiagnostics"));
        Assertions.assertEquals(
                lackingTaskGroups, lackingGroups.size(), "lacking task groups: " + diagnostic);
        for (Map<String, Object> lackingGroup : lackingGroups) {
            Assertions.assertEquals(
                    Boolean.FALSE,
                    lackingGroup.get("allocated"),
                    "A lacking task group must not be marked allocated: " + lackingGroup);
            assertNonBlankString(lackingGroup, "taskFullName", "the lacking task group name");
            assertNonBlankString(
                    lackingGroup, "failureReason", "the lacking task group failure reason");
        }
    }

    private Map<String, Object> diagnosticOf(JsonPath pending, long jobId) {
        List<Map<String, Object>> jobs = pending.getList("pendingJobs");
        Assertions.assertNotNull(jobs, "The response must contain pendingJobs");
        for (Map<String, Object> job : jobs) {
            if (longValue(job.get(RestConstant.JOB_ID)) == jobId) {
                return job;
            }
        }
        throw new AssertionError(
                "Pending job "
                        + jobId
                        + " is not reported by the diagnostics endpoint: "
                        + pending.prettify());
    }

    /**
     * Asserts that a diagnostic field is present and not blank. {@code String.valueOf(null)} is the
     * non-empty text "null", so a missing field would otherwise pass an {@code isEmpty} check.
     */
    private static void assertNonBlankString(
            Map<String, Object> entry, String key, String description) {
        Object value = entry.get(key);
        Assertions.assertNotNull(value, "The diagnostic must expose " + description + ": " + entry);
        Assertions.assertFalse(
                String.valueOf(value).trim().isEmpty(),
                "The diagnostic must expose " + description + ": " + entry);
    }

    private static int intValue(Object value) {
        Assertions.assertNotNull(value, "Expected a numeric diagnostic value");
        return ((Number) value).intValue();
    }

    private static long longValue(Object value) {
        Assertions.assertNotNull(value, "Expected a numeric diagnostic value");
        return ((Number) value).longValue();
    }

    private static List<Long> toLongs(Object value) {
        List<Long> result = new ArrayList<>();
        if (value == null) {
            return result;
        }
        for (Object element : (List<?>) value) {
            result.add(((Number) element).longValue());
        }
        return result;
    }

    private static List<Long> sorted(List<Long> values) {
        return values.stream().distinct().sorted().collect(Collectors.toList());
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asListOfMaps(Object value) {
        Assertions.assertNotNull(value, "Expected a list of diagnostic entries");
        return (List<Map<String, Object>>) value;
    }

    private void assertPendingJobVisible(
            long pendingJobId, String expectedJobName, JobStatus expectedJobStatus) {
        String baseUrl =
                HOST
                        + httpPort
                        + seaTunnelConfig.getEngineConfig().getHttpConfig().getContextPath()
                        + RestConstant.REST_URL_PENDING_JOBS;
        Awaitility.await()
                .atMost(60, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Response response =
                                    given().get(baseUrl)
                                            .then()
                                            .statusCode(200)
                                            .extract()
                                            .response();
                            List<Map<String, Object>> pendingJobs =
                                    response.jsonPath().getList("pendingJobs");
                            Assertions.assertNotNull(pendingJobs);
                            Map<String, Object> job =
                                    pendingJobs.stream()
                                            .filter(
                                                    pendingJob ->
                                                            ((Number)
                                                                                    pendingJob.get(
                                                                                            RestConstant
                                                                                                    .JOB_ID))
                                                                            .longValue()
                                                                    == pendingJobId)
                                            .findFirst()
                                            .orElseThrow(
                                                    () ->
                                                            new AssertionError(
                                                                    "Pending job "
                                                                            + pendingJobId
                                                                            + " not found"));
                            Assertions.assertEquals(
                                    expectedJobName, job.get(RestConstant.JOB_NAME));
                            Assertions.assertEquals(
                                    expectedJobStatus.name(), job.get(RestConstant.JOB_STATUS));
                        });
    }
}
