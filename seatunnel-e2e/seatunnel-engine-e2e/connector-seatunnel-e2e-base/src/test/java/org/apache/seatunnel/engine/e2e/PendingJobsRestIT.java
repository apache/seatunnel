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
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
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

    /**
     * Fixtures for the two-tagged-pool test. Each one carries a {@code tag_filter} that pins it to
     * a single pool, and has the same two-task-group shape as {@link #HANDOFF_JOB_FILE}.
     */
    private static final String POOL_A_JOB_FILE =
            "pending-diagnostics/stream_fake_to_console_pool_a.conf";

    private static final String POOL_B_JOB_FILE =
            "pending-diagnostics/stream_fake_to_console_pool_b.conf";

    /** The member attribute the two pool fixtures filter on. */
    private static final String POOL_TAG_KEY = "pendingPool";

    private static final int SLOTS_PER_WORKER = 2;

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

    /** Extra tagged workers a single test added to the cluster, shut down with it. */
    private final List<HazelcastInstanceImpl> extraWorkers = new ArrayList<>();

    private final ExecutorService jobRpcExecutor = Executors.newCachedThreadPool();
    private int httpPort;
    private String clusterName;

    @BeforeEach
    void setUp() throws Exception {
        String testClusterName = TestUtils.getClusterName("PendingJobsRestIT");
        clusterName = testClusterName;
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
        // Tagged workers leave the cluster before the master does, so their departure is handled
        // by a live master instead of racing its own shutdown.
        for (HazelcastInstanceImpl worker : extraWorkers) {
            try {
                worker.shutdown();
            } catch (Throwable e) {
                log.warn("Failed to shut down an extra worker", e);
            }
        }
        extraWorkers.clear();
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

    /**
     * Pins that a tag-filtered pending-jobs request describes <em>only</em> the pool it asked
     * about, in both halves of the response.
     *
     * <p>The cluster is three fixed-slot workers: the node from {@link #setUp()}, which carries the
     * shared test {@code hazelcast.yaml} tags and so matches neither pool, plus one worker tagged
     * {@code pendingPool=a} and one tagged {@code pendingPool=b}. A holder job per tagged pool
     * saturates it, and a third {@code pendingPool=a} job then has to queue. Because worker tags
     * are how operators isolate tenants, a diagnostic that mixes pools is actively misleading: it
     * names blockers the queued job could never have been placed behind and reports capacity the
     * job can never use.
     *
     * <p>The pending scheduler records its retained snapshot with no tag filter, so the two halves
     * of a tag-filtered response used to disagree — the cluster snapshot was tag-scoped while the
     * per-job diagnostics were served cluster-wide from that cached snapshot. These assertions are
     * made against the real REST endpoint, the real scheduler and the real resource manager:
     *
     * <ul>
     *   <li>an unfiltered request sees the whole cluster — three workers, six slots — and the
     *       queued job names both holders as blockers, since both really do hold assigned slots;
     *   <li>a request filtered to the queued job's own pool reports exactly that pool's single
     *       worker and its two slots, carrying the pool's tag, and the queued job names only the
     *       holder in that pool — never the holder in the other pool, which cannot block it;
     *   <li>a request filtered to the <em>other</em> pool is scoped the same way, proving the
     *       scoping follows the request rather than the job: the worker list and the blocker list
     *       both describe pool B even though the queued job filters on pool A;
     *   <li>the per-job and cluster halves of every response agree with each other, so neither half
     *       can be served from a snapshot built under a different filter;
     *   <li>{@code tagFilter} echoes the filter the <em>request</em> carried — empty when there was
     *       none — rather than the job's own {@code env.tag_filter}, which this endpoint never
     *       reports; and an unsatisfiable filter reports an empty pool rather than inventing
     *       capacity.
     * </ul>
     *
     * <p>{@code FakeSource -> Console} is only a fixture that keeps a tagged pool busy; no
     * connector semantics are asserted. The stale-snapshot reuse itself is pinned at unit level by
     * {@code PendingJobSnapshotTagScopeTest}.
     */
    @Test
    void testPendingDiagnosticsAreScopedToTheRequestedPool() {
        startTaggedWorker("a");
        startTaggedWorker("b");
        awaitPoolsRegistered();

        ClientJobProxy holderA = submitJob("pending_pool_a_holder", POOL_A_JOB_FILE);
        waitForStatus(holderA, JobStatus.RUNNING);
        ClientJobProxy holderB = submitJob("pending_pool_b_holder", POOL_B_JOB_FILE);
        waitForStatus(holderB, JobStatus.RUNNING);
        long holderAId = holderA.getJobId();
        long holderBId = holderB.getJobId();

        ClientJobProxy waiter = submitJob("pending_pool_a_waiter", POOL_A_JOB_FILE);
        waitForStatus(waiter, JobStatus.PENDING);
        long waiterId = waiter.getJobId();

        // Wait until the scheduler has retained at least one snapshot for the queued job. The
        // check counter is only ever incremented when a snapshot is recorded, so a non-zero value
        // means the tag-filtered requests below are answered while an untagged snapshot is cached
        // -- the state in which the two halves of the response used to disagree.
        awaitPendingJobs(
                "the scheduler retained an untagged snapshot for the queued job",
                pending -> {
                    Map<String, Object> diagnostic = diagnosticOf(pending, waiterId);
                    Assertions.assertTrue(
                            intValue(diagnostic.get("checkCount")) >= 1,
                            "The scheduler must have checked the queued job at least once: "
                                    + diagnostic);
                    // tagFilter echoes the filter this request asked for, not the job's own
                    // env.tag_filter -- an unfiltered request therefore reports an empty one.
                    Assertions.assertTrue(
                            ((Map<?, ?>) diagnostic.get("tagFilter")).isEmpty(),
                            "An unfiltered request must echo an empty tag filter: " + diagnostic);
                    // The unfiltered view is the whole cluster: both holders really hold slots.
                    assertPoolSnapshot(pending, 3, 3 * SLOTS_PER_WORKER, null);
                    Assertions.assertEquals(
                            sorted(Arrays.asList(holderAId, holderBId)),
                            sorted(toLongs(diagnostic.get("blockingJobIds"))),
                            "An unfiltered request must name every job holding a slot: "
                                    + diagnostic);
                });

        // Scoped to the queued job's own pool: one worker, two slots, and only that pool's holder.
        JsonPath poolA = fetchPendingJobs(poolQuery(waiterId, "a"));
        assertPoolSnapshot(poolA, 1, SLOTS_PER_WORKER, "a");
        Map<String, Object> scopedToA = diagnosticOf(poolA, waiterId);
        Assertions.assertEquals(
                Collections.singletonMap(POOL_TAG_KEY, "a"),
                scopedToA.get("tagFilter"),
                "The request's own filter must be echoed back: " + scopedToA);
        Assertions.assertEquals(
                Collections.singletonList(holderAId),
                sorted(toLongs(scopedToA.get("blockingJobIds"))),
                "A request scoped to pool a must name only the holder in pool a: "
                        + poolA.prettify());

        // Scoped to the other pool: the same scoping, driven by the request and not by the job.
        JsonPath poolB = fetchPendingJobs(poolQuery(waiterId, "b"));
        assertPoolSnapshot(poolB, 1, SLOTS_PER_WORKER, "b");
        Map<String, Object> scopedToB = diagnosticOf(poolB, waiterId);
        Assertions.assertEquals(
                Collections.singletonMap(POOL_TAG_KEY, "b"),
                scopedToB.get("tagFilter"),
                "The request's own filter must be echoed back, even for a pool the job does not"
                        + " filter on: "
                        + scopedToB);
        Assertions.assertEquals(
                Collections.singletonList(holderBId),
                sorted(toLongs(scopedToB.get("blockingJobIds"))),
                "A request scoped to pool b must name only the holder in pool b: "
                        + poolB.prettify());

        // A filter no worker satisfies must report an empty pool, not the whole cluster.
        JsonPath missing = fetchPendingJobs(poolQuery(waiterId, "nonexistent"));
        assertPoolSnapshot(missing, 0, 0, null);
        Assertions.assertTrue(
                toLongs(diagnosticOf(missing, waiterId).get("blockingJobIds")).isEmpty(),
                "No job can block a filter that matches no worker: " + missing.prettify());

        // Freeing pool a must admit the queued job there, which proves the pool-a diagnostics above
        // described the pool that actually governed its admission.
        cancel(holderA);
        waitForStatus(waiter, JobStatus.RUNNING);
        Assertions.assertEquals(
                JobStatus.RUNNING,
                holderB.getJobStatus(),
                "Cancelling the pool a holder must not disturb the job running in pool b");
        awaitPendingJobs(
                "the queue drains once the matching pool is free",
                pending ->
                        Assertions.assertTrue(
                                pending.getList("pendingJobs").isEmpty(),
                                "An admitted job must not stay queued: " + pending.prettify()));
    }

    /** The query string for a pending-jobs request scoped to one job and one pool. */
    private static String poolQuery(long jobId, String pool) {
        return "?" + RestConstant.JOB_ID + "=" + jobId + "&" + POOL_TAG_KEY + "=" + pool;
    }

    /**
     * Starts an extra worker whose only member attribute is {@code pendingPool=<pool>}. The
     * attributes are replaced rather than added to, because the test resource {@code
     * hazelcast.yaml} already tags every member, and a worker that also carried those tags would
     * blur the pool boundaries this test is about. HTTP is left off: the test only ever reads the
     * master's endpoint, and a second listener would collide with its fixed port.
     */
    private void startTaggedWorker(String pool) {
        SeaTunnelConfig workerConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        workerConfig.getHazelcastConfig().setClusterName(clusterName);
        // A mutable map: the member keeps its attribute map after start-up and the engine may add
        // its own entries to it, which an immutable singleton map would reject.
        Map<String, String> attributes = new HashMap<>();
        attributes.put(POOL_TAG_KEY, pool);
        workerConfig.getHazelcastConfig().getMemberAttributeConfig().setAttributes(attributes);
        workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOTS_PER_WORKER);
        workerConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        workerConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        extraWorkers.add(SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig));
    }

    /** Waits until the master has registered both tagged pools alongside its own slots. */
    private void awaitPoolsRegistered() {
        Awaitility.await()
                .atMost(120, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    3,
                                    node.getCluster().getMembers().size(),
                                    "both tagged workers must join the cluster");
                            assertPoolSnapshot(
                                    fetchPendingJobs(null), 3, 3 * SLOTS_PER_WORKER, null);
                            assertPoolSnapshot(
                                    fetchPendingJobs("?" + POOL_TAG_KEY + "=a"),
                                    1,
                                    SLOTS_PER_WORKER,
                                    "a");
                            assertPoolSnapshot(
                                    fetchPendingJobs("?" + POOL_TAG_KEY + "=b"),
                                    1,
                                    SLOTS_PER_WORKER,
                                    "b");
                        });
    }

    /**
     * Asserts the cluster snapshot describes exactly the pool the request asked about: the worker
     * count and slot totals must agree with the worker list, and when {@code expectedPoolTag} is
     * given every listed worker must carry it.
     *
     * @param expectedPoolTag the {@value #POOL_TAG_KEY} value every worker must carry, or {@code
     *     null} to skip the tag check
     */
    private void assertPoolSnapshot(
            JsonPath pending, int expectedWorkers, int expectedSlots, String expectedPoolTag) {
        Map<String, Object> cluster = pending.getMap("clusterSnapshot");
        Assertions.assertNotNull(cluster, "The response must contain a cluster snapshot");
        Assertions.assertEquals(
                expectedWorkers,
                intValue(cluster.get("workerCount")),
                "workers in the requested pool: " + cluster);
        Assertions.assertEquals(
                expectedSlots, intValue(cluster.get("totalSlots")), "pool slots: " + cluster);
        Assertions.assertEquals(
                expectedSlots,
                intValue(cluster.get("assignedSlots")) + intValue(cluster.get("freeSlots")),
                "assigned and free slots must cover the pool: " + cluster);

        List<Map<String, Object>> workers = asListOfMaps(cluster.get("workers"));
        Assertions.assertEquals(
                expectedWorkers,
                workers.size(),
                "The worker list must describe the same pool as the counts beside it: " + cluster);
        int listedSlots = 0;
        for (Map<String, Object> worker : workers) {
            listedSlots += intValue(worker.get("totalSlots"));
            if (expectedPoolTag != null) {
                Assertions.assertEquals(
                        expectedPoolTag,
                        ((Map<?, ?>) worker.get("tags")).get(POOL_TAG_KEY),
                        "Only workers carrying the requested tag may be listed: " + worker);
            }
        }
        Assertions.assertEquals(
                expectedSlots,
                listedSlots,
                "The listed workers' slots must add up to the reported pool size: " + cluster);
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
