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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobExecutionEnvironment;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.workerrestart.FinalCheckpointCloseHoldGate;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * End-to-end regression coverage for the handoff between a job that reaches its terminal state and
 * the jobs that are waiting for its fixed slots under {@link ScheduleStrategy#WAIT}.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Under the {@code WAIT} strategy the
 * coordinator keeps a queued job in {@code pendingJobQueue} and re-evaluates it every few seconds
 * through {@code JobMaster#preApplyResources}. When capacity is insufficient that pre-apply grants
 * the slots it could obtain, releases that partial grant, and only then returns {@code false}.
 * Capacity is therefore only reusable if three independent pieces keep working together: the
 * terminal pipeline really releases every fixed slot, the partial pre-apply of each waiter really
 * gives its temporarily granted slots back, and the pending-job scheduler really re-evaluates the
 * queue head after the release. Any of those paths silently leaking one slot erodes the cluster
 * capacity on every scheduler cycle, so the queued jobs end up permanently pending on an idle
 * cluster while every job still reports a valid state. A scheduler that admits two waiters at once
 * double-books the same capacity. Neither failure is visible through a single job's status, which
 * is why it needs a multi-job E2E rather than a unit test.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SeaTunnelSlotIT} covers a job that
 * is rejected for lack of slots and a job that is submitted into a cluster whose failed job already
 * released its slots. {@code PendingJobsRestIT} only reads the pending REST endpoint while one job
 * waits. A separately proposed tag-filter placement test would cover a waiter admitted when a
 * <em>new worker joins</em>; that is a capacity-growth path, not the release path this fixture
 * exercises. {@code SplitClusterPendingJobLifecycleFailoverIT} drives the queue across master
 * ownership changes. No test in the tree lets queued jobs wait for a <em>naturally finishing</em>
 * holder and verifies that the released slots admit exactly one waiter at a time, in submission
 * order, with complete output.
 *
 * <p><b>How the contract is pinned.</b> The cluster is a single in-JVM Zeta node with four fixed
 * slots (dynamic slot disabled, {@code WAIT} strategy), one fewer than the holder plus one waiter
 * require (2 + 3 = 5). The holder is a batch job with one chained source-and-sink task, i.e. two
 * task groups, whose writer parks inside {@code close()} on {@link FinalCheckpointCloseHoldGate}
 * after its last row is durable. While it is parked, two jobs with parallelism two (three task
 * groups each) are submitted. Both are reported {@code PENDING}. Only the queue head is re-applied
 * by the single-threaded pending-job scheduler: while the holder owns two slots, each head attempt
 * can obtain only two of the three slots it needs, so the partial-grant release path runs
 * repeatedly; the second waiter stays queued behind that head and is not independently retried
 * against those two spare slots. The holder is then released, and the test requires that: the
 * holder reaches {@code FINISHED}; the first waiter alone is admitted, runs, and parks both of its
 * writers in {@code close()}; the second waiter becomes the queue head and, with only one slot
 * left, its pre-apply also grants and releases a partial set, so it stays {@code PENDING} and the
 * pending count drops from two to one; after releasing the first waiter, the second one is admitted
 * and finishes; the pending count reaches zero; and all three jobs wrote exactly their expected
 * number of rows, proving the admitted jobs really executed instead of being duplicated or
 * re-submitted.
 */
@Slf4j
public class WaitStrategyQueuedJobHandoffIT {

    /** Batch template with a single chained source-and-sink task that can park in close(). */
    private static final String HOLD_SINK_TEMPLATE =
            "cluster_batch_fake_to_close_hold_sink_template.conf";

    private static final String DYNAMIC_HOLD_KEY = "dynamic_hold_key";
    private static final String DYNAMIC_OUTPUT_PATH = "dynamic_output_path";
    private static final String DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM =
            "dynamic_test_row_num_per_parallelism";
    private static final String DYNAMIC_TEST_PARALLELISM = "dynamic_test_parallelism";

    /**
     * Rows produced by every source reader; large enough that a replay is visible in the output.
     */
    private static final long ROWS_PER_READER = 20L;

    /**
     * Parallelism of the holder: one split enumerator plus one chained source-and-sink task, so it
     * owns two fixed slots.
     */
    private static final int HOLDER_PARALLELISM = 1;

    /**
     * Parallelism of each waiter: one split enumerator plus two chained tasks, so it needs three
     * fixed slots. Against a four-slot worker the holder leaves room for only two of them, which is
     * what drives the partial-grant release path on every pending-scheduler cycle.
     */
    private static final int WAITER_PARALLELISM = 2;

    /**
     * Fixed slots of the single worker: one fewer than the holder plus one waiter need (2 + 3 = 5),
     * which is what leaves every pre-apply partially grantable but never complete.
     */
    private static final int SLOT_NUM = 4;

    /** Upper bound to wait for the submitted jobs to reach a given status. */
    private static final long JOB_STATUS_TIMEOUT_SECONDS = 120L;

    /** Upper bound to wait for a job's writers to park inside close(). */
    private static final long CLOSE_WINDOW_TIMEOUT_MINUTES = 3L;

    /**
     * How long a waiter must stay PENDING while the holder keeps the capacity. Longer than one
     * pending-scheduler retry cycle (3s) so several partial pre-applies run and are released.
     */
    private static final long PENDING_STABILITY_MILLIS = 8_000L;

    /** Status polling interval while a stability window is being verified. */
    private static final long STABILITY_POLL_MILLIS = 500L;

    /** Deadline for a single master-bound client call. */
    private static final long CLIENT_CALL_TIMEOUT_SECONDS = 30L;

    /** Deadline for one teardown cancellation request. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testQueuedJobsHandOffAsCapacityIsReleased() throws Exception {
        String testCaseName = "testQueuedJobsHandOffAsCapacityIsReleased";
        String clusterName = "WaitStrategyQueuedJobHandoffIT_" + System.currentTimeMillis();
        String holderKey = testCaseName + "-holder-" + System.nanoTime();
        String firstWaiterKey = testCaseName + "-first-" + System.nanoTime();
        String secondWaiterKey = testCaseName + "-second-" + System.nanoTime();
        Path holderOutput = Files.createTempDirectory("wait-handoff-holder-");
        Path firstWaiterOutput = Files.createTempDirectory("wait-handoff-first-");
        Path secondWaiterOutput = Files.createTempDirectory("wait-handoff-second-");
        Path clusterCheckpointDir = Files.createTempDirectory("wait-handoff-checkpoints-");

        ExecutorService clientCalls = newClientCallExecutor();
        FinalCheckpointCloseHoldGate.arm(holderKey);
        FinalCheckpointCloseHoldGate.arm(firstWaiterKey);
        FinalCheckpointCloseHoldGate.arm(secondWaiterKey);

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy holder = null;
        ClientJobProxy firstWaiter = null;
        ClientJobProxy secondWaiter = null;
        try {
            SeaTunnelConfig seaTunnelConfig = getSeaTunnelConfig(clusterName, clusterCheckpointDir);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
            engineClient = new SeaTunnelClient(clientConfig);

            // The holder takes two slots and parks inside close(), so its last row is durable and
            // its final checkpoint completed while it still owns the capacity.
            holder =
                    submitJob(
                            engineClient,
                            seaTunnelConfig,
                            renderHoldJobConf(
                                    testCaseName + "-holder",
                                    holderKey,
                                    holderOutput,
                                    HOLDER_PARALLELISM),
                            testCaseName + "-holder");
            awaitJobStatus(clientCalls, holder, JobStatus.RUNNING);
            awaitClosingWriters(
                    clientCalls, holder, holderKey, HOLDER_PARALLELISM, JobStatus.RUNNING);

            // Two three-slot jobs are submitted while the holder occupies two of the four slots.
            // Each attempt can obtain only the two remaining slots, exercise the partial-grant
            // release, and has to stay queued.
            firstWaiter =
                    submitJob(
                            engineClient,
                            seaTunnelConfig,
                            renderHoldJobConf(
                                    testCaseName + "-first",
                                    firstWaiterKey,
                                    firstWaiterOutput,
                                    WAITER_PARALLELISM),
                            testCaseName + "-first");
            awaitJobStatus(clientCalls, firstWaiter, JobStatus.PENDING);
            secondWaiter =
                    submitJob(
                            engineClient,
                            seaTunnelConfig,
                            renderHoldJobConf(
                                    testCaseName + "-second",
                                    secondWaiterKey,
                                    secondWaiterOutput,
                                    WAITER_PARALLELISM),
                            testCaseName + "-second");
            awaitJobStatus(clientCalls, secondWaiter, JobStatus.PENDING);

            Assertions.assertEquals(
                    2,
                    pendingJobCount(node),
                    "Both jobs submitted behind a full cluster must be counted as pending");
            assertHeldWhileQueued(
                    clientCalls, holder, holderKey, HOLDER_PARALLELISM, firstWaiter, secondWaiter);

            // Releasing the holder must hand the capacity to exactly one waiter: the head of the
            // queue. The second waiter must stay pending instead of double-booking the same slots.
            FinalCheckpointCloseHoldGate.release(holderKey);
            awaitJobStatus(clientCalls, holder, JobStatus.FINISHED);
            awaitJobStatus(clientCalls, firstWaiter, JobStatus.RUNNING);
            awaitClosingWriters(
                    clientCalls,
                    firstWaiter,
                    firstWaiterKey,
                    WAITER_PARALLELISM,
                    JobStatus.RUNNING);

            Assertions.assertEquals(
                    1,
                    pendingJobCount(node),
                    "Admitting the queue head must leave the second waiter queued");
            assertHeldWhileQueued(
                    clientCalls,
                    firstWaiter,
                    firstWaiterKey,
                    WAITER_PARALLELISM,
                    secondWaiter,
                    null);

            // Releasing the first waiter must pass the capacity to the remaining waiter.
            FinalCheckpointCloseHoldGate.release(firstWaiterKey);
            awaitJobStatus(clientCalls, firstWaiter, JobStatus.FINISHED);
            awaitJobStatus(clientCalls, secondWaiter, JobStatus.RUNNING);
            awaitClosingWriters(
                    clientCalls,
                    secondWaiter,
                    secondWaiterKey,
                    WAITER_PARALLELISM,
                    JobStatus.RUNNING);

            Assertions.assertEquals(
                    0, pendingJobCount(node), "The pending queue must drain after the handoffs");

            FinalCheckpointCloseHoldGate.release(secondWaiterKey);
            awaitJobStatus(clientCalls, secondWaiter, JobStatus.FINISHED);

            // The admitted jobs must have executed their own plan exactly once, not been replaced
            // by a duplicate deployment.
            Assertions.assertEquals(
                    ROWS_PER_READER * HOLDER_PARALLELISM,
                    FileUtils.getFileLineNumberFromDir(holderOutput.toString()),
                    "The holder must write every row exactly once");
            Assertions.assertEquals(
                    ROWS_PER_READER * WAITER_PARALLELISM,
                    FileUtils.getFileLineNumberFromDir(firstWaiterOutput.toString()),
                    "The first waiter must write every row exactly once");
            Assertions.assertEquals(
                    ROWS_PER_READER * WAITER_PARALLELISM,
                    FileUtils.getFileLineNumberFromDir(secondWaiterOutput.toString()),
                    "The second waiter must write every row exactly once");
        } finally {
            // Release the holds before cancelling: a held writer swallows interrupts by design, so
            // cancelling first could keep the job alive until the gate's own deadline.
            FinalCheckpointCloseHoldGate.clear(holderKey);
            FinalCheckpointCloseHoldGate.clear(firstWaiterKey);
            FinalCheckpointCloseHoldGate.clear(secondWaiterKey);
            cancelQuietly(clientCalls, secondWaiter);
            cancelQuietly(clientCalls, firstWaiter);
            cancelQuietly(clientCalls, holder);
            closeQuietly(engineClient);
            shutdownQuietly(node);
            clientCalls.shutdownNow();
        }
    }

    /**
     * Verifies, for a full stability window, that the running job stays {@code RUNNING} with all of
     * its writers parked in close() while the queued job stays {@code PENDING}. The second queued
     * job is optional so the same helper can verify the single-waiter phase after the first
     * handoff.
     */
    private static void assertHeldWhileQueued(
            ExecutorService clientCalls,
            ClientJobProxy runningJob,
            String runningHoldKey,
            int runningParallelism,
            ClientJobProxy queuedJob,
            ClientJobProxy secondQueuedJob) {
        long deadline = System.currentTimeMillis() + PENDING_STABILITY_MILLIS;
        while (System.currentTimeMillis() < deadline) {
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    jobStatusWithinDeadline(clientCalls, runningJob),
                    "The slot holder must keep running while it holds its writers");
            Assertions.assertEquals(
                    runningParallelism,
                    FinalCheckpointCloseHoldGate.holdingWriters(runningHoldKey),
                    "The slot holder must stay parked inside the sink close()");
            Assertions.assertEquals(
                    JobStatus.PENDING,
                    jobStatusWithinDeadline(clientCalls, queuedJob),
                    "A job that cannot obtain its slots must stay queued, not fail or start");
            if (secondQueuedJob != null) {
                Assertions.assertEquals(
                        JobStatus.PENDING,
                        jobStatusWithinDeadline(clientCalls, secondQueuedJob),
                        "Every job behind a full cluster must stay queued");
            }
            sleep(STABILITY_POLL_MILLIS);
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
                                        "Waiting for job "
                                                + jobProxy.getJobId()
                                                + " to reach "
                                                + expected));
    }

    /**
     * Waits until every writer of the job is parked inside close(). This is the observable point
     * where the job has consumed all of its rows and owns its slots, without a fixed sleep.
     */
    private static void awaitClosingWriters(
            ExecutorService clientCalls,
            ClientJobProxy jobProxy,
            String holdKey,
            int expectedWriters,
            JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(CLOSE_WINDOW_TIMEOUT_MINUTES, TimeUnit.MINUTES)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertEquals(
                                    expectedWriters,
                                    FinalCheckpointCloseHoldGate.holdingWriters(holdKey),
                                    "Not every job writer is parked in close() yet");
                            Assertions.assertEquals(
                                    expectedStatus,
                                    jobStatusWithinDeadline(clientCalls, jobProxy),
                                    "The parked job must stay in the expected status");
                        });
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            String confPath,
            String jobName) {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(confPath, jobConfig, seaTunnelConfig);
        try {
            return environment.execute();
        } catch (ExecutionException e) {
            throw new AssertionError("Submitting job " + jobName + " failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Submitting job " + jobName + " was interrupted", e);
        }
    }

    /**
     * Renders a batch job whose chained tasks park in the sink writer's close() on the given hold
     * key. The output directory receives one file per writer instance.
     */
    private static String renderHoldJobConf(
            String testCaseName, String holdKey, Path outputPath, int parallelism)
            throws IOException {
        Map<String, String> values = new HashMap<>();
        values.put(DYNAMIC_HOLD_KEY, holdKey);
        values.put(DYNAMIC_OUTPUT_PATH, outputPath.toString());
        values.put(DYNAMIC_TEST_ROW_NUM_PER_PARALLELISM, String.valueOf(ROWS_PER_READER));
        values.put(DYNAMIC_TEST_PARALLELISM, String.valueOf(parallelism));

        String targetPath =
                File.separator
                        + "tmp"
                        + File.separator
                        + "test_conf"
                        + File.separator
                        + testCaseName
                        + ".conf";
        TestUtils.createTestConfigFileFromTemplate(HOLD_SINK_TEMPLATE, values, targetPath);
        return targetPath;
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String clusterName, Path checkpointDir) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(TestUtils.getClusterName(clusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots make the cluster capacity a hard ceiling, which is what forces the WAIT
        // strategy to queue the followers instead of overcommitting the worker.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(SLOT_NUM);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        // Keep every checkpoint of this short test so retention cleanup cannot race the handoff.
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put("namespace", checkpointDir.toString());
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setMaxRetainedCheckpoints(50);
        return seaTunnelConfig;
    }

    private static int pendingJobCount(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        Assertions.assertNotNull(
                server.getCoordinatorService(), "The coordinator service is not active yet");
        return server.getCoordinatorService().getPendingJobCount();
    }

    private static JobStatus jobStatusWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy jobProxy) {
        return callWithinDeadline(
                clientCalls,
                "status of job " + jobProxy.getJobId(),
                CLIENT_CALL_TIMEOUT_SECONDS,
                jobProxy::getJobStatus);
    }

    private static <T> T callWithinDeadline(
            ExecutorService executor, String what, long timeoutSeconds, Callable<T> call) {
        Future<T> future = executor.submit(call);
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError(
                    "The "
                            + what
                            + " did not complete within "
                            + timeoutSeconds
                            + " seconds, so the scheduling contract cannot be observed",
                    e);
        } catch (ExecutionException e) {
            throw new AssertionError("The " + what + " failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Waiting for the " + what + " was interrupted", e);
        }
    }

    private static ExecutorService newClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread = new Thread(runnable, "wait-handoff-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Cancels a job with a bounded request. A held writer can outlive a cancel request, so this is
     * best effort by design and must never mask the original failure or skip the remaining cleanup.
     */
    private static void cancelQuietly(ExecutorService clientCalls, ClientJobProxy jobProxy) {
        if (jobProxy == null) {
            return;
        }
        cleanupQuietly(
                "cancel job " + jobProxy.getJobId(),
                () ->
                        callWithinDeadline(
                                clientCalls,
                                "cancellation of job " + jobProxy.getJobId(),
                                CANCEL_TIMEOUT_SECONDS,
                                () -> {
                                    jobProxy.cancelJob();
                                    return null;
                                }));
    }

    private static void closeQuietly(SeaTunnelClient engineClient) {
        if (engineClient == null) {
            return;
        }
        cleanupQuietly("close the engine client", engineClient::close);
    }

    private static void shutdownQuietly(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        cleanupQuietly("shut down the engine node", node::shutdown);
    }

    private static void cleanupQuietly(String step, Executable executable) {
        try {
            executable.execute();
        } catch (Throwable t) {
            log.warn("Cleanup step '{}' failed: {}", step, t.getMessage());
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError("The stability window was interrupted", e);
        }
    }
}
