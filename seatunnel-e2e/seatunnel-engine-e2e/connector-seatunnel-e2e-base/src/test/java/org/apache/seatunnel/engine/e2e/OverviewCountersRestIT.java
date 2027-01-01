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
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.e2e.failedjobrestore.FailOnceSinkWriter;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.rest.RestConstant;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.json.JsonValue;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * End-to-end regression coverage for the engine counters behind {@code GET /overview} on a split
 * Zeta cluster.
 *
 * <p>The overview payload is the operator-facing answer to "how big is this cluster and what is it
 * doing": how many workers and slots it has, how many of those slots are still free, how many jobs
 * are queued, and how many jobs already ended as {@code FINISHED}, {@code FAILED} or {@code
 * CANCELED}. Those numbers come from three different owners - the resource manager (workers and
 * slots), the coordinator's pending queue and running-job map (running and pending), and the
 * retained finished-job map (terminal buckets) - and no single unit test can prove that the three
 * stay consistent with each other while real jobs move through their lifecycle.
 *
 * <p>Four independent pieces can silently rot, and none of them is covered by an E2E today:
 *
 * <ul>
 *   <li>bookkeeping: the four job buckets must describe exactly the jobs that exist. A slot-owning
 *       job is running, a capacity-blocked job is pending and owns no slot, and a job only enters
 *       the terminal bucket that matches how it ended - it must never be counted twice or land in a
 *       bucket it never reached;
 *   <li>resources: {@code totalSlot}, {@code unassignedSlot} and {@code workers} must follow real
 *       slot ownership of that same cluster instead of a stale snapshot;
 *   <li>forwarding: every member must answer with the active master's view, so an operator can
 *       query any node without knowing which one is active;
 *   <li>failover: after a master switch the surviving master must keep serving every counter the
 *       previous master reported (the retained terminal records live in a distributed map), and new
 *       jobs terminated on the new master must be added exactly once to those counters.
 * </ul>
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code RestApiIT} reads only the
 * checkpoint overview under {@code /jobs/checkpoints}, {@code BasicAuthenticationIT} only checks
 * that {@code /overview} sits behind the authentication filter, and {@code
 * CheckpointMonitorStartupRaceIT} only pings the endpoint while asserting the checkpoint-monitor
 * startup race, so no E2E asserts a single engine counter. The unit test that covers the
 * aggregation ({@code JobHistoryServiceJobCountTest}) stops at the distributed-map boundary and
 * never sees a pending queue, a terminal bucket and a master switch interact.
 *
 * <p>The test builds a real three-member split cluster (two masters, one fixed-slot worker), drives
 * a STREAMING holder, a queued second holder, a BATCH job that finishes and a streaming job whose
 * sink deliberately fails, then shuts the active master down and continues with one more job. Every
 * assertion is about engine scheduling, job state and resource accounting; the connectors are only
 * fixtures and no connector, transform or SQL semantics are asserted.
 */
@Slf4j
public class OverviewCountersRestIT {

    private static final String HOLDER_CONF = "overview/stream_fake_to_console_holder.conf";

    private static final String BATCH_CONF = "overview/batch_fake_to_console.conf";

    private static final String FAIL_CONF = "overview/stream_fake_to_fail_once_sink.conf";

    /** Two masters and one worker must converge before the test starts. */
    private static final long CLUSTER_READY_TIMEOUT_SECONDS = 60;

    /** Jetty has to be reachable on every member before the REST assertions start. */
    private static final long JETTY_READY_TIMEOUT_SECONDS = 60;

    /** Bound for every counter change to become visible through the overview endpoint. */
    private static final long OVERVIEW_TIMEOUT_SECONDS = 90;

    /** Bound for a job to reach the expected state after submission or after a master failover. */
    private static final long JOB_STATE_TIMEOUT_SECONDS = 180;

    /** A fixed slot pool of this size is exactly the footprint of one fixture pipeline. */
    private static final int FIXED_SLOT_NUM = 2;

    /** Bound for a cancel RPC so a stalled reply cannot hold the test before the status wait. */
    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    /**
     * The shared test {@code seatunnel.yaml} keeps finished-job records for one minute only. This
     * test reads those records again after a master switch, so it pins a longer retention on its
     * own cluster instead of depending on the shared default.
     */
    private static final int FINISHED_JOB_EXPIRE_MINUTES = 10;

    @Test
    public void testOverviewCountersFollowJobLifecycleAcrossMasterSwitch() throws Exception {
        String testCaseName = "testOverviewCountersFollowJobLifecycleAcrossMasterSwitch";
        String clusterName = TestUtils.getClusterName("OverviewCountersRestIT");

        HazelcastInstanceImpl masterNode1 = null;
        HazelcastInstanceImpl masterNode2 = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient engineClient = null;

        int master1HttpPort = getAvailablePort();
        int master2HttpPort = getAvailablePort();
        int workerHttpPort = getAvailablePort();

        try {
            SeaTunnelConfig masterNode1Config = buildNodeConfig(clusterName, master1HttpPort);
            SeaTunnelConfig masterNode2Config = buildNodeConfig(clusterName, master2HttpPort);
            SeaTunnelConfig workerNodeConfig = buildNodeConfig(clusterName, workerHttpPort);
            workerNodeConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOT_NUM);

            masterNode1 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode1Config);
            masterNode2 = SeaTunnelServerStarter.createMasterHazelcastInstance(masterNode2Config);
            workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerNodeConfig);

            HazelcastInstanceImpl finalWorkerNode = workerNode;
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            3,
                                            finalWorkerNode.getCluster().getMembers().size(),
                                            "two masters and one worker must form one cluster"));

            awaitJetty(master1HttpPort);
            awaitJetty(master2HttpPort);
            awaitJetty(workerHttpPort);

            Common.setDeployMode(DeployMode.CLUSTER);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(clusterName);
            engineClient = new SeaTunnelClient(clientConfig);

            HazelcastInstanceImpl activeMaster = waitAndFindActiveMaster(masterNode1, masterNode2);
            HazelcastInstanceImpl standbyMaster =
                    activeMaster == masterNode1 ? masterNode2 : masterNode1;
            int activeHttpPort = activeMaster == masterNode1 ? master1HttpPort : master2HttpPort;
            int standbyHttpPort = activeMaster == masterNode1 ? master2HttpPort : master1HttpPort;

            // ---------------------------------------------------------------------------------
            // 1. A converged idle cluster: one worker, its whole fixed pool free, no jobs at all.
            // ---------------------------------------------------------------------------------
            awaitCounters(
                    activeHttpPort,
                    "idle cluster",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(0, 0, 0));

            // Every member must answer with the active master's view, so an operator can query any
            // node without knowing which one owns the coordinator.
            assertOverviewEquals(
                    fetchOverview(standbyHttpPort),
                    fetchOverview(activeHttpPort),
                    "the standby master must forward the overview read to the active master");
            assertOverviewEquals(
                    fetchOverview(workerHttpPort),
                    fetchOverview(activeHttpPort),
                    "the worker must forward the overview read to the active master");

            // ---------------------------------------------------------------------------------
            // 2. A slot-owning job is running; a second identical job can only queue.
            // ---------------------------------------------------------------------------------
            JobConfig holderConfig = new JobConfig();
            holderConfig.setName(testCaseName + "_holder");
            ClientJobProxy holder =
                    submitJob(engineClient, masterNode1Config, holderConfig, HOLDER_CONF);
            awaitJobStatus(holder, JobStatus.RUNNING);
            awaitCounters(
                    activeHttpPort,
                    "one running holder",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, 0)
                            .running(1)
                            .pending(0)
                            .terminal(0, 0, 0));

            JobConfig queuedConfig = new JobConfig();
            queuedConfig.setName(testCaseName + "_queued");
            ClientJobProxy queued =
                    submitJob(engineClient, masterNode1Config, queuedConfig, HOLDER_CONF);
            Assertions.assertTrue(
                    holder.getJobId() != queued.getJobId(),
                    "the queued job must be a distinct job");
            awaitJobStatus(queued, JobStatus.PENDING);

            // A capacity-blocked job owns nothing: it must be reported as pending, must not take a
            // slot away from the running job, and must not be counted as finished in any bucket.
            //
            // The overview "running" counter deliberately reports every job that has not reached a
            // terminal state (the same filter /running-jobs applies), so the queued job is counted
            // there as well and pendingJobs is the exact size of the queue. Pinning both numbers
            // keeps the two counters from silently collapsing into each other.
            awaitCounters(
                    activeHttpPort,
                    "holder running and second job queued",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, 0)
                            .running(2)
                            .pending(1)
                            .terminal(0, 0, 0));

            // ---------------------------------------------------------------------------------
            // 3. Releasing the pool hands it to the queued job and counts the first cancellation.
            // ---------------------------------------------------------------------------------
            cancelJobWithDeadline(holder);
            awaitJobStatus(holder, JobStatus.CANCELED);
            awaitJobStatus(queued, JobStatus.RUNNING);
            awaitCounters(
                    activeHttpPort,
                    "queued job admitted after cancelling the holder",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, 0)
                            .running(1)
                            .pending(0)
                            .terminal(0, 0, 1));

            cancelJobWithDeadline(queued);
            awaitJobStatus(queued, JobStatus.CANCELED);
            awaitCounters(
                    activeHttpPort,
                    "both streaming jobs cancelled",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(0, 0, 2));

            // ---------------------------------------------------------------------------------
            // 4. A BATCH job that ends by itself lands in the finished bucket and frees the pool.
            // ---------------------------------------------------------------------------------
            JobConfig batchConfig = new JobConfig();
            batchConfig.setName(testCaseName + "_batch");
            ClientJobProxy batch =
                    submitJob(engineClient, masterNode1Config, batchConfig, BATCH_CONF);
            awaitJobStatus(batch, JobStatus.FINISHED);
            awaitCounters(
                    activeHttpPort,
                    "batch job finished",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(1, 0, 2));

            // ---------------------------------------------------------------------------------
            // 5. A job that fails must be counted as failed only, never as finished or cancelled.
            // ---------------------------------------------------------------------------------
            FailOnceSinkWriter.reset();
            FailOnceSinkWriter.armAfter(1);
            JobConfig failConfig = new JobConfig();
            failConfig.setName(testCaseName + "_failed");
            ClientJobProxy failed =
                    submitJob(engineClient, masterNode1Config, failConfig, FAIL_CONF);
            awaitJobStatus(failed, JobStatus.FAILED);
            // A startup or connector failure would also leave the job FAILED, so require the
            // failure the fixture injected: the arm set here must be consumed by exactly one write
            // instead of staying armed for whatever runs next.
            Assertions.assertEquals(
                    1,
                    FailOnceSinkWriter.injectedFailureCount(),
                    "the failed job must end on the failure injected by the fixture, but the fixture"
                            + " recorded "
                            + FailOnceSinkWriter.injectedFailureCount()
                            + " injected failures");
            awaitCounters(
                    activeHttpPort,
                    "job failed",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(1, 1, 2));

            // ---------------------------------------------------------------------------------
            // 6. The active master is lost: every counter must survive on the new master.
            // ---------------------------------------------------------------------------------
            activeMaster.shutdown();
            awaitCoordinatorActive(standbyMaster);
            Awaitility.await()
                    .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2,
                                            standbyMaster.getCluster().getMembers().size(),
                                            "the survivor and the worker must remain in the"
                                                    + " cluster"));

            awaitCounters(
                    standbyHttpPort,
                    "terminal job counters after a master switch",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(1, 1, 2));

            // The worker's own REST port must keep forwarding to the new master and return the same
            // view, so the switch did not leave a node serving a stale master.
            assertOverviewEquals(
                    fetchOverview(workerHttpPort),
                    fetchOverview(standbyHttpPort),
                    "the worker must forward the overview read to the new master after the switch");

            // ---------------------------------------------------------------------------------
            // 7. A job terminated on the new master is added exactly once to the terminal bucket.
            // ---------------------------------------------------------------------------------
            JobConfig afterSwitchConfig = new JobConfig();
            afterSwitchConfig.setName(testCaseName + "_after_switch");
            ClientJobProxy afterSwitch =
                    submitJob(engineClient, masterNode1Config, afterSwitchConfig, HOLDER_CONF);
            awaitJobStatus(afterSwitch, JobStatus.RUNNING);
            awaitCounters(
                    standbyHttpPort,
                    "job running on the new master",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, 0)
                            .running(1)
                            .pending(0)
                            .terminal(1, 1, 2));

            // The worker must forward the counters the post-switch job just changed, not a cached
            // view of the pre-switch snapshot: the pre-switch state had the pool free and no job
            // running, while this state has both slots owned by the running job.
            awaitCounters(
                    workerHttpPort,
                    "worker forwards the counters changed by the post-switch job",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, 0)
                            .running(1)
                            .pending(0)
                            .terminal(1, 1, 2));

            cancelJobWithDeadline(afterSwitch);
            awaitJobStatus(afterSwitch, JobStatus.CANCELED);
            awaitCounters(
                    standbyHttpPort,
                    "cancellation counted once on the new master",
                    new Counters(1)
                            .slots(FIXED_SLOT_NUM, FIXED_SLOT_NUM)
                            .running(0)
                            .pending(0)
                            .terminal(1, 1, 3));
        } finally {
            // Every started resource gets its own cleanup attempt: a failure while closing the
            // client or one member must not skip the remaining shutdowns.
            if (engineClient != null) {
                try {
                    engineClient.close();
                } catch (Throwable t) {
                    log.warn("Engine client did not close cleanly", t);
                }
            }
            shutdown(workerNode);
            shutdown(masterNode1);
            shutdown(masterNode2);
            // The fail-once fixture is shared with the other engine ITs of this module, so an arm
            // left behind here would make the next test fail for the wrong reason.
            FailOnceSinkWriter.reset();
        }
    }

    /**
     * Cancels a job with a fixture-owned deadline. {@link ClientJobProxy#cancelJob()} joins the
     * coordinator RPC, so a stalled reply would otherwise hold the test before the bounded status
     * wait even starts.
     */
    private static void cancelJobWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> cancel = executor.submit(job::cancelJob);
            cancel.get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    private static void shutdown(HazelcastInstanceImpl node) {
        if (node == null) {
            return;
        }
        try {
            if (node.getLifecycleService().isRunning()) {
                node.shutdown();
            }
        } catch (Throwable t) {
            log.warn("Member did not shut down cleanly", t);
        }
    }

    private static SeaTunnelConfig buildNodeConfig(String clusterName, int httpPort) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.getHazelcastConfig().setClusterName(clusterName);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig.getEngineConfig().setHistoryJobExpireMinutes(FINISHED_JOB_EXPIRE_MINUTES);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        return seaTunnelConfig;
    }

    private static int getAvailablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void awaitJetty(int httpPort) {
        Awaitility.await()
                .atMost(JETTY_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            int status;
                            try {
                                status = httpGet(httpPort, RestConstant.REST_URL_OVERVIEW).status;
                            } catch (IOException e) {
                                // The member is still binding its connector; a refused connection
                                // here is a retry, not a failure of the contract under test.
                                throw new AssertionError(
                                        "Jetty is not reachable on port "
                                                + httpPort
                                                + " yet: "
                                                + e.getMessage(),
                                        e);
                            }
                            Assertions.assertEquals(
                                    200,
                                    status,
                                    "Jetty must answer the overview endpoint on port " + httpPort);
                        });
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient engineClient,
            SeaTunnelConfig seaTunnelConfig,
            JobConfig jobConfig,
            String confFile) {
        ClientJobExecutionEnvironment executionEnvironment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, seaTunnelConfig);
        try {
            return executionEnvironment.execute();
        } catch (ExecutionException e) {
            throw new RuntimeException("Failed to submit job " + jobConfig.getName(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted when submitting job " + jobConfig.getName(), e);
        }
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        safeJobStatus(job),
                                        "job "
                                                + job.getJobId()
                                                + " did not reach "
                                                + expectedStatus));
    }

    /**
     * Reads a job status without letting the transient client reconnection during a master switch
     * abort the Awaitility poll: Awaitility only retries {@link AssertionError}s.
     */
    private static JobStatus safeJobStatus(ClientJobProxy job) {
        try {
            return job.getJobStatus();
        } catch (RuntimeException e) {
            log.info("Job {} status is not readable yet: {}", job.getJobId(), e.getMessage());
            return null;
        }
    }

    private static HazelcastInstanceImpl waitAndFindActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        final HazelcastInstanceImpl[] activeMasterRef = new HazelcastInstanceImpl[1];
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            activeMasterRef[0] = findActiveMaster(masterNode1, masterNode2);
                            Assertions.assertNotNull(
                                    activeMasterRef[0],
                                    "the cluster must have exactly one active coordinator");
                        });
        return activeMasterRef[0];
    }

    private static HazelcastInstanceImpl findActiveMaster(
            HazelcastInstanceImpl masterNode1, HazelcastInstanceImpl masterNode2) {
        if (isCoordinatorActive(masterNode1)) {
            return masterNode1;
        }
        if (isCoordinatorActive(masterNode2)) {
            return masterNode2;
        }
        return null;
    }

    private static boolean isCoordinatorActive(HazelcastInstanceImpl node) {
        if (node == null || !node.getLifecycleService().isRunning()) {
            return false;
        }
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        try {
            return server.getCoordinatorService().isCoordinatorActive();
        } catch (SeaTunnelEngineException e) {
            return false;
        }
    }

    private static void awaitCoordinatorActive(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_READY_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertTrue(node.getLifecycleService().isRunning());
                            Assertions.assertTrue(
                                    isCoordinatorActive(node),
                                    "the standby master must take over the coordinator");
                        });
    }

    /**
     * Polls the endpoint until the whole expected counter snapshot matches.
     *
     * <p>The counters are asserted together because each of them alone can look plausible while
     * describing a different moment of the lifecycle.
     */
    private static void awaitCounters(int httpPort, String leg, Counters expected) {
        Awaitility.await()
                .atMost(OVERVIEW_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Overview overview = tryFetchOverview(httpPort);
                            Assertions.assertNotNull(
                                    overview,
                                    "GET /overview on port "
                                            + httpPort
                                            + " must answer with a readable payload ("
                                            + leg
                                            + ")");
                            expected.verify(leg, overview);
                        });
    }

    private static void assertOverviewEquals(Overview actual, Overview expected, String message) {
        Assertions.assertEquals(expected.workers, actual.workers, message);
        Assertions.assertEquals(expected.totalSlot, actual.totalSlot, message);
        Assertions.assertEquals(expected.unassignedSlot, actual.unassignedSlot, message);
        Assertions.assertEquals(expected.runningJobs, actual.runningJobs, message);
        Assertions.assertEquals(expected.pendingJobs, actual.pendingJobs, message);
        Assertions.assertEquals(expected.finishedJobs, actual.finishedJobs, message);
        Assertions.assertEquals(expected.failedJobs, actual.failedJobs, message);
        Assertions.assertEquals(expected.cancelledJobs, actual.cancelledJobs, message);
    }

    private static Overview tryFetchOverview(int httpPort) {
        try {
            HttpResult result = httpGet(httpPort, RestConstant.REST_URL_OVERVIEW);
            if (result.status != 200) {
                System.out.println(
                        "OVERVIEW DEBUG port="
                                + httpPort
                                + " status="
                                + result.status
                                + " body="
                                + result.body);
                return null;
            }
            System.out.println("OVERVIEW DEBUG port=" + httpPort + " body=" + result.body);
            return Overview.parse(result.body);
        } catch (IOException | RuntimeException e) {
            System.out.println("OVERVIEW DEBUG port=" + httpPort + " failure=" + e);
            return null;
        }
    }

    private static Overview fetchOverview(int httpPort) {
        HttpResult result;
        try {
            result = httpGet(httpPort, RestConstant.REST_URL_OVERVIEW);
        } catch (IOException e) {
            throw new IllegalStateException("GET /overview on port " + httpPort + " failed", e);
        }
        Assertions.assertEquals(
                200,
                result.status,
                "GET /overview must answer with 200, but returned "
                        + result.status
                        + " and body "
                        + result.body);
        return Overview.parse(result.body);
    }

    private static HttpResult httpGet(int httpPort, String path) throws IOException {
        HttpURLConnection connection = null;
        try {
            connection =
                    (HttpURLConnection)
                            new URL("http://localhost:" + httpPort + path).openConnection();
            connection.setRequestMethod("GET");
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(10000);
            int status = connection.getResponseCode();
            InputStream stream =
                    status >= 400 ? connection.getErrorStream() : connection.getInputStream();
            return new HttpResult(status, readFully(stream));
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }

    private static String readFully(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        try (InputStream input = stream;
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int read;
            while ((read = input.read(buffer)) != -1) {
                output.write(buffer, 0, read);
            }
            return new String(output.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static final class HttpResult {
        private final int status;
        private final String body;

        private HttpResult(int status, String body) {
            this.status = status;
            this.body = body;
        }
    }

    /** Parsed view of the engine counters reported by one {@code GET /overview} response. */
    private static final class Overview {
        private final int workers;
        private final int totalSlot;
        private final int unassignedSlot;
        private final long runningJobs;
        private final long pendingJobs;
        private final long finishedJobs;
        private final long failedJobs;
        private final long cancelledJobs;

        private Overview(
                int workers,
                int totalSlot,
                int unassignedSlot,
                long runningJobs,
                long pendingJobs,
                long finishedJobs,
                long failedJobs,
                long cancelledJobs) {
            this.workers = workers;
            this.totalSlot = totalSlot;
            this.unassignedSlot = unassignedSlot;
            this.runningJobs = runningJobs;
            this.pendingJobs = pendingJobs;
            this.finishedJobs = finishedJobs;
            this.failedJobs = failedJobs;
            this.cancelledJobs = cancelledJobs;
        }

        private static Overview parse(String body) {
            JsonObject json = Json.parse(body).asObject();
            return new Overview(
                    asInt(json, "workers"),
                    asInt(json, "totalSlot"),
                    asInt(json, "unassignedSlot"),
                    asLong(json, "runningJobs"),
                    asLong(json, "pendingJobs"),
                    asLong(json, "finishedJobs"),
                    asLong(json, "failedJobs"),
                    asLong(json, "cancelledJobs"));
        }

        /**
         * Reads a counter from the payload. The endpoint serializes the engine counters through the
         * REST JSON helper, which renders every value as a string, so both forms are accepted.
         */
        private static int asInt(JsonObject json, String name) {
            JsonValue value = json.get(name);
            Assertions.assertNotNull(value, "the overview payload must contain " + name);
            return value.isNumber() ? value.asInt() : Integer.parseInt(value.asString());
        }

        private static long asLong(JsonObject json, String name) {
            JsonValue value = json.get(name);
            Assertions.assertNotNull(value, "the overview payload must contain " + name);
            return value.isNumber() ? value.asLong() : Long.parseLong(value.asString());
        }

        @Override
        public String toString() {
            return "workers="
                    + workers
                    + ", totalSlot="
                    + totalSlot
                    + ", unassignedSlot="
                    + unassignedSlot
                    + ", runningJobs="
                    + runningJobs
                    + ", pendingJobs="
                    + pendingJobs
                    + ", finishedJobs="
                    + finishedJobs
                    + ", failedJobs="
                    + failedJobs
                    + ", cancelledJobs="
                    + cancelledJobs;
        }
    }

    /**
     * Fluent expected snapshot. A counter is only asserted once the test has pinned it, so a leg
     * can describe just the part of the lifecycle it is about while every other counter stays
     * checked by the legs that do pin it.
     */
    private static final class Counters {
        private final int workers;
        private int totalSlot = NOT_PINNED;
        private int unassignedSlot = NOT_PINNED;
        private long runningJobs = NOT_PINNED;
        private long pendingJobs = NOT_PINNED;
        private long finishedJobs = NOT_PINNED;
        private long failedJobs = NOT_PINNED;
        private long cancelledJobs = NOT_PINNED;

        private static final int NOT_PINNED = Integer.MIN_VALUE;

        private Counters(int workers) {
            this.workers = workers;
        }

        private Counters slots(int totalSlot, int unassignedSlot) {
            this.totalSlot = totalSlot;
            this.unassignedSlot = unassignedSlot;
            return this;
        }

        private Counters running(long runningJobs) {
            this.runningJobs = runningJobs;
            return this;
        }

        private Counters pending(long pendingJobs) {
            this.pendingJobs = pendingJobs;
            return this;
        }

        private Counters terminal(long finishedJobs, long failedJobs, long cancelledJobs) {
            this.finishedJobs = finishedJobs;
            this.failedJobs = failedJobs;
            this.cancelledJobs = cancelledJobs;
            return this;
        }

        private void verify(String leg, Overview overview) {
            String description = leg + " (actual: " + overview + ")";
            Assertions.assertEquals(workers, overview.workers, "workers for " + description);
            if (totalSlot != NOT_PINNED) {
                Assertions.assertEquals(
                        totalSlot, overview.totalSlot, "totalSlot for " + description);
                Assertions.assertEquals(
                        unassignedSlot,
                        overview.unassignedSlot,
                        "unassignedSlot for " + description);
            }
            if (runningJobs != NOT_PINNED) {
                Assertions.assertEquals(
                        runningJobs, overview.runningJobs, "runningJobs for " + description);
            }
            if (pendingJobs != NOT_PINNED) {
                Assertions.assertEquals(
                        pendingJobs, overview.pendingJobs, "pendingJobs for " + description);
            }
            if (finishedJobs != NOT_PINNED) {
                Assertions.assertEquals(
                        finishedJobs, overview.finishedJobs, "finishedJobs for " + description);
                Assertions.assertEquals(
                        failedJobs, overview.failedJobs, "failedJobs for " + description);
                Assertions.assertEquals(
                        cancelledJobs, overview.cancelledJobs, "cancelledJobs for " + description);
            }
        }
    }
}
