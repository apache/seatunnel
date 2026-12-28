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
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import io.restassured.RestAssured;
import io.restassured.config.HttpClientConfig;
import io.restassured.path.json.JsonPath;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static io.restassured.RestAssured.given;

/**
 * E2E guard for the fixed-slot capacity of a worker that leaves and rejoins the cluster at the same
 * address with a different {@code slot-num}.
 *
 * <p><b>Contract under test.</b> On a cluster with {@code dynamic-slot = false} the master keeps a
 * fixed-slot pool per registered worker, keyed by the member address. When the member behind an
 * address disappears and a new member takes the same address back with a different {@code
 * slot-num}, the master's pool must describe the capacity of the member that is registered *now*:
 * exactly one worker for that address, exactly the new number of slots, no slot left over from the
 * previous incarnation, and no assignment carried over. Admission has to follow that pool in both
 * directions: a job that fits the new capacity must run on it, a job that needs more than the new
 * capacity must stay PENDING without owning a slot or changing the holder's assignments, and when
 * the address comes back with more slots the extra capacity must be usable.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> The resource manager stores worker
 * profiles in a map keyed by address, fed both by worker heartbeats ({@code
 * AbstractResourceManager#heartbeat}) and by membership removal ({@code memberRemoved}). A rejoin
 * at the same address overwrites the entry while removal deletes it, and the slot list is derived
 * from that entry. Getting any of it wrong does not fail loudly: a stale profile makes the master
 * advertise capacity the worker does not have (jobs are then admitted and fail to deploy), a lost
 * registration makes it advertise none (jobs stay PENDING forever), and a leftover assignment makes
 * a slot unreusable. None of that shows up in the job output, and the unit tests only exercise the
 * map operations directly.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SlotRatioAllocateStrategyIT} and
 * {@code SeaTunnelSlotIT} never restart a member, {@code HeterogeneousFixedSlotCapacityIT} starts
 * every worker once with a fixed {@code slot-num}, and the worker-restart E2E ({@code
 * SplitClusterWorkerRestartAfterFinalCheckpointIT}) only restarts a worker with the same
 * configuration. No E2E makes an address come back with a different slot count.
 *
 * <p><b>Verification.</b> A master-only member with the REST API and one lite worker with {@code
 * dynamic-slot = false} share an in-JVM cluster. The test reads the master's worker snapshot
 * ({@code GET /resource/workers}) after each step: four slots, a two-slot holder, a graceful worker
 * stop, a rejoin at the same address with two slots, admission of exactly one two-slot job while a
 * second one waits, cancellation handing the pool to the waiting job, and finally a rejoin with
 * four slots that has to be usable by a four-slot job. The job statuses are read through the
 * client, so every capacity claim is backed by a job that really ran on it.
 */
@Slf4j
public class FixedSlotWorkerRejoinCapacityIT {

    private static final String TWO_SLOT_CONF =
            "/worker-rejoin/stream_fake_to_console_two_slots.conf";

    private static final String FOUR_SLOT_CONF =
            "/worker-rejoin/stream_fake_to_console_four_slots.conf";

    /**
     * Hazelcast ports used by the client configuration of this module (5801-5815). The master and
     * the worker are pinned to two of them so the worker can come back on the same address.
     */
    private static final int MASTER_PORT = 5811;

    private static final int WORKER_PORT = 5812;

    private static final long STATE_TIMEOUT_SECONDS = 180;

    private static final long POLL_INTERVAL_MILLIS = 100L;

    private static final long STABILITY_WINDOW_MILLIS = 5000L;

    /** Bound for a submission or cancel RPC so a stalled reply cannot outlive the status wait. */
    private static final long JOB_CONTROL_TIMEOUT_SECONDS = 60;

    /** Connect and read deadline of one worker snapshot read. */
    private static final int HTTP_CONNECT_TIMEOUT_MILLIS = 3000;

    private static final int HTTP_READ_TIMEOUT_MILLIS = 10000;

    private HazelcastInstanceImpl masterNode;

    private HazelcastInstanceImpl workerNode;

    private SeaTunnelClient engineClient;

    private SeaTunnelConfig masterConfig;

    private final List<ClientJobProxy> submittedJobs = new ArrayList<>();

    private String workerResourceUrl;

    @BeforeEach
    public void setUp() {
        String clusterName = TestUtils.getClusterName("FixedSlotWorkerRejoinCapacityIT");
        int httpPort = TestUtils.getAvailablePort(1);

        masterConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        masterConfig.getHazelcastConfig().setClusterName(clusterName);
        masterConfig.getHazelcastConfig().getNetworkConfig().setPort(MASTER_PORT);
        masterConfig.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(false);
        masterConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        masterConfig.getEngineConfig().getHttpConfig().setEnabled(true);
        masterConfig.getEngineConfig().getHttpConfig().setEnableDynamicPort(false);
        masterConfig.getEngineConfig().getHttpConfig().setPort(httpPort);
        masterConfig.getEngineConfig().getHttpConfig().setContextPath("/seatunnel");
        workerResourceUrl =
                "http://127.0.0.1:"
                        + httpPort
                        + masterConfig.getEngineConfig().getHttpConfig().getContextPath()
                        + RestConstant.REST_URL_WORKER_RESOURCES;

        masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
        startWorker(4);

        Common.setDeployMode(DeployMode.CLIENT);
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(clusterName);
        engineClient = new SeaTunnelClient(clientConfig);
    }

    @AfterEach
    public void tearDown() {
        // Every cleanup step runs in its own scope with a bounded RPC: a stalled cancel or a
        // failing
        // client close must not skip the member shutdowns that follow.
        submittedJobs.forEach(
                job -> {
                    try {
                        if (!jobStatusWithDeadline(job).isEndState()) {
                            cancelJobWithDeadline(job);
                        }
                    } catch (Throwable t) {
                        log.warn("Failed to cancel job {}: {}", job.getJobId(), t.getMessage());
                    }
                });
        submittedJobs.clear();
        if (engineClient != null) {
            try {
                engineClient.close();
            } catch (Throwable t) {
                log.warn("Engine client did not close cleanly: {}", t.getMessage());
            }
        }
        try {
            stopWorker();
        } catch (Throwable t) {
            log.warn("Worker did not stop cleanly: {}", t.getMessage());
        }
        if (masterNode != null) {
            try {
                masterNode.shutdown();
            } catch (Throwable t) {
                log.warn("Master did not shut down cleanly: {}", t.getMessage());
            }
        }
    }

    @Test
    public void testFixedSlotCapacityFollowsTheRejoinedWorker() throws Exception {
        WorkerPool initial =
                awaitWorkerPool(
                        "the four-slot fixed worker to register",
                        pool -> pool.describesSingleFixedWorker(4, 4, 0));
        String workerAddress = initial.onlyWorker().address;
        log.info("Initial worker pool: {}", initial);

        // The old capacity is real: a two-slot job runs on it.
        ClientJobProxy holder = submit(TWO_SLOT_CONF, "rejoin-holder-on-four-slots");
        awaitJobStatus(holder, JobStatus.RUNNING);
        awaitWorkerPool(
                "the holder to own two of the four fixed slots",
                pool -> pool.describesSingleFixedWorker(4, 2, 2));

        cancelJobWithDeadline(holder);
        awaitJobStatus(holder, JobStatus.CANCELED);
        awaitWorkerPool(
                "the cancelled holder to release its slots",
                pool -> pool.describesSingleFixedWorker(4, 4, 0));

        // The address comes back with half the capacity.
        UUID previous = replaceWorker(2);
        WorkerPool shrunk =
                awaitWorkerPool(
                        "one two-slot fixed worker at the previous address",
                        pool -> pool.describesSingleFixedWorker(2, 2, 0));
        log.info("Worker pool after the shrink rejoin: {}", shrunk);
        Assertions.assertEquals(
                workerAddress,
                shrunk.onlyWorker().address,
                "The rejoined worker must be registered at the address the old member had,"
                        + " otherwise the test is not exercising a same-address rejoin");
        Assertions.assertFalse(
                shrunk.onlyWorker().dynamicSlot,
                "The rejoined worker is configured with dynamic-slot = false");

        // Deliver a request selected before the restart through the real Hazelcast transport.
        Assertions.assertNull(
                NodeEngineUtil.sendOperationToMemberNode(
                                masterNode.node.getNodeEngine(),
                                new RequestSlotOperation.ForMember(
                                        holder.getJobId(), new ResourceProfile(), previous),
                                workerNode.getCluster().getLocalMember().getAddress())
                        .get(10, TimeUnit.SECONDS));
        ClientJobProxy fitting = submit(TWO_SLOT_CONF, "rejoin-fitting-two-slots");
        awaitJobStatus(fitting, JobStatus.RUNNING);
        awaitWorkerPool(
                "the fitting job to take the whole two-slot pool",
                pool -> pool.describesSingleFixedWorker(2, 0, 2));

        ClientJobProxy waiting = submit(TWO_SLOT_CONF, "rejoin-waiting-for-two-slots");
        awaitJobStatus(waiting, JobStatus.PENDING);
        Thread.sleep(STABILITY_WINDOW_MILLIS);
        WorkerPool saturated = fetchWorkerPool();
        Assertions.assertTrue(
                saturated.describesSingleFixedWorkerOwning(2, 0, 2, fitting.getJobId()),
                "A queued job must not change the pool the running job owns: the used slots must"
                        + " stay attributed to the running job, but the pool was: "
                        + saturated);
        Assertions.assertEquals(
                JobStatus.PENDING,
                jobStatusWithDeadline(waiting),
                "A job that does not fit the shrunk capacity must stay PENDING");

        cancelJobWithDeadline(fitting);
        awaitJobStatus(fitting, JobStatus.CANCELED);
        awaitJobStatus(waiting, JobStatus.RUNNING);
        awaitWorkerPool(
                "the queued job to be admitted on the same two fixed slots",
                pool -> pool.describesSingleFixedWorkerOwning(2, 0, 2, waiting.getJobId()));

        cancelJobWithDeadline(waiting);
        awaitJobStatus(waiting, JobStatus.CANCELED);
        awaitWorkerPool(
                "the two-slot pool to become free again",
                pool -> pool.describesSingleFixedWorker(2, 2, 0));

        // The same address comes back with the original capacity.
        replaceWorker(4);
        WorkerPool grown =
                awaitWorkerPool(
                        "one four-slot fixed worker at the previous address",
                        pool -> pool.describesSingleFixedWorker(4, 4, 0));
        log.info("Worker pool after the grow rejoin: {}", grown);
        Assertions.assertEquals(
                workerAddress,
                grown.onlyWorker().address,
                "The second rejoin must again land on the same address");

        ClientJobProxy grownJob = submit(FOUR_SLOT_CONF, "rejoin-four-slot-job");
        awaitJobStatus(grownJob, JobStatus.RUNNING);
        awaitWorkerPool(
                "the four-slot job to take the grown pool",
                pool -> pool.describesSingleFixedWorker(4, 0, 4));

        cancelJobWithDeadline(grownJob);
        awaitJobStatus(grownJob, JobStatus.CANCELED);
        awaitWorkerPool(
                "the grown pool to become free again",
                pool -> pool.describesSingleFixedWorker(4, 4, 0));
    }

    private ClientJobProxy submit(String confFile, String jobName) throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        ClientJobExecutionEnvironment environment =
                engineClient.createExecutionContext(
                        TestUtils.getResource(confFile), jobConfig, masterConfig);
        // execute() joins the master, so the submission itself gets a fixture-owned deadline
        // instead of running before the bounded status wait even starts.
        ExecutorService executor = controlExecutor();
        try {
            Future<ClientJobProxy> submission = executor.submit(environment::execute);
            ClientJobProxy job = submission.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            submittedJobs.add(job);
            return job;
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Cancels a job with a fixture-owned deadline. {@link ClientJobProxy#cancelJob()} joins the
     * coordinator RPC, so a stalled reply would otherwise hold the test before the bounded status
     * wait even starts.
     */
    private void cancelJobWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = controlExecutor();
        try {
            Future<?> cancel = executor.submit(job::cancelJob);
            cancel.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Reads the job status with the same fixture-owned deadline as the control calls. {@link
     * ClientJobProxy#getJobStatus()} asks the master synchronously, so an unbounded read in the
     * teardown loop could hold the test before the client close and the member shutdowns behind it.
     */
    private JobStatus jobStatusWithDeadline(ClientJobProxy job) throws Exception {
        ExecutorService executor = controlExecutor();
        try {
            Future<JobStatus> status = executor.submit(job::getJobStatus);
            return status.get(JOB_CONTROL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Runs one blocking engine RPC on a fixture-owned helper thread. The thread is a daemon so a
     * call that does not return after its deadline cannot keep the test JVM alive, and every call
     * owns its helper, which is shut down afterwards.
     */
    private static ExecutorService controlExecutor() {
        return Executors.newSingleThreadExecutor(
                runnable -> {
                    Thread thread = new Thread(runnable, "fixed-slot-fixture-rpc");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private void awaitJobStatus(ClientJobProxy job, JobStatus expected) {
        Awaitility.await("job " + job.getJobId() + " to reach " + expected)
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(POLL_INTERVAL_MILLIS * 2, TimeUnit.MILLISECONDS)
                .until(() -> expected.equals(job.getJobStatus()));
    }

    /** Stops the current worker and starts a new one at the same address with the given slots. */
    private UUID replaceWorker(int slotNum) {
        UUID previous = workerNode.getCluster().getLocalMember().getUuid();
        stopWorker();
        awaitWorkerPool(
                "the master to report an available snapshot with no registered worker",
                WorkerPool::describesNoWorker);
        startWorker(slotNum);
        UUID replacement = workerNode.getCluster().getLocalMember().getUuid();
        Assertions.assertNotEquals(previous, replacement, "A restart must create a new member");
        log.info("Replaced worker {} with {} at port {}", previous, replacement, WORKER_PORT);
        return previous;
    }

    private void stopWorker() {
        if (workerNode != null) {
            log.info("Stopping worker {}", workerNode.getCluster().getLocalMember().getAddress());
            workerNode.shutdown();
            workerNode = null;
        }
    }

    private void startWorker(int slotNum) {
        RuntimeException lastFailure = null;
        for (int attempt = 0; attempt < 20; attempt++) {
            SeaTunnelConfig workerConfig = newWorkerConfig(slotNum);
            try {
                workerNode = SeaTunnelServerStarter.createWorkerHazelcastInstance(workerConfig);
                log.info(
                        "Started worker {} with {} fixed slots",
                        workerNode.getCluster().getLocalMember().getAddress(),
                        slotNum);
                return;
            } catch (RuntimeException e) {
                lastFailure = e;
                log.warn(
                        "Worker start attempt {} with {} slots failed: {}",
                        attempt + 1,
                        slotNum,
                        e.getMessage());
                try {
                    Thread.sleep(1000L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(
                            "Interrupted while starting the worker", interrupted);
                }
            }
        }
        throw new IllegalStateException(
                "Could not start a worker with " + slotNum + " slots", lastFailure);
    }

    private SeaTunnelConfig newWorkerConfig(int slotNum) {
        SeaTunnelConfig workerConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        workerConfig
                .getHazelcastConfig()
                .setClusterName(masterConfig.getHazelcastConfig().getClusterName());
        workerConfig.getHazelcastConfig().getNetworkConfig().setPort(WORKER_PORT);
        workerConfig.getHazelcastConfig().getNetworkConfig().setPortAutoIncrement(false);
        JoinConfig join = workerConfig.getHazelcastConfig().getNetworkConfig().getJoin();
        join.getTcpIpConfig().setMembers(Collections.singletonList("localhost:" + MASTER_PORT));
        workerConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        workerConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNum);
        return workerConfig;
    }

    private WorkerPool awaitWorkerPool(String description, Predicate<WorkerPool> condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STATE_TIMEOUT_SECONDS);
        WorkerPool last = null;
        while (System.nanoTime() < deadline) {
            try {
                last = fetchWorkerPool();
                if (condition.test(last)) {
                    return last;
                }
            } catch (Exception e) {
                log.debug("Reading the worker pool failed, retrying: {}", e.getMessage());
            }
            try {
                Thread.sleep(POLL_INTERVAL_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while polling the worker pool", e);
            }
        }
        throw new AssertionError(
                "Timed out after "
                        + STATE_TIMEOUT_SECONDS
                        + "s waiting for "
                        + description
                        + "; last worker pool: "
                        + last);
    }

    private WorkerPool fetchWorkerPool() {
        // Bound the request itself: one stalled read must not consume the polling deadline.
        String body =
                given().config(
                                RestAssured.config()
                                        .httpClient(
                                                HttpClientConfig.httpClientConfig()
                                                        .setParam(
                                                                "http.connection.timeout",
                                                                HTTP_CONNECT_TIMEOUT_MILLIS)
                                                        .setParam(
                                                                "http.socket.timeout",
                                                                HTTP_READ_TIMEOUT_MILLIS)))
                        .get(workerResourceUrl)
                        .then()
                        .statusCode(200)
                        .extract()
                        .asString();
        JsonPath json = JsonPath.from(body);
        Boolean available = json.getBoolean("available");
        if (available == null) {
            throw new IllegalStateException(
                    "the worker snapshot must carry a boolean 'available' field, but was " + body);
        }
        List<Map<String, Object>> rawWorkers = json.getList("workers");
        if (rawWorkers == null) {
            throw new IllegalStateException(
                    "the worker snapshot must carry a 'workers' array, but was " + body);
        }
        List<WorkerPool.Worker> workers = new ArrayList<>();
        for (Map<String, Object> raw : rawWorkers) {
            workers.add(WorkerPool.Worker.from(raw));
        }
        return new WorkerPool(available, workers);
    }

    /** The worker part of {@code GET /resource/workers} as seen by the master. */
    private static final class WorkerPool {

        private final boolean available;
        private final List<Worker> workers;

        private WorkerPool(boolean available, List<Worker> workers) {
            this.available = available;
            this.workers = workers;
        }

        /**
         * True when the master describes exactly one non-dynamic worker with the given total, free
         * and used slot counts. The total is asserted explicitly: a stale profile of the previous
         * incarnation at the same address would add slots here.
         */
        private boolean describesSingleFixedWorker(int total, int free, int used) {
            if (!available || workers.size() != 1) {
                return false;
            }
            Worker worker = workers.get(0);
            return !worker.dynamicSlot
                    && worker.totalSlots == total
                    && worker.freeSlots == free
                    && worker.usedSlots == used;
        }

        /**
         * True when the single fixed worker owns exactly the given jobs. The slot totals alone pass
         * even when the endpoint attributes the used slots to the waiting job or keeps the former
         * owner, so the handoff is asserted through the returned owner ids.
         */
        private boolean describesSingleFixedWorkerOwning(
                int total, int free, int used, Long... jobIds) {
            return describesSingleFixedWorker(total, free, used)
                    && workers.get(0).runningJobIds.equals(Arrays.asList(jobIds));
        }

        /**
         * True when the snapshot is readable and explicitly reports no registered worker. An
         * unavailable or incomplete snapshot must never be read as "the worker is gone".
         */
        private boolean describesNoWorker() {
            return available && workers.isEmpty();
        }

        private Worker onlyWorker() {
            Assertions.assertEquals(
                    1, workers.size(), "Expected exactly one registered worker, got: " + this);
            return workers.get(0);
        }

        @Override
        public String toString() {
            return "WorkerPool{available=" + available + ", workers=" + workers + '}';
        }

        /** One worker entry of the master's snapshot. */
        private static final class Worker {

            private final String address;
            private final int totalSlots;
            private final int freeSlots;
            private final int usedSlots;
            private final boolean dynamicSlot;
            private final List<Long> runningJobIds;

            private Worker(
                    String address,
                    int totalSlots,
                    int freeSlots,
                    int usedSlots,
                    boolean dynamicSlot,
                    List<Long> runningJobIds) {
                this.address = address;
                this.totalSlots = totalSlots;
                this.freeSlots = freeSlots;
                this.usedSlots = usedSlots;
                this.dynamicSlot = dynamicSlot;
                this.runningJobIds = runningJobIds;
            }

            private static Worker from(Map<String, Object> raw) {
                Object rawJobIds = raw.get("runningJobIds");
                if (!(rawJobIds instanceof List)) {
                    throw new IllegalArgumentException(
                            "the worker entry must carry a 'runningJobIds' array, but was " + raw);
                }
                List<Long> runningJobIds = new ArrayList<>();
                for (Object value : (List<?>) rawJobIds) {
                    runningJobIds.add(((Number) value).longValue());
                }
                Object rawDynamicSlot = raw.get("dynamicSlot");
                if (!(rawDynamicSlot instanceof Boolean)) {
                    throw new IllegalArgumentException(
                            "the worker entry must carry an explicit 'dynamicSlot' boolean, but was "
                                    + raw);
                }
                return new Worker(
                        raw.get("address") == null ? null : String.valueOf(raw.get("address")),
                        number(raw, "totalSlots"),
                        number(raw, "freeSlots"),
                        number(raw, "usedSlots"),
                        (Boolean) rawDynamicSlot,
                        runningJobIds);
            }

            private static int number(Map<String, Object> raw, String field) {
                Object value = raw.get(field);
                if (!(value instanceof Number)) {
                    throw new IllegalArgumentException(
                            "the worker entry must carry an explicit numeric '"
                                    + field
                                    + "', but was "
                                    + raw);
                }
                return ((Number) value).intValue();
            }

            @Override
            public String toString() {
                return "Worker{address="
                        + address
                        + ", totalSlots="
                        + totalSlots
                        + ", freeSlots="
                        + freeSlots
                        + ", usedSlots="
                        + usedSlots
                        + ", dynamicSlot="
                        + dynamicSlot
                        + ", runningJobIds="
                        + runningJobIds
                        + '}';
            }
        }
    }
}
