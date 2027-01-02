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
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.NoEnoughResourceException;
import org.apache.seatunnel.engine.server.resourcemanager.StandaloneResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.RequestSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Admission contract for jobs that are submitted while another admission is being evaluated.
 *
 * <p>Both client requests here are submitted at the same instant, each one needs the whole fixed
 * pool, and the pool only has room for one of them. The scheduling strategy is {@code WAIT}, so the
 * correct outcome is exact: <b>one</b> job is admitted and the other one is queued, never both
 * admitted and never a spurious terminal failure.
 *
 * <p>Why this is a boundary worth pinning:
 *
 * <ul>
 *   <li>capacity is checked and reserved by the coordinator's single pending-schedule loop, while
 *       jobs can be submitted from many client threads at once. If the check and the reservation
 *       were not under the same critical section, two concurrently submitted jobs could both pass
 *       the check and the worker would end up with more assigned slots than its pool has;
 *   <li>a queued job must not disappear from the pending queue when the admitted job releases its
 *       slots: the very same job id (not a freshly generated one) has to be scheduled afterwards;
 *   <li>a queued job must not be failed by {@code WAIT}: only {@code REJECT} may turn "no capacity"
 *       into a terminal failure.
 * </ul>
 *
 * <p>{@code FakeSource -> Console} is only a fixture: it keeps both jobs alive without writing
 * anywhere. Every assertion below is about admission, slot accounting and the job lifecycle of the
 * two submissions; no connector, transform or SQL semantics are involved.
 */
@Slf4j
public class ConcurrentJobAdmissionIT {

    /** The single STREAMING fixture job: two task groups, i.e. exactly two fixed slots. */
    private static final String TEMPLATE_CONF =
            "concurrent-admission/stream_fake_to_console_long_running.conf";

    /** Fixed slots of the only worker, and exactly what one fixture job needs. */
    private static final int POOL_SIZE = 2;

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long STATUS_TIMEOUT_SECONDS = 120L;
    private static final long CANCEL_TIMEOUT_SECONDS = 90L;
    /** Deadline of one client control RPC, so a stuck coordinator cannot hang the fixture. */
    private static final long CANCEL_CALL_TIMEOUT_SECONDS = 60L;

    @Test
    public void testReorderedGrantsKeepTheLastSlotReserved() throws Exception {
        String clusterName = "ReorderedGrants_" + System.nanoTime();
        SeaTunnelConfig config = getSeaTunnelConfig(clusterName);
        HazelcastInstanceImpl master = SeaTunnelServerStarter.createMasterHazelcastInstance(config);
        HazelcastInstanceImpl worker = null;
        // Delay only the first send. The worker chooses the physical slot for each request.
        CompletableFuture<Void> sendFirst = new CompletableFuture<>();
        AtomicInteger requests = new AtomicInteger();
        StandaloneResourceManager manager =
                new StandaloneResourceManager(
                        master.node.getNodeEngine(), config.getEngineConfig()) {
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        if (operation instanceof RequestSlotOperation
                                && requests.incrementAndGet() == 1) {
                            return new CompletableFuture<>(
                                    sendFirst.thenCompose(
                                            ignored -> super.<E>sendToMember(operation, address)));
                        }
                        return super.sendToMember(operation, address);
                    }
                };
        try {
            worker =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(clusterName));
            awaitClusterSize(master, 2);
            awaitWorkersRegistered(master, 1);
            manager.init();
            ResourceProfile resource = new ResourceProfile();
            CompletableFuture<SlotProfile> first = manager.applyResource(1L, resource, null);
            SlotProfile second =
                    manager.applyResource(2L, resource, null).get(10, TimeUnit.SECONDS);
            Assertions.assertFalse(first.isDone());
            Assertions.assertEquals(0, second.getSlotID());
            Assertions.assertEquals(1, liveWorkerProfile(worker).getUnassignedSlots().length);

            CompletableFuture<SlotProfile> third = manager.applyResource(3L, resource, null);
            ExecutionException failure =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> third.get(10, TimeUnit.SECONDS));
            Assertions.assertTrue(failure.getCause() instanceof NoEnoughResourceException);
            Assertions.assertEquals(POOL_SIZE, requests.get());

            sendFirst.complete(null);
            SlotProfile remaining = first.get(10, TimeUnit.SECONDS);
            Assertions.assertNotEquals(second.getSlotID(), remaining.getSlotID());
            manager.releaseResource(1L, remaining).get(10, TimeUnit.SECONDS);
            manager.releaseResource(2L, second).get(10, TimeUnit.SECONDS);
            awaitEmptyPool(worker);
        } finally {
            cleanupQuietly("close resource manager", manager::close);
            if (worker != null) {
                cleanupQuietly("shut down worker", worker::shutdown);
            }
            cleanupQuietly("shut down master", master::shutdown);
        }
    }

    @Test
    public void testExactlyOneOfTwoConcurrentSubmissionsIsAdmitted() throws Exception {
        String testCaseName = "testExactlyOneOfTwoConcurrentSubmissionsIsAdmitted";
        String testClusterName = "ConcurrentJobAdmissionIT_" + System.nanoTime();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient firstClient = null;
        SeaTunnelClient secondClient = null;
        ExecutorService submitter = null;
        ExecutorService control = null;
        SlotPoolSampler sampler = null;
        ClientJobProxy firstJob = null;
        ClientJobProxy secondJob = null;
        try {
            SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
            firstClient = new SeaTunnelClient(clientConfig);
            secondClient = new SeaTunnelClient(clientConfig);

            // Submit both jobs from two independent clients at the same instant, so neither the
            // inputs of one admission nor the client-side submission order can hide the race.
            final SeaTunnelClient firstSubmitter = firstClient;
            final SeaTunnelClient secondSubmitter = secondClient;
            final SeaTunnelConfig clientEngineConfig = masterConfig;
            submitter = Executors.newFixedThreadPool(2);
            control = newControlExecutor("concurrent-admission-control");
            CountDownLatch submittersReady = new CountDownLatch(2);
            CountDownLatch startGate = new CountDownLatch(1);
            Future<ClientJobProxy> firstSubmission =
                    submitter.submit(
                            () ->
                                    submit(
                                            firstSubmitter,
                                            clientEngineConfig,
                                            testCaseName + "-first",
                                            submittersReady,
                                            startGate));
            Future<ClientJobProxy> secondSubmission =
                    submitter.submit(
                            () ->
                                    submit(
                                            secondSubmitter,
                                            clientEngineConfig,
                                            testCaseName + "-second",
                                            submittersReady,
                                            startGate));
            // Both submissions must be parked on the gate before the observation starts: otherwise
            // one of them could be admitted and settle before the other one even arrives, and the
            // sampler would only ever see the already-settled state.
            Assertions.assertTrue(
                    submittersReady.await(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "Both submissions must reach the start gate before the race is released");
            sampler = new SlotPoolSampler(workerNode);
            sampler.start();
            sampler.awaitFirstSample();
            startGate.countDown();
            firstJob = firstSubmission.get(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            secondJob = secondSubmission.get(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assertions.assertNotEquals(
                    firstJob.getJobId(),
                    secondJob.getJobId(),
                    "The two submissions must be two distinct jobs");
            log.warn(
                    "Submitted job {} and job {} at the same instant against a pool of {} slots",
                    firstJob.getJobId(),
                    secondJob.getJobId(),
                    POOL_SIZE);

            awaitExactlyOneAdmitted(firstJob, secondJob);
            JobStatus firstStatus = firstJob.getJobStatus();
            JobStatus secondStatus = secondJob.getJobStatus();
            ClientJobProxy admitted = firstStatus == JobStatus.RUNNING ? firstJob : secondJob;
            ClientJobProxy queued = admitted == firstJob ? secondJob : firstJob;
            log.warn(
                    "Admitted job {} ({}) and queued job {} ({})",
                    admitted.getJobId(),
                    admitted.getJobStatus(),
                    queued.getJobId(),
                    queued.getJobStatus());

            long queuedJobId = queued.getJobId();
            long admittedJobId = admitted.getJobId();

            // The admitted job owns the whole fixed pool and the queued job owns nothing.
            awaitPoolOwnedBy(workerNode, admittedJobId);
            for (SlotProfile slot : liveWorkerProfile(workerNode).getAssignedSlots()) {
                Assertions.assertEquals(
                        admittedJobId,
                        slot.getOwnerJobID(),
                        "The queued job must not own a slot while it waits: " + slot);
            }

            // A queued job stays observable and queued: no terminal status, no extra run.
            Assertions.assertEquals(
                    JobStatus.PENDING,
                    queued.getJobStatus(),
                    "A WAIT job without capacity must stay PENDING, not turn terminal");
            Assertions.assertNotNull(
                    jobMaster(masterNode, queuedJobId),
                    "The queued job must keep its job master in the coordinator");

            // Freeing the pool must admit the queued job under its own job id.
            cancelWithinDeadline(control, admitted, "cancel the admitted job");
            awaitStatus(admitted, JobStatus.CANCELED, CANCEL_TIMEOUT_SECONDS);
            awaitStatus(queued, JobStatus.RUNNING, STATUS_TIMEOUT_SECONDS);
            Assertions.assertEquals(
                    queuedJobId,
                    queued.getJobId(),
                    "The queued job must be scheduled under the id it was submitted with");
            awaitPoolOwnedBy(workerNode, queuedJobId);

            // The cancelled job is terminal and must not come back or lend its id to the survivor.
            assertStableStatus(admitted, JobStatus.CANCELED);
            sampler.assertNoAnomalies();

            // Cancel the survivor and prove the whole pool is handed back.
            cancelWithinDeadline(control, queued, "cancel the surviving job");
            awaitStatus(queued, JobStatus.CANCELED, CANCEL_TIMEOUT_SECONDS);
            awaitEmptyPool(workerNode);
            sampler.assertNoAnomalies();
            sampler.stop();
            sampler = null;
            log.warn(
                    "Concurrent admission contract held: {} was queued while {} ran, then ran"
                            + " itself after the pool was released",
                    queuedJobId,
                    admittedJobId);
            firstJob = null;
            secondJob = null;
        } finally {
            final ExecutorService controlForCleanup = control;
            final ClientJobProxy firstJobToCancel = firstJob;
            cleanupQuietly(
                    "cancel first job",
                    () -> {
                        if (firstJobToCancel != null && controlForCleanup != null) {
                            cancelWithinDeadline(
                                    controlForCleanup, firstJobToCancel, "cancel first job");
                        }
                    });
            final ClientJobProxy secondJobToCancel = secondJob;
            cleanupQuietly(
                    "cancel second job",
                    () -> {
                        if (secondJobToCancel != null && controlForCleanup != null) {
                            cancelWithinDeadline(
                                    controlForCleanup, secondJobToCancel, "cancel second job");
                        }
                    });
            final SlotPoolSampler samplerToStop = sampler;
            cleanupQuietly(
                    "stop slot pool sampler",
                    () -> {
                        if (samplerToStop != null) {
                            samplerToStop.stop();
                        }
                    });
            final ExecutorService submitterToStop = submitter;
            cleanupQuietly(
                    "stop submitter",
                    () -> {
                        if (submitterToStop != null) {
                            submitterToStop.shutdownNow();
                        }
                    });
            final ExecutorService controlToStop = control;
            cleanupQuietly(
                    "stop control executor",
                    () -> {
                        if (controlToStop != null) {
                            controlToStop.shutdownNow();
                        }
                    });
            final SeaTunnelClient firstClientToClose = firstClient;
            cleanupQuietly(
                    "close first client",
                    () -> {
                        if (firstClientToClose != null) {
                            firstClientToClose.close();
                        }
                    });
            final SeaTunnelClient secondClientToClose = secondClient;
            cleanupQuietly(
                    "close second client",
                    () -> {
                        if (secondClientToClose != null) {
                            secondClientToClose.close();
                        }
                    });
            final HazelcastInstanceImpl workerToStop = workerNode;
            cleanupQuietly(
                    "shut down worker",
                    () -> {
                        if (workerToStop != null) {
                            workerToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl masterToStop = masterNode;
            cleanupQuietly(
                    "shut down master",
                    () -> {
                        if (masterToStop != null) {
                            masterToStop.shutdown();
                        }
                    });
        }
    }

    private static ClientJobProxy submit(
            SeaTunnelClient client,
            SeaTunnelConfig seaTunnelConfig,
            String jobName,
            CountDownLatch submittersReady,
            CountDownLatch startGate)
            throws Exception {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        String confPath = TestUtils.getResource(TEMPLATE_CONF);
        // Signal that this submission is ready and parked, so the test can start observing before
        // it releases the gate.
        submittersReady.countDown();
        Assertions.assertTrue(
                startGate.await(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "The start gate must be released before the submission times out");
        return client.createExecutionContext(confPath, jobConfig, seaTunnelConfig).execute();
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots are the point of the test: the pool must not grow when a second job needs
        // capacity, so over-admission is visible as more assigned slots than the pool has.
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // WAIT is the contract under test: the losing submission must be queued, not failed.
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        return seaTunnelConfig;
    }

    private static void awaitClusterSize(HazelcastInstanceImpl node, int expectedSize) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSize, node.getCluster().getMembers().size()));
    }

    private static void awaitWorkersRegistered(HazelcastInstanceImpl master, int expectedWorkers) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            SeaTunnelServer server = seaTunnelServer(master);
                            Assertions.assertNotNull(
                                    server.getCoordinatorService(),
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    server.getCoordinatorService()
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the worker to register its fixed slots");
                        });
    }

    /**
     * Waits until exactly one job is {@code RUNNING} and the other one is {@code PENDING}, failing
     * with both observed statuses so a wrong outcome is diagnosable from the build log alone.
     */
    private static void awaitExactlyOneAdmitted(ClientJobProxy first, ClientJobProxy second) {
        Awaitility.await()
                .atMost(STATUS_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus firstStatus = first.getJobStatus();
                            JobStatus secondStatus = second.getJobStatus();
                            Assertions.assertTrue(
                                    (firstStatus == JobStatus.RUNNING
                                                    && secondStatus == JobStatus.PENDING)
                                            || (secondStatus == JobStatus.RUNNING
                                                    && firstStatus == JobStatus.PENDING),
                                    "Exactly one of two concurrent submissions must be admitted"
                                            + " and the other one queued, but job "
                                            + first.getJobId()
                                            + " is "
                                            + firstStatus
                                            + " and job "
                                            + second.getJobId()
                                            + " is "
                                            + secondStatus);
                        });
    }

    private static void awaitStatus(
            ClientJobProxy job, JobStatus expectedStatus, long timeoutSeconds) {
        Awaitility.await()
                .atMost(timeoutSeconds, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status for job " + job.getJobId()));
    }

    /** Asserts that one job owns all {@link #POOL_SIZE} slots and no capacity is left over. */
    private static void awaitPoolOwnedBy(HazelcastInstanceImpl worker, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(worker);
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getAssignedSlots().length,
                                    "The admitted job must own the whole fixed pool");
                            Assertions.assertEquals(
                                    0,
                                    profile.getUnassignedSlots().length,
                                    "No fixed slot may stay unassigned while the job runs");
                            for (SlotProfile slot : profile.getAssignedSlots()) {
                                Assertions.assertEquals(
                                        jobId,
                                        slot.getOwnerJobID(),
                                        "Every assigned slot must belong to job " + jobId);
                            }
                        });
    }

    private static void awaitEmptyPool(HazelcastInstanceImpl worker) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            WorkerProfile profile = liveWorkerProfile(worker);
                            Assertions.assertEquals(
                                    0,
                                    profile.getAssignedSlots().length,
                                    "A cancelled job must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                        });
    }

    private static void assertStableStatus(ClientJobProxy job, JobStatus expectedStatus) {
        for (int i = 0; i < 10; i++) {
            Assertions.assertEquals(
                    expectedStatus,
                    job.getJobStatus(),
                    "The terminal status of job "
                            + job.getJobId()
                            + " must not change back to a live state");
            sleep(200L);
        }
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl worker) {
        SeaTunnelServer server = seaTunnelServer(worker);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static JobMaster jobMaster(HazelcastInstanceImpl master, long jobId) {
        return seaTunnelServer(master).getCoordinatorService().getJobMaster(jobId);
    }

    private static ExecutorService newControlExecutor(String threadName) {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread = new Thread(runnable, threadName);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Runs {@link ClientJobProxy#cancelJob()} on the test-owned control executor and waits for it
     * with a deadline.
     *
     * <p>The client cancel joins a coordinator RPC, so an unanswered request must fail the test
     * instead of blocking the assertions that follow or the teardown of the clients and members.
     */
    private static void cancelWithinDeadline(
            ExecutorService control, ClientJobProxy job, String action) throws Exception {
        Future<?> cancellation =
                control.submit(
                        () -> {
                            job.cancelJob();
                            return null;
                        });
        try {
            cancellation.get(CANCEL_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException timeout) {
            cancellation.cancel(true);
            throw new AssertionError(
                    "Timed out after "
                            + CANCEL_CALL_TIMEOUT_SECONDS
                            + " s while trying to "
                            + action
                            + " (job "
                            + job.getJobId()
                            + ")",
                    timeout);
        }
    }

    private static void cleanupQuietly(String action, ThrowingRunnable runnable) {
        try {
            runnable.run();
        } catch (Throwable t) {
            log.warn("Failed to {} during test cleanup", action, t);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    /**
     * Samples the live fixed pool while both jobs compete for it. A pool can never report more
     * assigned slots than it owns, so the sampler turns a transient over-admission (two jobs
     * admitted at once) into a deterministic assertion instead of a race the final state could
     * hide.
     */
    private static final class SlotPoolSampler {

        private static final long SAMPLE_INTERVAL_MILLIS = 20L;

        private final HazelcastInstanceImpl worker;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final List<String> anomalies = new CopyOnWriteArrayList<>();
        private final AtomicLong samples = new AtomicLong();
        private final CountDownLatch firstSample = new CountDownLatch(1);
        private Thread thread;

        SlotPoolSampler(HazelcastInstanceImpl worker) {
            this.worker = worker;
        }

        void start() {
            thread = new Thread(this::loop, "concurrent-admission-slot-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        /**
         * Waits until the sampler has observed the pool at least once, so the race is released only
         * after the observation is actually running.
         */
        void awaitFirstSample() {
            try {
                Assertions.assertTrue(
                        firstSample.await(
                                TimeUnit.SECONDS.toMillis(CLUSTER_TIMEOUT_SECONDS),
                                TimeUnit.MILLISECONDS),
                        "The slot sampler did not produce a sample before the race was released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                Assertions.fail("Interrupted while waiting for the first slot sample", e);
            }
        }

        private void loop() {
            while (running.get()) {
                try {
                    WorkerProfile profile = liveWorkerProfile(worker);
                    int assigned = profile.getAssignedSlots().length;
                    int unassigned = profile.getUnassignedSlots().length;
                    if (assigned > POOL_SIZE) {
                        anomalies.add(
                                "the worker reported more assigned slots than its pool: "
                                        + assigned
                                        + " > "
                                        + POOL_SIZE);
                    }
                    if (assigned + unassigned != POOL_SIZE) {
                        anomalies.add(
                                "slot accounting lost or duplicated capacity: assigned="
                                        + assigned
                                        + ", unassigned="
                                        + unassigned
                                        + ", expected total="
                                        + POOL_SIZE);
                    }
                    samples.incrementAndGet();
                    firstSample.countDown();
                    Thread.sleep(SAMPLE_INTERVAL_MILLIS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Throwable t) {
                    anomalies.add("slot sampler failed: " + t);
                    return;
                }
            }
        }

        void stop() {
            running.set(false);
            Thread current = thread;
            if (current != null) {
                current.interrupt();
                try {
                    current.join(TimeUnit.SECONDS.toMillis(5L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        void assertNoAnomalies() {
            Assertions.assertTrue(
                    samples.get() > 0, "The slot sampler did not observe the fixed pool at all");
            Assertions.assertTrue(
                    anomalies.isEmpty(),
                    "The fixed pool was inconsistent during concurrent admission: " + anomalies);
        }
    }
}
