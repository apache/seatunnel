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
import org.apache.seatunnel.engine.common.config.server.AllocateStrategy;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.cluster.Address;
import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * End-to-end coverage for per-worker fixed-slot capacity when the workers of one cluster do not all
 * have the same number of slots.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Slot accounting is normally
 * indistinguishable from "does the job run": if the master over-requests a worker that has no free
 * slot, the worker answers with no slot and {@code ResourceRequestHandler} retries the remaining
 * index, so a homogeneous cluster still starts the job and every functional assertion passes. The
 * damage is hidden instead: the pool is probed with requests that cannot be granted, a queued job
 * is admitted late or in pieces, and after a release the pool is re-used through a capacity
 * bookkeeping that no longer matches the workers. A cluster whose workers have different slot
 * counts is what makes that bookkeeping observable, because the master has to spread one job over
 * workers by their own capacity rather than by a cluster-wide average. The crash-free happy path is
 * therefore not the contract; the contract is the state of the pool:
 *
 * <ul>
 *   <li>a job that needs more slots than any single worker has must be admitted in one piece,
 *       spread exactly over the free fixed slots of each worker (1 slot on the 1-slot worker and 4
 *       on the 4-slot worker for this five-slot job), and every granted slot must come from exactly
 *       one request-slot invocation that found a slot ({@code noSlotCount} stays zero);
 *   <li>while the pool is saturated a second job stays {@code PENDING}, owns no slot, and does not
 *       make the master probe workers that have no free slot;
 *   <li>when the first job is cancelled every slot it owned leaves the assignment map and the
 *       second job is admitted on the same physical fixed slots (same worker and slot id, new
 *       allocation sequence), still without a single no-slot answer;
 *   <li>after the second job is cancelled the pool reports its full per-worker capacity again, so
 *       two complete job lifecycles neither leak nor duplicate a fixed slot.
 * </ul>
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SlotRatioAllocateStrategyIT} runs
 * its slot-ratio assertions on one worker configured with ten slots, and {@code SeaTunnelSlotIT}
 * gives every worker the same {@code slot-num}, so neither can observe a per-worker capacity
 * mismatch. {@code DynamicSlotNoCapacityCheckIT} and {@code
 * SplitClusterPendingJobLifecycleFailoverIT} cover the dynamic-slot and pending-queue mechanics
 * with a uniform pool. {@code TagFilterLateWorkerPlacementIT} uses a uniform four-slot worker and
 * targets tag filtering. None of them look at the request-slot outcome counters, so a master that
 * probes a saturated worker looks the same to them as a master that does not. No existing E2E
 * asserts that a release hands the very same physical fixed slots to the next job with a new
 * allocation sequence.
 *
 * <p>Kept as its own class instead of extending an existing slot test: those classes are
 * Testcontainers or single-worker setups, while this contract needs one in-process master, two
 * workers with deliberately different {@code slot-num}, a job sized to the sum of both capacities,
 * and direct reads of the master's slot assignment map and request-slot counters.
 */
@Slf4j
public class HeterogeneousFixedSlotCapacityIT {

    /** A STREAMING FakeSource -> Console job with parallelism 4, so it holds five fixed slots. */
    private static final String CONF_FILE =
            "heterogeneous-slot/stream_fake_to_console_parallelism_4.conf";

    /**
     * Deliberately smaller than {@link #LARGE_WORKER_SLOTS}: the heterogeneous half of the test.
     */
    private static final int SMALL_WORKER_SLOTS = 1;

    private static final int LARGE_WORKER_SLOTS = 4;

    /**
     * One split-enumerator task group plus one chained source/sink task group per parallelism unit.
     * The Console sink is an {@code AbstractSimpleSink}, so there is no aggregated-committer task
     * group.
     */
    private static final int EXPECTED_SLOTS = 1 + 4;

    private static final long CLUSTER_TIMEOUT_SECONDS = 90;
    private static final long JOB_TIMEOUT_SECONDS = 120;

    /** How long the second job must stay queued to prove it is not merely slow to start. */
    private static final long SATURATION_STABILITY_SECONDS = 6;

    /**
     * Deadline for a single cancellation RPC. {@code ClientJobProxy#cancelJob} joins a future bound
     * to the master, so without this bound a wedged master would block the test thread forever.
     */
    private static final long CANCEL_TIMEOUT_SECONDS = 60;

    /**
     * Deadline for a single job-status read. {@code ClientJobProxy#getJobStatus} synchronously
     * invokes the master, so a lost master would otherwise strand a poll loop before teardown.
     */
    private static final long CLIENT_CALL_TIMEOUT_SECONDS = 30;

    /**
     * Deadline for one job submission. {@code ClientJobExecutionEnvironment#execute} builds a
     * {@code ClientJobProxy} whose constructor submits the job through a master-bound future and
     * waits for the reply, so a stalled master would hold the test thread before the first status
     * poll and before teardown.
     */
    private static final long SUBMIT_TIMEOUT_SECONDS = 120;

    @Test
    public void testPerWorkerCapacityAcrossAdmissionSaturationAndRelease() throws Exception {
        String testClusterName = "HeterogeneousFixedSlotCapacityIT_" + System.currentTimeMillis();
        int hazelcastPort = TestUtils.getAvailablePort(300);

        HazelcastInstanceImpl master = null;
        HazelcastInstanceImpl smallWorker = null;
        HazelcastInstanceImpl largeWorker = null;
        SeaTunnelClient engineClient = null;
        ClientJobProxy holderJob = null;
        ClientJobProxy queuedJob = null;
        Long holderJobIdForCleanup = null;
        Long queuedJobIdForCleanup = null;
        boolean holderSubmitReturned = false;
        boolean queuedSubmitReturned = false;
        // Status and cancellation calls join master-bound futures. Run them on a test-owned daemon
        // executor and await each with a deadline, so a wedged master fails the test instead of
        // stranding it before teardown.
        ExecutorService clientCalls = boundedClientCallExecutor();

        try {
            SeaTunnelConfig masterConfig = seaTunnelConfig(testClusterName, hazelcastPort, 1);
            SeaTunnelConfig smallWorkerConfig =
                    seaTunnelConfig(testClusterName, hazelcastPort, SMALL_WORKER_SLOTS);
            SeaTunnelConfig largeWorkerConfig =
                    seaTunnelConfig(testClusterName, hazelcastPort, LARGE_WORKER_SLOTS);

            master = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            smallWorker = SeaTunnelServerStarter.createWorkerHazelcastInstance(smallWorkerConfig);
            largeWorker = SeaTunnelServerStarter.createWorkerHazelcastInstance(largeWorkerConfig);
            awaitClusterSize(master, 3);
            // The slot pool is read from the resource manager, so both workers must be registered
            // before a job is submitted: otherwise a PENDING job would only prove that a worker had
            // not registered yet.
            awaitWorkerCount(master, 2);

            final HazelcastInstanceImpl masterNode = master;
            final Address smallWorkerAddress =
                    smallWorker.getCluster().getLocalMember().getAddress();
            final Address largeWorkerAddress =
                    largeWorker.getCluster().getLocalMember().getAddress();

            Common.setDeployMode(DeployMode.CLIENT);
            engineClient =
                    new SeaTunnelClient(
                            clientConfig(
                                    testClusterName,
                                    master.getCluster().getLocalMember().getAddress()));

            // (1) A five-slot job on a 1+4 fixed pool. The pool is exactly large enough, so the job
            // can only run if the master spreads its slot requests by per-worker capacity.
            final SeaTunnelClient client = engineClient;
            JobConfig holderConfig = new JobConfig();
            holderConfig.setName("heterogeneous-slot-holder");
            // The id is reserved before the submission so that teardown can cancel the job on the
            // master even when the submit itself never returns a proxy.
            holderJobIdForCleanup = client.getJobClient().getNewJobId();
            final long holderJobId = holderJobIdForCleanup;
            holderJob =
                    submitWithinDeadline(
                            clientCalls,
                            "the slot holder",
                            holderJobId,
                            () ->
                                    client.createExecutionContext(
                                                    TestUtils.getResource(CONF_FILE),
                                                    null,
                                                    holderConfig,
                                                    masterConfig,
                                                    holderJobId)
                                            .execute());
            holderSubmitReturned = true;
            final ClientJobProxy submittedHolder = holderJob;
            awaitJobStatus(clientCalls, submittedHolder, JobStatus.RUNNING);
            awaitSlotsOwnedBy(masterNode, holderJobId, EXPECTED_SLOTS);
            assertFullPoolIsTakenBy(
                    masterNode,
                    holderJobId,
                    smallWorkerAddress,
                    largeWorkerAddress,
                    "the first job");
            assertNoWastedSlotRequest(masterNode, EXPECTED_SLOTS);

            Set<String> firstAllocation = physicalSlots(assignedSlotsOf(masterNode, holderJobId));
            Assertions.assertEquals(
                    EXPECTED_SLOTS,
                    firstAllocation.size(),
                    "The first job must own distinct physical slots: " + firstAllocation);
            // Captured while the first job still owns the slots: after its cancellation the master
            // no longer keeps the allocation sequence of a released fixed slot.
            Map<String, String> firstSequences = sequencesByPhysicalSlot(masterNode, holderJobId);

            // (2) A second job of the same size while the pool is saturated: WAIT must queue it
            // without probing the saturated workers and without moving the first job's slots.
            JobConfig queuedConfig = new JobConfig();
            queuedConfig.setName("heterogeneous-slot-queued");
            queuedJobIdForCleanup = client.getJobClient().getNewJobId();
            final long queuedJobId = queuedJobIdForCleanup;
            queuedJob =
                    submitWithinDeadline(
                            clientCalls,
                            "the queued job",
                            queuedJobId,
                            () ->
                                    client.createExecutionContext(
                                                    TestUtils.getResource(CONF_FILE),
                                                    null,
                                                    queuedConfig,
                                                    masterConfig,
                                                    queuedJobId)
                                            .execute());
            queuedSubmitReturned = true;
            final ClientJobProxy submittedQueued = queuedJob;
            awaitJobStatus(clientCalls, submittedQueued, JobStatus.PENDING);
            Awaitility.await()
                    .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .during(SATURATION_STABILITY_SECONDS, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.PENDING,
                                        jobStatusWithinDeadline(clientCalls, submittedQueued),
                                        "A job that does not fit the saturated pool must stay"
                                                + " queued");
                                Assertions.assertTrue(
                                        assignedSlotsOf(masterNode, queuedJobId).isEmpty(),
                                        "A queued job must not own a slot: "
                                                + assignedSlotsOf(masterNode, queuedJobId));
                                Assertions.assertEquals(
                                        EXPECTED_SLOTS,
                                        assignedSlotsOf(masterNode, holderJobId).size(),
                                        "The running job must keep every slot while the second job"
                                                + " is queued");
                                assertNoWastedSlotRequest(masterNode, EXPECTED_SLOTS);
                            });

            // (3) Cancelling the holder frees all five slots; the queued job is admitted on the
            // same physical fixed slots, with a fresh allocation sequence, and again without a
            // single no-slot answer. A partial admission followed by a release is tolerated here
            // (the pending scheduler can react to the per-slot release events), so only the
            // no-slot/failure counters are pinned exactly.
            cancelWithinDeadline(clientCalls, submittedHolder, "the slot holder");
            awaitJobStatus(clientCalls, submittedHolder, JobStatus.CANCELED);
            awaitNoSlotsOwnedBy(masterNode, holderJobId);
            awaitJobStatus(clientCalls, submittedQueued, JobStatus.RUNNING);
            awaitSlotsOwnedBy(masterNode, queuedJobId, EXPECTED_SLOTS);
            assertFullPoolIsTakenBy(
                    masterNode,
                    queuedJobId,
                    smallWorkerAddress,
                    largeWorkerAddress,
                    "the queued job");
            assertNoWastedSlotRequestAtLeast(masterNode, 2L * EXPECTED_SLOTS);

            Set<String> secondAllocation = physicalSlots(assignedSlotsOf(masterNode, queuedJobId));
            Assertions.assertEquals(
                    firstAllocation,
                    secondAllocation,
                    "Releasing a fixed slot must hand the same physical slot (worker and slot id)"
                            + " to the next job");
            Map<String, String> secondSequences = sequencesByPhysicalSlot(masterNode, queuedJobId);
            for (Map.Entry<String, String> entry : secondSequences.entrySet()) {
                String previousSequence = firstSequences.get(entry.getKey());
                Assertions.assertNotNull(
                        previousSequence,
                        "The reused slot " + entry.getKey() + " was not part of the first job");
                Assertions.assertNotEquals(
                        previousSequence,
                        entry.getValue(),
                        "Each allocation of a fixed slot must get its own allocation sequence: "
                                + entry.getKey());
            }

            // (4) After a second complete lifecycle the pool reports its full per-worker capacity
            // again, and no terminal job still owns a slot.
            RequestSlotOperationStats beforeSecondCancellation = requestSlotStats(masterNode);
            cancelWithinDeadline(clientCalls, submittedQueued, "the queued job");
            awaitJobStatus(clientCalls, submittedQueued, JobStatus.CANCELED);
            awaitNoSlotsOwnedBy(masterNode, queuedJobId);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(500, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Map<Address, Integer> freeSlots = freeSlotCountByWorker(masterNode);
                                Assertions.assertEquals(
                                        SMALL_WORKER_SLOTS,
                                        freeSlots.getOrDefault(smallWorkerAddress, 0),
                                        "The "
                                                + SMALL_WORKER_SLOTS
                                                + "-slot worker must report its"
                                                + " whole capacity after the jobs are gone: "
                                                + freeSlots);
                                Assertions.assertEquals(
                                        LARGE_WORKER_SLOTS,
                                        freeSlots.getOrDefault(largeWorkerAddress, 0),
                                        "The "
                                                + LARGE_WORKER_SLOTS
                                                + "-slot worker must report"
                                                + " its whole capacity after the jobs are gone: "
                                                + freeSlots);
                                Assertions.assertTrue(
                                        assignedSlots(masterNode).isEmpty(),
                                        "No terminal job may keep an assigned slot: "
                                                + assignedSlots(masterNode));
                            });
            RequestSlotOperationStats afterSecondCancellation = requestSlotStats(masterNode);
            Assertions.assertEquals(
                    beforeSecondCancellation.getSuccessCount(),
                    afterSecondCancellation.getSuccessCount(),
                    "Releasing slots must not be reported as a request-slot success: "
                            + afterSecondCancellation);
            Assertions.assertEquals(
                    0,
                    afterSecondCancellation.getNoSlotCount(),
                    "No slot request may be sent to a worker without a free slot: "
                            + afterSecondCancellation);
            Assertions.assertEquals(
                    0,
                    afterSecondCancellation.getFailureCount(),
                    "No slot request may fail for a heterogeneous fixed pool: "
                            + afterSecondCancellation);

            holderJob = null;
            queuedJob = null;
        } finally {
            // Every teardown step is independently guarded: a failure in one step must not skip the
            // remaining steps, and no teardown exception may mask an assertion failure that is
            // already propagating. The cancellations are bounded, so a wedged master cannot keep
            // the
            // created members alive past this method.
            final ClientJobProxy holderToCancel = holderJob;
            cleanupQuietly(
                    "cancel the holder job",
                    () -> {
                        if (holderToCancel != null) {
                            cancelWithinDeadline(
                                    clientCalls, holderToCancel, "teardown of the holder job");
                        }
                    });
            final ClientJobProxy queuedToCancel = queuedJob;
            cleanupQuietly(
                    "cancel the queued job",
                    () -> {
                        if (queuedToCancel != null) {
                            cancelWithinDeadline(
                                    clientCalls, queuedToCancel, "teardown of the queued job");
                        }
                    });
            // A submit that never returned a proxy still reserved its job id on the master. Cancel
            // that id directly, so a stalled submission cannot keep a job alive until the members
            // are stopped, and the two cluster members are torn down either way.
            final HazelcastInstanceImpl masterForCleanup = master;
            final Long holderIdWithoutProxy = holderSubmitReturned ? null : holderJobIdForCleanup;
            cleanupQuietly(
                    "cancel the holder job by id",
                    () -> cancelJobOnMaster(masterForCleanup, holderIdWithoutProxy));
            final Long queuedIdWithoutProxy = queuedSubmitReturned ? null : queuedJobIdForCleanup;
            cleanupQuietly(
                    "cancel the queued job by id",
                    () -> cancelJobOnMaster(masterForCleanup, queuedIdWithoutProxy));
            final SeaTunnelClient clientToClose = engineClient;
            cleanupQuietly(
                    "close engine client",
                    () -> {
                        if (clientToClose != null) {
                            clientToClose.close();
                        }
                    });
            final HazelcastInstanceImpl largeWorkerToStop = largeWorker;
            cleanupQuietly(
                    "shut down the large worker",
                    () -> {
                        if (largeWorkerToStop != null) {
                            largeWorkerToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl smallWorkerToStop = smallWorker;
            cleanupQuietly(
                    "shut down the small worker",
                    () -> {
                        if (smallWorkerToStop != null) {
                            smallWorkerToStop.shutdown();
                        }
                    });
            final HazelcastInstanceImpl masterToStop = master;
            cleanupQuietly(
                    "shut down the master",
                    () -> {
                        if (masterToStop != null) {
                            masterToStop.shutdown();
                        }
                    });
            cleanupQuietly("shut down bounded client-call executor", clientCalls::shutdownNow);
        }
    }

    /**
     * Builds a per-node config. The master pins the slot-ratio allocation strategy and the WAIT
     * scheduler; a worker pins its own slot count and disables dynamic slots, so the pool is
     * exactly the sum of the two configured capacities. The cluster role itself is set by {@code
     * SeaTunnelServerStarter}, which also makes workers lite members so that only they advertise
     * slots.
     */
    private static SeaTunnelConfig seaTunnelConfig(
            String testClusterName, int hazelcastPort, int slotNum) {
        Config hazelcastConfig = Config.loadFromString(hazelcastConfig(hazelcastPort));
        hazelcastConfig.setClusterName(TestUtils.getClusterName(testClusterName));

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        // The slot contract does not need the REST endpoint, and disabling it avoids contending for
        // the fixed HTTP port with other test classes.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.WAIT);
        seaTunnelConfig
                .getEngineConfig()
                .getSlotServiceConfig()
                .setAllocateStrategy(AllocateStrategy.SLOT_RATIO);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(slotNum);
        return seaTunnelConfig;
    }

    private static String hazelcastConfig(int hazelcastPort) {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    rest-api:\n"
                + "      enabled: true\n"
                + "      endpoint-groups:\n"
                + "        CLUSTER_WRITE:\n"
                + "          enabled: true\n"
                + "    join:\n"
                + "      tcp-ip:\n"
                + "        enabled: true\n"
                + "        member-list:\n"
                + "          - localhost\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: 300\n"
                + "      port: "
                + hazelcastPort
                + "\n"
                + "\n"
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.tcp.join.port.try.count: 30\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200\n";
    }

    /**
     * Points the client at the embedded master instead of the static {@code localhost:5801..}
     * member list in the test {@code hazelcast-client.yaml}: this test's cluster uses an
     * OS-assigned port range so that it cannot collide with other embedded clusters.
     */
    private static ClientConfig clientConfig(String testClusterName, Address masterAddress) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));
        clientConfig
                .getNetworkConfig()
                .setAddresses(
                        Collections.singletonList(
                                masterAddress.getHost() + ":" + masterAddress.getPort()));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return clientConfig;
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

    private static void awaitWorkerCount(HazelcastInstanceImpl master, int expectedCount) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedCount,
                                        resourceManager(master).workerCount(Collections.emptyMap()),
                                        "Unexpected registered worker count"));
    }

    private static void awaitJobStatus(
            ExecutorService clientCalls, ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobStatusWithinDeadline(clientCalls, job),
                                        "Unexpected status for job " + job.getJobId()));
    }

    private static void awaitSlotsOwnedBy(
            HazelcastInstanceImpl master, long jobId, int expectedSlots) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedSlots,
                                        assignedSlotsOf(master, jobId).size(),
                                        "Job " + jobId + " must own " + expectedSlots + " slots"));
    }

    private static void awaitNoSlotsOwnedBy(HazelcastInstanceImpl master, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertTrue(
                                        assignedSlotsOf(master, jobId).isEmpty(),
                                        "Job "
                                                + jobId
                                                + " released its slots but still owns: "
                                                + assignedSlotsOf(master, jobId)));
    }

    /** Reads the job status with a deadline, so a lost master cannot block the polling thread. */
    private static JobStatus jobStatusWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy job) throws Exception {
        return callWithinDeadline(
                clientCalls,
                "status of job " + job.getJobId(),
                CLIENT_CALL_TIMEOUT_SECONDS,
                job::getJobStatus);
    }

    /**
     * Submits one job on the bounded executor and fails once {@link #SUBMIT_TIMEOUT_SECONDS}
     * elapse. {@code ClientJobExecutionEnvironment#execute} builds a {@link ClientJobProxy} whose
     * constructor submits the job through a master-bound future and waits for the reply, so an
     * unresponsive master would otherwise hold the test thread past every later deadline.
     */
    private static ClientJobProxy submitWithinDeadline(
            ExecutorService clientCalls,
            String description,
            long jobId,
            Callable<ClientJobProxy> submit)
            throws Exception {
        return callWithinDeadline(
                clientCalls,
                "submission of " + description + " (job " + jobId + ")",
                SUBMIT_TIMEOUT_SECONDS,
                submit);
    }

    /**
     * Cancels a job by id directly on the master. Used only when a submission never returned a
     * proxy, so there is no client-side handle to cancel through.
     */
    private static void cancelJobOnMaster(HazelcastInstanceImpl master, Long jobId)
            throws Exception {
        if (master == null || jobId == null) {
            return;
        }
        SeaTunnelServer server =
                master.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        server.getCoordinatorService()
                .cancelJob(jobId)
                .get(CLIENT_CALL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    private static void cancelWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy job, String description) throws Exception {
        callWithinDeadline(
                clientCalls,
                "cancellation of " + description + " (job " + job.getJobId() + ")",
                CANCEL_TIMEOUT_SECONDS,
                () -> {
                    job.cancelJob();
                    return null;
                });
    }

    /** Asserts that the whole pool is assigned to one job and split by each worker's capacity. */
    private static void assertFullPoolIsTakenBy(
            HazelcastInstanceImpl master,
            long jobId,
            Address smallWorkerAddress,
            Address largeWorkerAddress,
            String description) {
        List<SlotProfile> assigned = assignedSlots(master);
        Assertions.assertEquals(
                EXPECTED_SLOTS,
                assigned.size(),
                "Unexpected number of assigned slots for " + description + ": " + assigned);
        Assertions.assertTrue(
                assigned.stream().allMatch(slot -> slot.getOwnerJobID() == jobId),
                "Every assigned slot must belong to " + description + ": " + assigned);
        Map<Address, Integer> perWorker =
                assigned.stream()
                        .collect(
                                Collectors.groupingBy(
                                        SlotProfile::getWorker, Collectors.summingInt(slot -> 1)));
        Assertions.assertEquals(
                SMALL_WORKER_SLOTS,
                perWorker.getOrDefault(smallWorkerAddress, 0),
                "The "
                        + SMALL_WORKER_SLOTS
                        + "-slot worker must host exactly "
                        + SMALL_WORKER_SLOTS
                        + " slot of "
                        + description
                        + ", but the split is "
                        + perWorker);
        Assertions.assertEquals(
                LARGE_WORKER_SLOTS,
                perWorker.getOrDefault(largeWorkerAddress, 0),
                "The "
                        + LARGE_WORKER_SLOTS
                        + "-slot worker must host exactly "
                        + LARGE_WORKER_SLOTS
                        + " slots of "
                        + description
                        + ", but the split is "
                        + perWorker);
        Assertions.assertTrue(
                unassignedSlots(master).isEmpty(),
                "An exactly fitting job must leave no free slot: " + unassignedSlots(master));
    }

    /**
     * Pins that every granted slot came from one request-slot invocation that found a slot on the
     * first worker it was sent to. A master that sends a request to a worker which has no free slot
     * raises {@code noSlotCount} even when the retry makes the job start anyway.
     */
    private static void assertNoWastedSlotRequest(
            HazelcastInstanceImpl master, long expectedSuccess) {
        RequestSlotOperationStats stats = requestSlotStats(master);
        Assertions.assertEquals(
                expectedSuccess,
                stats.getSuccessCount(),
                "Expected exactly one successful request-slot invocation per granted slot: "
                        + stats);
        Assertions.assertEquals(
                0,
                stats.getNoSlotCount(),
                "The master must not send a slot request to a worker without a free slot: "
                        + stats);
        Assertions.assertEquals(
                0,
                stats.getFailureCount(),
                "No slot request may fail for a healthy fixed pool: " + stats);
    }

    private static void assertNoWastedSlotRequestAtLeast(
            HazelcastInstanceImpl master, long minimumSuccess) {
        RequestSlotOperationStats stats = requestSlotStats(master);
        Assertions.assertTrue(
                stats.getSuccessCount() >= minimumSuccess,
                "Expected at least " + minimumSuccess + " successful slot grants: " + stats);
        Assertions.assertEquals(
                0,
                stats.getNoSlotCount(),
                "The master must not send a slot request to a worker without a free slot: "
                        + stats);
        Assertions.assertEquals(
                0,
                stats.getFailureCount(),
                "No slot request may fail for a healthy fixed pool: " + stats);
    }

    private static RequestSlotOperationStats requestSlotStats(HazelcastInstanceImpl master) {
        return resourceManager(master).getRequestSlotOperationStats();
    }

    /** Assigned slots of the whole cluster, read from the master's resource manager. */
    private static List<SlotProfile> assignedSlots(HazelcastInstanceImpl master) {
        return resourceManager(master).getAssignedSlots(Collections.emptyMap());
    }

    private static List<SlotProfile> assignedSlotsOf(HazelcastInstanceImpl master, long jobId) {
        return assignedSlots(master).stream()
                .filter(slot -> slot.getOwnerJobID() == jobId)
                .collect(Collectors.toList());
    }

    private static List<SlotProfile> unassignedSlots(HazelcastInstanceImpl master) {
        return resourceManager(master).getUnassignedSlots(Collections.emptyMap());
    }

    private static Map<Address, Integer> freeSlotCountByWorker(HazelcastInstanceImpl master) {
        return unassignedSlots(master).stream()
                .collect(
                        Collectors.groupingBy(
                                SlotProfile::getWorker, Collectors.summingInt(slot -> 1)));
    }

    /** Worker address and slot id: the identity of a physical fixed slot across allocations. */
    private static Set<String> physicalSlots(List<SlotProfile> slots) {
        return slots.stream()
                .map(slot -> slot.getWorker() + "#" + slot.getSlotID())
                .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private static Map<String, String> sequencesByPhysicalSlot(
            HazelcastInstanceImpl master, long jobId) {
        Map<String, String> sequences = new LinkedHashMap<>();
        for (SlotProfile slot : assignedSlotsOf(master, jobId)) {
            sequences.put(slot.getWorker() + "#" + slot.getSlotID(), slot.getSequence());
        }
        return sequences;
    }

    private static ResourceManager resourceManager(HazelcastInstanceImpl node) {
        SeaTunnelServer server = node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
        return server.getCoordinatorService().getResourceManager();
    }

    /**
     * Creates the daemon executor used to bound master-bound client calls. Daemon threads cannot
     * prevent JVM exit if an invocation ignores interruption, and the test's finally block calls
     * {@link ExecutorService#shutdownNow()} so the pool is always released.
     */
    private static ExecutorService boundedClientCallExecutor() {
        return Executors.newCachedThreadPool(
                runnable -> {
                    Thread thread =
                            new Thread(runnable, "HeterogeneousFixedSlotCapacityIT-client-call");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Runs one client RPC on the bounded executor and fails once {@code timeoutSeconds} elapse.
     * {@code ClientJobProxy#cancelJob} joins a master-bound future and {@code getJobStatus} invokes
     * the master synchronously, so neither returns on its own when the master is gone. Turning that
     * into a bounded failure keeps the test from hanging and lets teardown run.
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

    /**
     * Runs one teardown step. Failures are logged instead of thrown, so the remaining steps still
     * run and an assertion failure that is already propagating is preserved.
     */
    private static void cleanupQuietly(String description, Executable cleanup) {
        try {
            cleanup.execute();
        } catch (Throwable e) {
            log.warn("Teardown step '{}' failed; continuing with teardown", description, e);
        }
    }
}
