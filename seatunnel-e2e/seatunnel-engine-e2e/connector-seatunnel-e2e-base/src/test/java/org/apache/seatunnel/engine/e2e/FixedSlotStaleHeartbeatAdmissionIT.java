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
import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Guards the fixed-slot scheduling boundary crossed by a delayed worker heartbeat after a job
 * releases its capacity.
 *
 * <p><b>The contract.</b> A job that owns all fixed slots of a REJECT cluster is cancelled and the
 * worker actually hands every slot back. The master then receives a heartbeat carrying the
 * pre-release snapshot, with every slot still assigned to the previous job. The next job needs the
 * entire pool. Even though the cached snapshot offers no free slot, the master must obtain the live
 * worker profile, reserve and assign the five free slots to the new job, and drive it to RUNNING.
 * Every slot must belong to the new job on both the master and the worker, the five request-slot
 * calls must not include a no-slot answer, and cancelling the new job must return the complete pool
 * for reuse.
 *
 * <p><b>Why this is a boundary with real regression risk.</b> Worker heartbeats and release
 * responses race while {@code WorkerProfile} carries no version. A late heartbeat that was produced
 * before a release can overwrite the master's fresher cache, making a completely idle fixed pool
 * look full. If resource pre-check trusts that snapshot, it sends no slot request at all, the retry
 * loop immediately exhausts its budget against the same cached view, and the next job is rejected
 * without ever reaching RUNNING (its slot requests end with {@code NoEnoughResourceException}). The
 * worker is healthy and the job never starts, so no slot-accounting or job-state assertion on the
 * previous job can see the failure.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code FixedSlotCapacityAccountingIT}
 * leaves a fresh heartbeat after every release; {@code ConcurrentJobAdmissionIT} races two
 * submissions whose cached pool is fresh; {@code HeterogeneousFixedSlotCapacityIT} reads live
 * profiles and slot-request counters on another placement contract, without a delayed heartbeat;
 * and {@code ResourceRequestHandlerTest} exercises the refresh and reservation branches with a
 * unit-test resource manager. No E2E replays the stale pre-release heartbeat and requires the
 * following job to be admitted from the live fixed pool. The stale-snapshot failure was reported in
 * <a href="https://github.com/apache/seatunnel/issues/13349">#13349</a> and fixed, with only unit
 * coverage, in <a href="https://github.com/apache/seatunnel/pull/13381">#13381</a>.
 *
 * <p>FakeSource -> Console is only the fixture that makes the job request all five fixed slots and
 * stay alive. Every assertion is about the resource manager, slot ownership, admission and job
 * lifecycle; no connector, transform or SQL semantics are tested.
 */
@Slf4j
public class FixedSlotStaleHeartbeatAdmissionIT {

    /**
     * Parallelism four FakeSource -> Console job: one split enumerator plus one chained task group
     * per parallelism unit, so it needs five fixed slots and holds them until cancelled.
     */
    private static final String CONF_FILE =
            "heterogeneous-slot/stream_fake_to_console_parallelism_4.conf";

    private static final int FIXED_SLOT_NUM = 5;

    private static final long CLUSTER_TIMEOUT_SECONDS = 90;
    private static final long JOB_TIMEOUT_SECONDS = 120;
    private static final long CLIENT_CALL_TIMEOUT_SECONDS = 60;

    @Test
    public void testStaleHeartbeatAfterFixedSlotReleaseDoesNotRejectNextJob() throws Exception {
        String testClusterName = "FixedSlotStaleHeartbeatAdmissionIT_" + System.nanoTime();
        int hazelcastPort = TestUtils.getAvailablePort(300);

        HazelcastInstanceImpl node = null;
        SeaTunnelClient engineClient = null;
        ExecutorService clientCalls = null;
        ClientJobProxy holderJob = null;
        ClientJobProxy nextJob = null;
        CompletableFuture<Void> resumeHeartbeat = new CompletableFuture<>();

        try {
            SeaTunnelConfig seaTunnelConfig = seaTunnelConfig(testClusterName, hazelcastPort);
            node = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
            final HazelcastInstanceImpl finalNode = node;

            awaitFixedPoolRegistered(finalNode);
            Address workerAddress = finalNode.getCluster().getLocalMember().getAddress();
            ResourceManager resourceManager = getResourceManager(finalNode);

            Common.setDeployMode(DeployMode.CLIENT);
            engineClient = new SeaTunnelClient(clientConfig(testClusterName, workerAddress));
            clientCalls =
                    Executors.newFixedThreadPool(
                            2,
                            runnable -> {
                                Thread thread =
                                        new Thread(runnable, "fixed-slot-stale-heartbeat-call");
                                thread.setDaemon(true);
                                return thread;
                            });

            // (1) Capture the master snapshot while the first job owns the entire fixed pool.
            final SeaTunnelClient client = engineClient;
            holderJob =
                    callWithinDeadline(
                            clientCalls,
                            "submission of the pool holder",
                            CLIENT_CALL_TIMEOUT_SECONDS,
                            () ->
                                    submitJob(
                                            client,
                                            seaTunnelConfig,
                                            "fixed-slot-stale-heartbeat-holder",
                                            CONF_FILE));
            long holderJobId = holderJob.getJobId();
            awaitJobStatus(clientCalls, holderJob, JobStatus.RUNNING);
            awaitLivePoolOwnedBy(finalNode, holderJobId);
            awaitCachedPoolOwnedBy(finalNode, workerAddress, holderJobId);

            WorkerProfile registeredProfile =
                    resourceManager.getRegisterWorker().get(workerAddress);
            Assertions.assertNotNull(
                    registeredProfile,
                    "The worker must be registered before its heartbeat is captured");
            assertPoolOwnedBy(registeredProfile, holderJobId, "the captured pre-release snapshot");
            Assertions.assertEquals(
                    0,
                    registeredProfile.getUnassignedSlots().length,
                    "The captured snapshot must show the pool fully occupied");
            // Freeze the profile exactly as a heartbeat serializes it before the release mutates
            // the worker's in-memory slot objects.
            WorkerProfile staleProfile = copyWorkerProfile(finalNode, registeredProfile);
            assertPoolOwnedBy(staleProfile, holderJobId, "the captured pre-release snapshot");
            Assertions.assertEquals(
                    0,
                    staleProfile.getUnassignedSlots().length,
                    "The captured snapshot must show the pool fully occupied");

            // (2) Return the pool. Both the live worker and the fresh master cache must observe
            // every slot as free before the stale snapshot is replayed.
            cancelWithinDeadline(clientCalls, holderJob, "the pool holder");
            awaitJobStatus(clientCalls, holderJob, JobStatus.CANCELED);
            awaitLivePoolFree(finalNode);
            awaitCachedPoolFree(finalNode, workerAddress);
            awaitJobMasterReleased(finalNode, holderJobId);

            // Pause the periodic worker heartbeat for the controlled interval. Its next tick could
            // otherwise replace the replayed snapshot with a fresh profile between injection and
            // the admission pre-check, so the test would no longer exercise the delayed-heartbeat
            // path deterministically.
            pauseWorkerHeartbeat(finalNode, resumeHeartbeat);

            // (3) Replay the heartbeat produced before the release. Monotonic snapshot fencing
            // must reject the out-of-order heartbeat so it cannot regress the fresher master view.
            resourceManager.heartbeat(staleProfile);
            Assertions.assertEquals(
                    FIXED_SLOT_NUM,
                    resourceManager
                            .getRegisterWorker()
                            .get(workerAddress)
                            .getUnassignedSlots()
                            .length,
                    "A replayed pre-release heartbeat must not overwrite a newer master snapshot");

            // Also simulate a master cache that still holds the pre-release snapshot (for example
            // before a post-release heartbeat has arrived) while heartbeats are paused, and verify
            // that admission refreshes from the live worker instead of rejecting the next job.
            resourceManager.getRegisterWorker().put(workerAddress, staleProfile);
            assertPoolOwnedBy(
                    resourceManager.getRegisterWorker().get(workerAddress),
                    holderJobId,
                    "the stale master snapshot");
            Assertions.assertEquals(
                    0,
                    resourceManager
                            .getRegisterWorker()
                            .get(workerAddress)
                            .getUnassignedSlots()
                            .length,
                    "The cached master view must hide all released slots");
            Assertions.assertEquals(
                    FIXED_SLOT_NUM,
                    liveWorkerProfile(finalNode).getUnassignedSlots().length,
                    "The live worker must still advertise the whole released pool");
            RequestSlotOperationStats statsBefore = resourceManager.getRequestSlotOperationStats();

            // Reapply immediately before submission so no unrelated periodic heartbeat can erase
            // the deliberately stale cached snapshot before pre-check reads it.
            resourceManager.getRegisterWorker().put(workerAddress, staleProfile);
            assertPoolOwnedBy(
                    resourceManager.getRegisterWorker().get(workerAddress),
                    holderJobId,
                    "the stale master snapshot immediately before admission");
            nextJob =
                    callWithinDeadline(
                            clientCalls,
                            "submission of the job after the stale heartbeat",
                            CLIENT_CALL_TIMEOUT_SECONDS,
                            () ->
                                    submitJob(
                                            client,
                                            seaTunnelConfig,
                                            "fixed-slot-stale-heartbeat-next",
                                            CONF_FILE));
            long nextJobId = nextJob.getJobId();

            // (4) Current dev must refresh from the live worker and admit the next job instead of
            // failing fast on the stale pre-check. The reservation path must also avoid a spurious
            // no-slot request while assigning exactly the five slots.
            awaitJobRunning(clientCalls, nextJob);
            awaitLivePoolOwnedBy(finalNode, nextJobId);
            // Admission has succeeded against the stale cache. Slot replies can arrive out of
            // order, so let normal heartbeats reconcile the master cache through cancellation.
            resumeHeartbeat.complete(null);
            awaitCachedPoolOwnedBy(finalNode, workerAddress, nextJobId);
            Assertions.assertNotEquals(
                    holderJobId,
                    nextJobId,
                    "The replacement job must have its own job id and must not revive the holder");
            RequestSlotOperationStats statsAfter = resourceManager.getRequestSlotOperationStats();
            Assertions.assertEquals(
                    FIXED_SLOT_NUM,
                    statsAfter.getSuccessCount() - statsBefore.getSuccessCount(),
                    "The next job must assign all five slots after refreshing the stale cache");
            Assertions.assertEquals(
                    statsBefore.getNoSlotCount(),
                    statsAfter.getNoSlotCount(),
                    "A stale snapshot must not make the master probe an occupied fixed slot");

            // (5) The new job owns every slot and releases it all again.
            cancelWithinDeadline(clientCalls, nextJob, "the replacement job");
            awaitJobStatus(clientCalls, nextJob, JobStatus.CANCELED);
            awaitLivePoolFree(finalNode);
            awaitCachedPoolFree(finalNode, workerAddress);
        } finally {
            resumeHeartbeat.complete(null);
            final ExecutorService executorToStop = clientCalls;
            cleanupQuietly("stop client-call executor", () -> executorToStop.shutdownNow());
            final SeaTunnelClient clientToClose = engineClient;
            final ClientJobProxy nextJobToCancel = nextJob;
            final ClientJobProxy holderJobToCancel = holderJob;
            cleanupQuietly(
                    "cancel replacement job", () -> cancelQuietly(clientToClose, nextJobToCancel));
            cleanupQuietly(
                    "cancel holder job", () -> cancelQuietly(clientToClose, holderJobToCancel));
            cleanupQuietly(
                    "close client",
                    () -> {
                        if (clientToClose != null) {
                            clientToClose.close();
                        }
                    });
            final HazelcastInstanceImpl nodeToStop = node;
            cleanupQuietly(
                    "shut down cluster node",
                    () -> {
                        if (nodeToStop != null) {
                            nodeToStop.shutdown();
                        }
                    });
        }
    }

    private static SeaTunnelConfig seaTunnelConfig(String clusterName, int hazelcastPort) {
        Config hazelcastConfig = Config.loadFromString(hazelcastConfig(hazelcastPort));
        hazelcastConfig.setClusterName(TestUtils.getClusterName(clusterName));

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        seaTunnelConfig.getEngineConfig().setScheduleStrategy(ScheduleStrategy.REJECT);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(FIXED_SLOT_NUM);
        return seaTunnelConfig;
    }

    private static String hazelcastConfig(int hazelcastPort) {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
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
                + "  properties:\n"
                + "    hazelcast.invocation.max.retry.count: 200\n"
                + "    hazelcast.invocation.retry.pause.millis: 2000\n"
                + "    hazelcast.tcp.join.port.try.count: 30\n"
                + "    hazelcast.slow.operation.detector.stacktrace.logging.enabled: true\n"
                + "    hazelcast.logging.type: log4j2\n"
                + "    hazelcast.operation.generic.thread.count: 200\n";
    }

    private static ClientConfig clientConfig(String clusterName, Address masterAddress) {
        ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
        clientConfig.setClusterName(TestUtils.getClusterName(clusterName));
        clientConfig
                .getNetworkConfig()
                .setAddresses(
                        Collections.singletonList(
                                masterAddress.getHost() + ":" + masterAddress.getPort()));
        clientConfig.getNetworkConfig().setConnectionTimeout(10_000);
        return clientConfig;
    }

    private static ClientJobProxy submitJob(
            SeaTunnelClient client,
            SeaTunnelConfig seaTunnelConfig,
            String jobName,
            String configFile)
            throws ExecutionException, InterruptedException {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName(jobName);
        return client.createExecutionContext(
                        TestUtils.getResource(configFile), jobConfig, seaTunnelConfig)
                .execute();
    }

    private static void awaitFixedPoolRegistered(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            ResourceManager resourceManager = getResourceManager(node);
                            Assertions.assertEquals(
                                    1,
                                    resourceManager.workerCount(Collections.emptyMap()),
                                    "The embedded worker must register");
                            assertPoolFree(
                                    liveWorkerProfile(node), "the initial live worker profile");
                            assertPoolFree(
                                    resourceManager
                                            .getRegisterWorker()
                                            .get(node.getCluster().getLocalMember().getAddress()),
                                    "the initial cached worker profile");
                        });
    }

    private static void awaitLivePoolOwnedBy(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertPoolOwnedBy(
                                        liveWorkerProfile(node), jobId, "the live worker pool"));
    }

    private static void awaitCachedPoolOwnedBy(
            HazelcastInstanceImpl node, Address workerAddress, long jobId) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertPoolOwnedBy(
                                        getResourceManager(node)
                                                .getRegisterWorker()
                                                .get(workerAddress),
                                        jobId,
                                        "the cached master pool"));
    }

    private static void awaitLivePoolFree(HazelcastInstanceImpl node) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertPoolFree(
                                        liveWorkerProfile(node), "the released live worker pool"));
    }

    private static void awaitCachedPoolFree(HazelcastInstanceImpl node, Address workerAddress) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertPoolFree(
                                        getResourceManager(node)
                                                .getRegisterWorker()
                                                .get(workerAddress),
                                        "the refreshed cached pool"));
    }

    private static void awaitJobMasterReleased(HazelcastInstanceImpl node, long jobId) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertNull(
                                        getCoordinatorService(node).getJobMaster(jobId),
                                        "The terminal job master must be released"));
    }

    private static void assertPoolOwnedBy(WorkerProfile profile, long jobId, String description) {
        Assertions.assertNotNull(profile, description + " is missing");
        Assertions.assertEquals(
                FIXED_SLOT_NUM,
                profile.getAssignedSlots().length,
                description
                        + " must report all fixed slots assigned: "
                        + profile.getAssignedSlots().length);
        Assertions.assertEquals(
                0,
                profile.getUnassignedSlots().length,
                description + " must report no free fixed slot");
        Set<Integer> slotIds = new HashSet<>();
        for (SlotProfile slot : profile.getAssignedSlots()) {
            Assertions.assertNotNull(slot, description + " contains a null assigned slot");
            Assertions.assertEquals(
                    jobId,
                    slot.getOwnerJobID(),
                    description + " has a slot owned by another job: " + slot);
            Assertions.assertTrue(
                    slotIds.add(slot.getSlotID()),
                    description + " reports the same physical slot twice: " + slot);
        }
        Assertions.assertEquals(
                FIXED_SLOT_NUM,
                slotIds.size(),
                description + " must contain five distinct slot ids: " + slotIds);
    }

    private static void assertPoolFree(WorkerProfile profile, String description) {
        Assertions.assertNotNull(profile, description + " is missing");
        Assertions.assertEquals(
                0,
                profile.getAssignedSlots().length,
                description
                        + " must report no assigned slot: "
                        + Arrays.toString(profile.getAssignedSlots()));
        Assertions.assertEquals(
                FIXED_SLOT_NUM,
                profile.getUnassignedSlots().length,
                description + " must report the complete fixed pool free");
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl node) {
        SeaTunnelServer server = seaTunnelServer(node);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "The test needs the default fixed-slot service");
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    /**
     * Queue a barrier on the single heartbeat thread. Each tick waits for its master operation, so
     * reaching the barrier also drains any heartbeat already in flight before the replay.
     */
    private static void pauseWorkerHeartbeat(
            HazelcastInstanceImpl node, CompletableFuture<Void> resumeHeartbeat)
            throws InterruptedException, ExecutionException, TimeoutException {
        DefaultSlotService slotService =
                (DefaultSlotService) seaTunnelServer(node).getSlotService();
        ScheduledExecutorService heartbeatScheduler =
                (ScheduledExecutorService)
                        ReflectionUtils.getField(slotService, "scheduledExecutorService")
                                .orElseThrow(
                                        () ->
                                                new AssertionError(
                                                        "DefaultSlotService must expose its heartbeat scheduler"));
        CompletableFuture<Void> paused = new CompletableFuture<>();
        heartbeatScheduler.execute(
                () -> {
                    paused.complete(null);
                    resumeHeartbeat.join();
                });
        paused.get(10, TimeUnit.SECONDS);
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    private static CoordinatorService getCoordinatorService(HazelcastInstanceImpl node) {
        return seaTunnelServer(node).getCoordinatorService();
    }

    private static ResourceManager getResourceManager(HazelcastInstanceImpl node) {
        return getCoordinatorService(node).getResourceManager();
    }

    private static WorkerProfile copyWorkerProfile(
            HazelcastInstanceImpl node, WorkerProfile profile) {
        return (WorkerProfile)
                node.node
                        .getNodeEngine()
                        .getSerializationService()
                        .toObject(
                                node.node
                                        .getNodeEngine()
                                        .getSerializationService()
                                        .toData(profile));
    }

    private static void awaitJobStatus(
            ExecutorService clientCalls, ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        jobStatusWithinDeadline(clientCalls, job),
                                        "Unexpected status for job " + job.getJobId()));
    }

    private static void awaitJobRunning(ExecutorService clientCalls, ClientJobProxy job) {
        Awaitility.await()
                .atMost(JOB_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(250, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            JobStatus status = jobStatusWithinDeadline(clientCalls, job);
                            Assertions.assertFalse(
                                    status.isEndState(),
                                    "The job after the stale heartbeat must be admitted, but ended as "
                                            + status);
                            Assertions.assertEquals(
                                    JobStatus.RUNNING,
                                    status,
                                    "Unexpected status for job " + job.getJobId());
                        });
    }

    private static JobStatus jobStatusWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy job) throws Exception {
        return callWithinDeadline(
                clientCalls,
                "status of job " + job.getJobId(),
                CLIENT_CALL_TIMEOUT_SECONDS,
                job::getJobStatus);
    }

    private static void cancelWithinDeadline(
            ExecutorService clientCalls, ClientJobProxy job, String description) throws Exception {
        callWithinDeadline(
                clientCalls,
                "cancellation of " + description + " (job " + job.getJobId() + ")",
                CLIENT_CALL_TIMEOUT_SECONDS,
                () -> {
                    job.cancelJob();
                    return Boolean.TRUE;
                });
    }

    private static <T> T callWithinDeadline(
            ExecutorService executor, String description, long timeoutSeconds, Callable<T> call)
            throws Exception {
        Future<T> future = executor.submit(call);
        try {
            return future.get(timeoutSeconds, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new AssertionError("Timed out waiting for " + description, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            throw e;
        }
    }

    private static void cancelQuietly(SeaTunnelClient client, ClientJobProxy job) {
        if (client == null || job == null) {
            return;
        }
        try {
            job.cancelJob();
        } catch (Exception ignored) {
            // Best-effort cleanup; the cluster is shut down immediately afterward.
        }
    }

    private static void cleanupQuietly(String description, Executable cleanup) {
        try {
            cleanup.execute();
        } catch (Throwable e) {
            log.warn("Teardown step '{}' failed; continuing with teardown", description, e);
        }
    }
}
