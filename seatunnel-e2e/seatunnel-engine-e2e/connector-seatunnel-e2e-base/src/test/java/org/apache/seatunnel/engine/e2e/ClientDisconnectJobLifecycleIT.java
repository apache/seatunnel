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
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.Edge;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.job.VertexInfo;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.Client;
import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Guards the engine contract that a submitted job is owned by the cluster, not by the client that
 * submitted it.
 *
 * <p><b>Why this boundary carries real regression risk.</b> {@code SeaTunnelClient} is a Hazelcast
 * client: it connects, submits, and is expected to be able to exit while the job it submitted keeps
 * running. Nothing in the job lifecycle is supposed to depend on that connection — the {@code
 * JobMaster} lives on the active master, the {@code CheckpointCoordinator} schedules periodic
 * checkpoints on the master, and the slot footprint lives in the {@code ResourceManager}. Yet the
 * submit path is the natural place to introduce a client-scoped lifetime: a client id recorded on
 * the job, a submission callback completed on the caller, a "last client leaves" cleanup, or a
 * cancel-on-disconnect hook would all compile and keep every existing test green, because the
 * existing tests keep their submitting client open for the whole job lifetime. The only externally
 * visible symptom would be a job that dies, stops checkpointing, or becomes uncontrollable once the
 * shell or CI process that started it exits.
 *
 * <p><b>Why the existing coverage does not reach it.</b> {@code SavepointRestoreIT}, {@code
 * JobRestoreIT}, {@code CheckpointEnableIT}, {@code PendingJobsRestIT} and the fault-tolerance
 * suites all drive a job from one client that stays connected from submission to the terminal
 * state. {@code JobClientJobProxyIT} closes a client only after the job already reached a terminal
 * state. {@code RecoveryLifecycleRestApiIT} and the REST suites observe recovery through the HTTP
 * endpoint of a live master and never remove every client. No test asserts that the periodic
 * checkpoint scheduler and the slot footprint survive the disappearance of the submitting client,
 * nor that a second client can adopt the orphaned job by id and drive it to a terminal state.
 *
 * <p><b>What this test proves.</b> One STREAMING {@code FakeSource -> InMemory} pipeline runs on a
 * master plus one worker with a fixed-slot pool. After the submitting client has observed the job
 * {@code RUNNING}, at least one completed checkpoint, and a non-zero source read count, the client
 * is closed. The test then waits until the server's client service reports zero connected clients
 * and only afterwards samples its baselines, so every detached-window assertion describes work the
 * master did with no client attached — never work that happened before the disconnect finished or
 * after an observing client attached. The contract is:
 *
 * <ol>
 *   <li>with no client attached, the job keeps {@code RUNNING} and never reaches a terminal state;
 *   <li>the server-side checkpoint scheduling keeps allocating checkpoint ids and completes a new
 *       restore-eligible checkpoint with an id allocated after the disconnect was confirmed;
 *   <li>the detached job keeps consuming rows, so it is genuinely running and not merely parked in
 *       its last known status;
 *   <li>the detached job keeps exactly the fixed-slot allocations it owned before the client left;
 *   <li>a brand new client can adopt the job by id: it sees {@code RUNNING}, that same detached
 *       checkpoint, live metrics, and the real DAG of the job with its source-to-sink edge;
 *   <li>the adopting client controls the job: cancelling it reaches {@code CANCELED} and releases
 *       every fixed slot, so a second job can be admitted on the same pool;
 *   <li>the terminal state of the adopted job stays stable and readable after the second job ran,
 *       i.e. the finished-job bookkeeping is not tied to the client either.
 * </ol>
 */
@Slf4j
public class ClientDisconnectJobLifecycleIT {

    /** One long-running STREAMING FakeSource -> InMemory pipeline. */
    private static final String CONF_FILE =
            "detached-client/stream_fake_to_inmemory_detached_client.conf";

    /**
     * Fixed slots of the only worker. The pipeline under test needs at most three task groups
     * (split enumerator, chained source/sink, commit), so four slots keep it from being queued
     * while still making every slot observable through the worker profile.
     */
    private static final int POOL_SIZE = 4;

    /** The job under test has exactly one pipeline, so its pipeline id is always 1. */
    private static final int PIPELINE_ID = 1;

    private static final String SOURCE_RECEIVED_COUNT = "SourceReceivedCount";

    private static final long CLUSTER_TIMEOUT_SECONDS = 60L;
    private static final long STATE_TIMEOUT_SECONDS = 180L;

    /** Upper bound for a client cancellation; it must never block the test-owned teardown. */
    private static final long CANCEL_TIMEOUT_SECONDS = 30L;

    @Test
    public void testSubmittedJobOutlivesItsSubmittingClient() throws Exception {
        String testCaseName = "testSubmittedJobOutlivesItsSubmittingClient";
        String testClusterName = "ClientDisconnectJobLifecycleIT_" + System.currentTimeMillis();

        HazelcastInstanceImpl masterNode = null;
        HazelcastInstanceImpl workerNode = null;
        SeaTunnelClient submittingClient = null;
        SeaTunnelClient observingClient = null;
        ClientJobProxy adoptedJob = null;
        ClientJobProxy secondJob = null;
        final DeployMode deployModeBeforeTest = Common.getDeployMode();
        try {
            SeaTunnelConfig masterConfig = getSeaTunnelConfig(testClusterName);
            masterNode = SeaTunnelServerStarter.createMasterHazelcastInstance(masterConfig);
            workerNode =
                    SeaTunnelServerStarter.createWorkerHazelcastInstance(
                            getSeaTunnelConfig(testClusterName));
            awaitClusterSize(masterNode, 2);
            awaitWorkersRegistered(masterNode, 1);

            // Final aliases so the Awaitility lambdas below can capture the nodes.
            final HazelcastInstanceImpl master = masterNode;
            final HazelcastInstanceImpl worker = workerNode;

            Common.setDeployMode(DeployMode.CLIENT);
            ClientConfig clientConfig = ConfigProvider.locateAndGetClientConfig();
            clientConfig.setClusterName(TestUtils.getClusterName(testClusterName));

            // The detached window is bounded by the server, not by the client's own close() call: a
            // closed client is only really gone once the members stop reporting it as connected.
            final Set<UUID> clientIdsBeforeSubmit = connectedClientIds(master, worker);
            Assertions.assertTrue(
                    clientIdsBeforeSubmit.isEmpty(),
                    "The test cluster must start without connected clients, but the client service"
                            + " reports "
                            + clientIdsBeforeSubmit);

            // 1. Submit the job from a client that is only used to start it.
            submittingClient = new SeaTunnelClient(clientConfig);
            JobConfig jobConfig = new JobConfig();
            jobConfig.setName(testCaseName);
            ClientJobProxy submittedJob =
                    submittingClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), jobConfig, masterConfig)
                            .execute();
            final long jobId = submittedJob.getJobId();

            // Proving later that the submitter is gone is only meaningful if the server saw it.
            awaitConnectedClientIdsAdded(clientIdsBeforeSubmit, 1, master, worker);

            awaitJobStatus(submittedJob, JobStatus.RUNNING);
            final long firstCompletedCheckpoint =
                    awaitCompletedCheckpointId(submittingClient, jobId, -1L);
            final long checkpointCounterBeforeDetach = checkpointCounter(master, jobId);
            Assertions.assertTrue(
                    checkpointCounterBeforeDetach > firstCompletedCheckpoint,
                    "The checkpoint id counter must have moved past the last completed checkpoint"
                            + " before the client is detached: counter="
                            + checkpointCounterBeforeDetach
                            + ", completed="
                            + firstCompletedCheckpoint);
            final Set<String> assignedSlotsBeforeDetach =
                    awaitAssignedSlotIdentities(worker, jobId);
            final long readCountBeforeDetach = awaitSourceReceivedCountAbove(master, jobId, 0L);

            log.warn(
                    "Detaching the submitting client: jobId={}, completedCheckpoint={},"
                            + " checkpointCounter={}, assignedSlots={}, sourceReceived={}",
                    jobId,
                    firstCompletedCheckpoint,
                    checkpointCounterBeforeDetach,
                    assignedSlotsBeforeDetach,
                    readCountBeforeDetach);
            submittingClient.close();
            submittingClient = null;
            awaitConnectedClientIds(clientIdsBeforeSubmit, master, worker);
            log.warn(
                    "The server's client service reports zero connected clients, the job is"
                            + " really detached now: jobId={}",
                    jobId);

            // Every baseline below is read from the master only after the server confirmed that no
            // client is connected any more. Work done while the submitting client was still
            // attached can therefore never satisfy the detached-window assertions.
            final long detachedCheckpointCounter = checkpointCounter(master, jobId);
            final Long detachedCompletedCheckpoint = latestCheckpointIdFromMaster(master, jobId);
            Assertions.assertNotNull(
                    detachedCompletedCheckpoint,
                    "The detached job must already have a restore-eligible completed checkpoint");
            // The counter holds the next id the master will allocate, so any completed checkpoint
            // with this id or a higher one was allocated after the disconnect was confirmed.
            final long nextCheckpointId = detachedCheckpointCounter;
            Assertions.assertTrue(
                    detachedCompletedCheckpoint < nextCheckpointId,
                    "The checkpoint id counter must be ahead of the last completed checkpoint:"
                            + " nextId="
                            + nextCheckpointId
                            + ", completed="
                            + detachedCompletedCheckpoint);
            final long detachedReadCount = sourceReceivedCount(master, jobId);
            Assertions.assertEquals(
                    assignedSlotsBeforeDetach,
                    assignedSlotIdentities(worker, jobId),
                    "The detached job must still own exactly the fixed slots it was assigned"
                            + " before the client left");

            // 2. Checkpoint scheduling is server-owned: with no client attached the master keeps
            //    allocating checkpoint ids and publishes a new restore-eligible checkpoint.
            final long checkpointCounterWhileDetached =
                    awaitCheckpointCounterAbove(master, jobId, detachedCheckpointCounter);
            final long checkpointCompletedWhileDetached =
                    awaitCheckpointIdFromMaster(master, jobId, nextCheckpointId);

            // 3. The detached job keeps consuming rows, so it is genuinely running and not merely
            //    parked in its last known status.
            final long readsWhileDetached =
                    awaitSourceReceivedCountAbove(master, jobId, detachedReadCount);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    coordinatorService(master).getJobStatus(jobId),
                    "The job must stay RUNNING without its client");

            // A detached job must not drift into a terminal state while nobody watches it.
            List<JobStatus> detachedStatuses = sampleJobStatuses(master, jobId, 20, 100L);
            Assertions.assertTrue(
                    detachedStatuses.stream().allMatch(status -> status == JobStatus.RUNNING),
                    "The detached job must never leave RUNNING on its own, but the sampled"
                            + " statuses were "
                            + detachedStatuses);

            // 4. A brand new client adopts the orphaned job by id.
            observingClient = new SeaTunnelClient(clientConfig);
            JobClient observingJobClient = observingClient.getJobClient();
            adoptedJob = observingJobClient.getJobProxy(jobId);
            Assertions.assertEquals(
                    JobStatus.RUNNING,
                    adoptedJob.getJobStatus(),
                    "An adopting client must see the job as RUNNING");

            // The completion the adopting client reads must be the one the master had already
            // published while zero clients were attached: not a checkpoint from before the
            // disconnect and not one that only appeared after this client attached.
            final long adoptedCheckpoint =
                    awaitCompletedCheckpointId(
                            observingClient, jobId, checkpointCompletedWhileDetached - 1L);
            Assertions.assertTrue(
                    adoptedCheckpoint >= checkpointCompletedWhileDetached,
                    "The adopting client must see the restore-eligible checkpoint the job completed"
                            + " while it was detached (id "
                            + checkpointCompletedWhileDetached
                            + "), but the newest one is "
                            + adoptedCheckpoint);

            String metrics = observingJobClient.getJobMetrics(jobId);
            Assertions.assertNotNull(metrics, "The adopting client must be able to read metrics");
            Assertions.assertTrue(
                    metrics.contains(SOURCE_RECEIVED_COUNT),
                    "The job metrics of the adopted job must expose the source counters: "
                            + metrics);

            // The adopted DAG must be the real DAG of the detached job, not any object served for
            // an id the cluster no longer owns.
            assertAdoptedDag(observingJobClient.getJobInfo(jobId), jobId);

            // 5. The adopting client controls the job: cancelling releases every slot.
            cancelJobBounded(adoptedJob);
            awaitJobStatus(adoptedJob, JobStatus.CANCELED);
            Awaitility.await()
                    .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            JobStatus.CANCELED,
                                            coordinatorService(master).getJobStatus(jobId),
                                            "The master must record the adopted job as CANCELED"));
            awaitEmptyPool(worker);

            // 6. The released capacity is reusable by a job submitted from the adopting client.
            JobConfig secondJobConfig = new JobConfig();
            secondJobConfig.setName(testCaseName + "-second");
            secondJob =
                    observingClient
                            .createExecutionContext(
                                    TestUtils.getResource(CONF_FILE), secondJobConfig, masterConfig)
                            .execute();
            awaitJobStatus(secondJob, JobStatus.RUNNING);
            Assertions.assertFalse(
                    awaitAssignedSlotIdentities(worker, secondJob.getJobId()).isEmpty(),
                    "The second job must be admitted on the capacity released by the detached job");

            cancelJobBounded(secondJob);
            awaitJobStatus(secondJob, JobStatus.CANCELED);
            awaitEmptyPool(worker);

            // 7. The terminal state of the adopted job survived the second job.
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    adoptedJob.getJobStatus(),
                    "The finished-job bookkeeping of the detached job must stay readable");
            Assertions.assertEquals(
                    JobStatus.CANCELED,
                    coordinatorService(master).getJobStatus(jobId),
                    "The master must still report the detached job as CANCELED");

            log.warn(
                    "The job submitted by a closed client kept running and checkpointing, was"
                            + " adopted and cancelled by another client: jobId={},"
                            + " completedCheckpointBeforeDetach={}, nextCheckpointIdWhileDetached={},"
                            + " checkpointCompletedWhileDetached={},"
                            + " checkpointCounterWhileDetached={}, readsWhileDetached={},"
                            + " adoptedCheckpoint={}",
                    jobId,
                    firstCompletedCheckpoint,
                    nextCheckpointId,
                    checkpointCompletedWhileDetached,
                    checkpointCounterWhileDetached,
                    readsWhileDetached,
                    adoptedCheckpoint);
            adoptedJob = null;
            secondJob = null;
        } finally {
            final ClientJobProxy adoptedJobToCancel = adoptedJob;
            cleanupQuietly(
                    "cancel adopted job",
                    () -> {
                        if (adoptedJobToCancel != null) {
                            cancelJobBounded(adoptedJobToCancel);
                        }
                    });
            final ClientJobProxy secondJobToCancel = secondJob;
            cleanupQuietly(
                    "cancel second job",
                    () -> {
                        if (secondJobToCancel != null) {
                            cancelJobBounded(secondJobToCancel);
                        }
                    });
            final SeaTunnelClient observingClientToClose = observingClient;
            cleanupQuietly(
                    "close observing client",
                    () -> {
                        if (observingClientToClose != null) {
                            observingClientToClose.close();
                        }
                    });
            final SeaTunnelClient submittingClientToClose = submittingClient;
            cleanupQuietly(
                    "close submitting client",
                    () -> {
                        if (submittingClientToClose != null) {
                            submittingClientToClose.close();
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
            // Common holds process-wide state, so restore the previous deploy mode even when one
            // of the cleanups above reported an error.
            final DeployMode deployModeToRestore = deployModeBeforeTest;
            cleanupQuietly("restore deploy mode", () -> Common.setDeployMode(deployModeToRestore));
        }
    }

    private static SeaTunnelConfig getSeaTunnelConfig(String testClusterName) {
        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig
                .getHazelcastConfig()
                .setClusterName(TestUtils.getClusterName(testClusterName));
        // The REST endpoint is irrelevant here and would otherwise contend for a fixed port.
        seaTunnelConfig.getEngineConfig().getHttpConfig().setEnabled(false);
        // Fixed slots make the job's footprint observable on the worker, which is what turns
        // "the job is still alive" into "the job still owns and later releases its resources".
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setDynamicSlot(false);
        seaTunnelConfig.getEngineConfig().getSlotServiceConfig().setSlotNum(POOL_SIZE);
        // The job must be admitted as soon as its slots are free instead of being rejected.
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
                            CoordinatorService coordinatorService =
                                    seaTunnelServer(master).getCoordinatorService();
                            Assertions.assertNotNull(
                                    coordinatorService,
                                    "The coordinator service is not active yet");
                            Assertions.assertEquals(
                                    expectedWorkers,
                                    coordinatorService
                                            .getResourceManager()
                                            .workerCount(Collections.emptyMap()),
                                    "Waiting for the worker to register its fixed slots");
                        });
    }

    /**
     * Collects the UUIDs of every client the server-side client service currently reports as
     * connected, across all members of the test cluster. Taking the union over the members makes
     * the check independent of which member a client happened to connect to.
     */
    private static Set<UUID> connectedClientIds(HazelcastInstanceImpl... members) {
        Set<UUID> clientIds = new HashSet<>();
        for (HazelcastInstanceImpl member : members) {
            for (Client client : member.getClientService().getConnectedClients()) {
                clientIds.add(client.getUuid());
            }
        }
        return clientIds;
    }

    /** Waits until the server's client service reports exactly {@code expectedClientIds}. */
    private static void awaitConnectedClientIds(
            Set<UUID> expectedClientIds, HazelcastInstanceImpl... members) {
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<UUID> connected = connectedClientIds(members);
                            Assertions.assertEquals(
                                    expectedClientIds,
                                    connected,
                                    "The server's client service must report exactly the expected"
                                            + " connected clients, but reported "
                                            + connected);
                        });
    }

    /**
     * Waits until the server's client service reports {@code expectedAdded} clients more than
     * {@code baselineClientIds} and returns the observed set of connected client ids.
     */
    private static Set<UUID> awaitConnectedClientIdsAdded(
            Set<UUID> baselineClientIds, int expectedAdded, HazelcastInstanceImpl... members) {
        AtomicReference<Set<UUID>> holder = new AtomicReference<>();
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<UUID> connected = connectedClientIds(members);
                            Set<UUID> added = new HashSet<>(connected);
                            added.removeAll(baselineClientIds);
                            Assertions.assertEquals(
                                    expectedAdded,
                                    added.size(),
                                    "The server's client service must observe "
                                            + expectedAdded
                                            + " new connected client(s), but reported "
                                            + connected);
                            holder.set(connected);
                        });
        return holder.get();
    }

    private static void awaitJobStatus(ClientJobProxy job, JobStatus expectedStatus) {
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(500, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                Assertions.assertEquals(
                                        expectedStatus,
                                        job.getJobStatus(),
                                        "Unexpected status for job " + job.getJobId()));
    }

    /**
     * Waits until the job has a completed checkpoint with an id strictly greater than {@code
     * minExclusive} and returns the newest completed checkpoint id.
     */
    private static long awaitCompletedCheckpointId(
            SeaTunnelClient client, long jobId, long minExclusive) {
        AtomicLongHolder holder = new AtomicLongHolder();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Long latest = latestCompletedCheckpointId(client, jobId);
                            Assertions.assertNotNull(
                                    latest, "The job must publish a completed checkpoint");
                            Assertions.assertTrue(
                                    latest > minExclusive,
                                    "Waiting for a completed checkpoint newer than "
                                            + minExclusive
                                            + ", but the newest one is "
                                            + latest);
                            holder.value = latest;
                        });
        return holder.value;
    }

    /**
     * Returns the newest completed checkpoint id of the job's single pipeline as published by the
     * given client, or {@code null} while it is unavailable. Returning {@code null} instead of
     * throwing keeps the helper usable inside an Awaitility block, which only retries assertion
     * errors.
     */
    private static Long latestCompletedCheckpointId(SeaTunnelClient client, long jobId) {
        try {
            return newestCheckpointId(
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT));
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    /**
     * Returns the newest restore-eligible completed checkpoint id the master knows about, or {@code
     * null} while it is unavailable. This is the same view a client would get through {@code
     * JobClient#getCheckpointData}, but it can be observed without any client attached.
     */
    private static Long latestCheckpointIdFromMaster(HazelcastInstanceImpl master, long jobId) {
        try {
            return newestCheckpointId(
                    seaTunnelServer(master)
                            .getCheckpointService()
                            .getLatestCheckpointData(
                                    String.valueOf(jobId), RestoreMode.CHECKPOINT));
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
    }

    private static Long newestCheckpointId(List<JobPipelineCheckpointData> checkpoints) {
        if (checkpoints == null || checkpoints.isEmpty()) {
            return null;
        }
        long latest = Long.MIN_VALUE;
        for (JobPipelineCheckpointData checkpoint : checkpoints) {
            latest = Math.max(latest, checkpoint.getCheckpointId());
        }
        return latest == Long.MIN_VALUE ? null : latest;
    }

    /**
     * Waits until the master has published a restore-eligible completed checkpoint with an id of at
     * least {@code minInclusive} and returns that id.
     */
    private static long awaitCheckpointIdFromMaster(
            HazelcastInstanceImpl master, long jobId, long minInclusive) {
        AtomicLongHolder holder = new AtomicLongHolder();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Long latest = latestCheckpointIdFromMaster(master, jobId);
                            Assertions.assertNotNull(
                                    latest, "The job must publish a completed checkpoint");
                            Assertions.assertTrue(
                                    latest >= minInclusive,
                                    "Waiting for a restore-eligible checkpoint completed by the"
                                            + " master with id at least "
                                            + minInclusive
                                            + ", but the newest one is "
                                            + latest);
                            holder.value = latest;
                        });
        return holder.value;
    }

    /**
     * Waits until the master allocated a checkpoint id greater than {@code minExclusive} and
     * returns the counter value, which is the next id the master will allocate.
     */
    private static long awaitCheckpointCounterAbove(
            HazelcastInstanceImpl master, long jobId, long minExclusive) {
        AtomicLongHolder holder = new AtomicLongHolder();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            long counter = checkpointCounter(master, jobId);
                            Assertions.assertTrue(
                                    counter > minExclusive,
                                    "The master must keep allocating checkpoint ids, but the"
                                            + " counter is still "
                                            + counter
                                            + " (baseline "
                                            + minExclusive
                                            + ")");
                            holder.value = counter;
                        });
        return holder.value;
    }

    /** Waits until the source has read at least one row and returns the observed count. */
    private static long awaitSourceReceivedCountAbove(
            HazelcastInstanceImpl master, long jobId, long minExclusive) {
        AtomicLongHolder holder = new AtomicLongHolder();
        Awaitility.await()
                .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            long count = sourceReceivedCount(master, jobId);
                            Assertions.assertTrue(
                                    count > minExclusive,
                                    "The job must have consumed rows already, but"
                                            + " SourceReceivedCount is "
                                            + count);
                            holder.value = count;
                        });
        return holder.value;
    }

    /**
     * Sums the source-received counters of the job as reported by the active master. A missing
     * metric or an inactive coordinator is treated as zero so the helper can be polled.
     */
    private static long sourceReceivedCount(HazelcastInstanceImpl master, long jobId) {
        try {
            JobMetrics jobMetrics =
                    seaTunnelServer(master).getCoordinatorService().getJobMetrics(jobId);
            List<Measurement> measurements = jobMetrics.get(SOURCE_RECEIVED_COUNT);
            if (measurements == null) {
                return 0L;
            }
            long total = 0L;
            for (Measurement measurement : measurements) {
                Object value = measurement.value();
                if (value instanceof Number) {
                    total += ((Number) value).longValue();
                }
            }
            return total;
        } catch (Exception e) {
            log.debug("Job metrics are not available yet: {}", e.getMessage());
            return 0L;
        }
    }

    private static List<JobStatus> sampleJobStatuses(
            HazelcastInstanceImpl master, long jobId, int samples, long intervalMillis)
            throws InterruptedException {
        List<JobStatus> statuses = new ArrayList<>(samples);
        for (int i = 0; i < samples; i++) {
            statuses.add(coordinatorService(master).getJobStatus(jobId));
            Thread.sleep(intervalMillis);
        }
        return statuses;
    }

    /**
     * Reads the checkpoint id counter the master allocates every checkpoint from. It moves when a
     * checkpoint is triggered, so an advancing counter proves the server-side scheduler is still
     * running for the detached job.
     */
    private static long checkpointCounter(HazelcastInstanceImpl master, long jobId) {
        CounterStateStore<String> checkpointCounterStore = checkpointCounterStore(master);
        Long counter =
                checkpointCounterStore.get(
                        StateStoreCheckpointIDCounter.convertLongIntToBase64(jobId, PIPELINE_ID));
        return counter == null ? 0L : counter;
    }

    private static CounterStateStore<String> checkpointCounterStore(HazelcastInstanceImpl master) {
        return seaTunnelServer(master).getEngineContext().getStateStores().checkpointCounterStore();
    }

    /**
     * Waits until the job owns at least one fixed slot on the worker and returns the identities of
     * every slot it owns there. An identity is the allocation token of the slot, so a released and
     * re-allocated slot is distinguishable instead of collapsing into the same slot id.
     */
    private static Set<String> awaitAssignedSlotIdentities(
            HazelcastInstanceImpl worker, long jobId) {
        AtomicReference<Set<String>> holder = new AtomicReference<>();
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            Set<String> identities = assignedSlotIdentities(worker, jobId);
                            Assertions.assertFalse(
                                    identities.isEmpty(),
                                    "The job must own at least one fixed slot, but the worker"
                                            + " reports none");
                            holder.set(identities);
                        });
        return holder.get();
    }

    /**
     * Returns the identities of the fixed slots the worker currently assigns to {@code jobId},
     * including the owner recorded on each allocation.
     */
    private static Set<String> assignedSlotIdentities(HazelcastInstanceImpl worker, long jobId) {
        Set<String> identities = new TreeSet<>();
        for (SlotProfile slot : liveWorkerProfile(worker).getAssignedSlots()) {
            if (slot.getOwnerJobID() == jobId) {
                identities.add(
                        slot.getSlotID() + ":" + slot.getOwnerJobID() + ":" + slot.getSequence());
            }
        }
        return identities;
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
                                    "A job that ended must release every fixed slot: "
                                            + profile.getAssignedSlots().length
                                            + " still assigned");
                            Assertions.assertEquals(
                                    POOL_SIZE,
                                    profile.getUnassignedSlots().length,
                                    "Every fixed slot must be back in the pool");
                        });
    }

    /**
     * Asserts that the DAG served for the adopted job really is the DAG of the detached job: the
     * expected job id, the single source, the single sink and the edge connecting them.
     */
    private static void assertAdoptedDag(JobDAGInfo dagInfo, long jobId) {
        Assertions.assertNotNull(dagInfo, "The adopting client must be able to read the job DAG");
        Assertions.assertNotNull(dagInfo.getJobId(), "The adopted DAG must carry a job id");
        Assertions.assertEquals(
                jobId,
                dagInfo.getJobId().longValue(),
                "The adopted DAG must describe the job of the detached client");
        Assertions.assertNotNull(
                dagInfo.getVertexInfoMap(), "The adopted DAG must carry its vertices");
        Assertions.assertNotNull(
                dagInfo.getPipelineEdges(), "The adopted DAG must carry its pipeline edges");

        Long sourceVertexId = null;
        Long sinkVertexId = null;
        for (VertexInfo vertexInfo : dagInfo.getVertexInfoMap().values()) {
            String connectorType = vertexInfo.getConnectorType();
            if (connectorType == null) {
                continue;
            }
            if (vertexInfo.getType() == PluginType.SOURCE && connectorType.contains("FakeSource")) {
                sourceVertexId = vertexInfo.getVertexId();
            } else if (vertexInfo.getType() == PluginType.SINK
                    && connectorType.contains("InMemory")) {
                sinkVertexId = vertexInfo.getVertexId();
            }
        }
        Assertions.assertNotNull(
                sourceVertexId,
                "The adopted DAG must contain the FakeSource source: "
                        + dagInfo.getVertexInfoMap());
        Assertions.assertNotNull(
                sinkVertexId,
                "The adopted DAG must contain the InMemory sink: " + dagInfo.getVertexInfoMap());

        List<Edge> edges = dagInfo.getPipelineEdges().get(PIPELINE_ID);
        Assertions.assertNotNull(
                edges,
                "The adopted DAG must contain pipeline "
                        + PIPELINE_ID
                        + ": "
                        + dagInfo.getPipelineEdges());

        final long expectedSourceVertexId = sourceVertexId;
        final long expectedSinkVertexId = sinkVertexId;
        boolean sourceToSinkEdgePresent = false;
        for (Edge edge : edges) {
            if (edge.getInputVertexId() != null
                    && edge.getTargetVertexId() != null
                    && edge.getInputVertexId() == expectedSourceVertexId
                    && edge.getTargetVertexId() == expectedSinkVertexId) {
                sourceToSinkEdgePresent = true;
            }
        }
        Assertions.assertTrue(
                sourceToSinkEdgePresent,
                "The adopted DAG must keep the source-to-sink edge "
                        + expectedSourceVertexId
                        + " -> "
                        + expectedSinkVertexId
                        + ", but the edges of pipeline "
                        + PIPELINE_ID
                        + " are "
                        + edges);
    }

    private static WorkerProfile liveWorkerProfile(HazelcastInstanceImpl worker) {
        SeaTunnelServer server = seaTunnelServer(worker);
        Assertions.assertTrue(
                server.getSlotService() instanceof DefaultSlotService,
                "This test needs the default fixed-slot service, but got "
                        + server.getSlotService());
        return ((DefaultSlotService) server.getSlotService()).getWorkerProfile();
    }

    private static CoordinatorService coordinatorService(HazelcastInstanceImpl master) {
        return seaTunnelServer(master).getCoordinatorService();
    }

    private static SeaTunnelServer seaTunnelServer(HazelcastInstanceImpl node) {
        return node.node.getNodeEngine().getService(SeaTunnelServer.SERVICE_NAME);
    }

    /**
     * Cancels the job on a test-owned daemon executor and waits at most {@link
     * #CANCEL_TIMEOUT_SECONDS}.
     *
     * <p>{@link ClientJobProxy#cancelJob()} joins the coordinator response without any
     * test-controlled timeout. Running it here keeps the test in control when the master does not
     * answer, so the subsequent client and member shutdown always runs; the daemon thread is
     * abandoned after the bounded wait.
     */
    private static void cancelJobBounded(ClientJobProxy job) throws Exception {
        ExecutorService cancelExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "client-disconnect-cancel");
                            thread.setDaemon(true);
                            return thread;
                        });
        try {
            cancelExecutor.submit(job::cancelJob).get(CANCEL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } finally {
            cancelExecutor.shutdownNow();
        }
    }

    private static void cleanupQuietly(String action, ThrowingRunnable runnable) {
        try {
            runnable.run();
        } catch (Throwable e) {
            log.warn("Failed to {}: {}", action, e.getMessage());
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** Mutable holder so the awaited value can be read outside the Awaitility block. */
    private static final class AtomicLongHolder {
        private volatile long value;
    }
}
