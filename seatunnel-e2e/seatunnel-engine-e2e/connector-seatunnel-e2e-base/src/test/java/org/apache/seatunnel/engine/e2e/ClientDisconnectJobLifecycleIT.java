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
import org.apache.seatunnel.engine.client.SeaTunnelClient;
import org.apache.seatunnel.engine.client.job.ClientJobProxy;
import org.apache.seatunnel.engine.client.job.JobClient;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.ScheduleStrategy;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.checkpoint.StateStoreCheckpointIDCounter;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.DefaultSlotService;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.client.config.ClientConfig;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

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
 * is closed. The contract is:
 *
 * <ol>
 *   <li>with no client attached, the job keeps {@code RUNNING} and never reaches a terminal state;
 *   <li>the server-side checkpoint scheduling keeps allocating checkpoint ids, so periodic
 *       checkpoints are still being triggered by the master;
 *   <li>the detached job keeps consuming rows, so it is genuinely running and not merely parked in
 *       its last known status;
 *   <li>a brand new client can adopt the job by id: it sees {@code RUNNING}, a completed checkpoint
 *       newer than the one observed before the disconnect, live metrics, and the real DAG;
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

            awaitJobStatus(submittedJob, JobStatus.RUNNING);
            final long firstCompletedCheckpoint =
                    awaitCompletedCheckpointId(submittingClient, jobId, -1L);
            final long assignedSlotsBeforeDetach = awaitAssignedSlots(worker);
            Assertions.assertTrue(
                    assignedSlotsBeforeDetach > 0,
                    "The job must own at least one fixed slot before the client is detached");
            final long readCountBeforeDetach = awaitSourceReceivedCountAbove(master, jobId, 0L);

            final long checkpointCounterAtDetach = checkpointCounter(master, jobId);
            Assertions.assertTrue(
                    checkpointCounterAtDetach > firstCompletedCheckpoint,
                    "The checkpoint id counter must have moved past the last completed checkpoint"
                            + " before the client is detached: counter="
                            + checkpointCounterAtDetach
                            + ", completed="
                            + firstCompletedCheckpoint);

            log.warn(
                    "Detaching the submitting client: jobId={}, completedCheckpoint={},"
                            + " checkpointCounter={}, assignedSlots={}, sourceReceived={}",
                    jobId,
                    firstCompletedCheckpoint,
                    checkpointCounterAtDetach,
                    assignedSlotsBeforeDetach,
                    readCountBeforeDetach);
            submittingClient.close();
            submittingClient = null;

            // 2. Checkpoint scheduling is server-owned: the master keeps allocating checkpoint ids
            //    with no client attached.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            checkpointCounter(master, jobId)
                                                    >= checkpointCounterAtDetach + 2,
                                            "Periodic checkpoints must keep being scheduled after"
                                                    + " the submitting client is gone, but the"
                                                    + " checkpoint id counter stayed at "
                                                    + checkpointCounter(master, jobId)
                                                    + " (detach value "
                                                    + checkpointCounterAtDetach
                                                    + ")"));

            // 3. The detached job stays RUNNING and keeps consuming rows.
            Awaitility.await()
                    .atMost(STATE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .pollInterval(200, TimeUnit.MILLISECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        JobStatus.RUNNING,
                                        coordinatorService(master).getJobStatus(jobId),
                                        "The job must stay RUNNING without its client");
                                Assertions.assertTrue(
                                        sourceReceivedCount(master, jobId) > readCountBeforeDetach,
                                        "The detached job must keep consuming rows, but"
                                                + " SourceReceivedCount stayed at "
                                                + sourceReceivedCount(master, jobId));
                            });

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

            final long adoptedCheckpoint =
                    awaitCompletedCheckpointId(observingClient, jobId, firstCompletedCheckpoint);
            Assertions.assertTrue(
                    adoptedCheckpoint > firstCompletedCheckpoint,
                    "The adopting client must see a completed checkpoint newer than the one"
                            + " observed before the disconnect");

            String metrics = observingJobClient.getJobMetrics(jobId);
            Assertions.assertNotNull(metrics, "The adopting client must be able to read metrics");
            Assertions.assertTrue(
                    metrics.contains(SOURCE_RECEIVED_COUNT),
                    "The job metrics of the adopted job must expose the source counters: "
                            + metrics);
            Assertions.assertNotNull(
                    observingJobClient.getJobInfo(jobId),
                    "The adopting client must be able to read the job DAG");

            // 5. The adopting client controls the job: cancelling releases every slot.
            adoptedJob.cancelJob();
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
            Assertions.assertTrue(
                    awaitAssignedSlots(worker) > 0,
                    "The second job must be admitted on the capacity released by the detached job");

            secondJob.cancelJob();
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
                            + " checkpointAtDetach={}, adoptedCheckpoint={}",
                    jobId,
                    firstCompletedCheckpoint,
                    adoptedCheckpoint);
            adoptedJob = null;
            secondJob = null;
        } finally {
            final ClientJobProxy adoptedJobToCancel = adoptedJob;
            cleanupQuietly(
                    "cancel adopted job",
                    () -> {
                        if (adoptedJobToCancel != null) {
                            adoptedJobToCancel.cancelJob();
                        }
                    });
            final ClientJobProxy secondJobToCancel = secondJob;
            cleanupQuietly(
                    "cancel second job",
                    () -> {
                        if (secondJobToCancel != null) {
                            secondJobToCancel.cancelJob();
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
     * Returns the newest completed checkpoint id of the job's single pipeline, or {@code null}
     * while it is unavailable. Returning {@code null} instead of throwing keeps the helper usable
     * inside an Awaitility block, which only retries assertion errors.
     */
    private static Long latestCompletedCheckpointId(SeaTunnelClient client, long jobId) {
        try {
            List<JobPipelineCheckpointData> checkpoints =
                    client.getJobClient().getCheckpointData(jobId, RestoreMode.CHECKPOINT);
            if (checkpoints == null || checkpoints.isEmpty()) {
                return null;
            }
            long latest = Long.MIN_VALUE;
            for (JobPipelineCheckpointData checkpoint : checkpoints) {
                latest = Math.max(latest, checkpoint.getCheckpointId());
            }
            return latest == Long.MIN_VALUE ? null : latest;
        } catch (Exception e) {
            log.debug("Checkpoint data is not available yet: {}", e.getMessage());
            return null;
        }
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

    private static int awaitAssignedSlots(HazelcastInstanceImpl worker) {
        AtomicIntHolder holder = new AtomicIntHolder();
        Awaitility.await()
                .atMost(CLUSTER_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () -> {
                            int assigned = assignedSlotCount(worker);
                            Assertions.assertTrue(
                                    assigned > 0,
                                    "The job must own at least one fixed slot, but the worker"
                                            + " reports none");
                            holder.value = assigned;
                        });
        return holder.value;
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

    private static int assignedSlotCount(HazelcastInstanceImpl worker) {
        return liveWorkerProfile(worker).getAssignedSlots().length;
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

    /** Mutable holder so the awaited value can be read outside the Awaitility block. */
    private static final class AtomicIntHolder {
        private volatile int value;
    }
}
